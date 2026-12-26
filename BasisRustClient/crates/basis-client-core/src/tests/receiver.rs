use super::{open_client_datagram, test_client, test_client_with_voice_diagnostics};
use crate::avatar::{shared_receive_handoff_ready, ServerAvatarMetadata};
use crate::net::mtu_probe_reply;
use crate::observer::AvatarObserver;
use crate::observer_session::ObserverSession;
#[cfg(target_os = "linux")]
use crate::receiver::shared_receiver_send_mtu_ok;
use crate::transport::parse_packet;
use basis_protocol::channels;
use basis_protocol::io::NetWriter;
use basis_protocol::messages::{BasisSerialize, ClientMetaDataMessage, ServerMetaDataMessage};
use basis_transport::framing::CompactEntry;
use basis_transport::{DeliveryMethod, PacketProperty};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time;

#[tokio::test]
async fn shared_receive_handoff_waits_for_valid_avatar_metadata() {
    // Other reliable channels may arrive before META_DATA. They must not enable the shared
    // receiver, which acknowledges but intentionally discards application payloads.
    assert!(!shared_receive_handoff_ready(false, false));
    assert!(!shared_receive_handoff_ready(true, false));
    assert!(!shared_receive_handoff_ready(false, true));

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let channel = DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let eligible = &client.transport.shared_receive_eligible;
    client.handle_channeled(channel, 0, &[]).await.unwrap();
    assert!(client.metadata_state().is_none());
    assert!(!eligible.load(Ordering::Acquire));
    let mut writer = NetWriter::new();
    ServerMetaDataMessage {
        client_meta_data_message: ClientMetaDataMessage {
            player_uuid: "test-uuid".into(),
            player_display_name: "test".into(),
            player_platform: "Headless".into(),
        },
        sync_interval: -10,
        base_multiplier: 0,
        increase_rate: 0.25,
        slowest_send_rate: 2.5,
        peer_limit: 1500,
        allowed_permissions: vec!["test.custom.permission".into()],
        denied_permissions: vec![],
        uplink_delta_enabled: true,
        image_share_egress_megabits_per_second: 1,
        image_pickup_range_meters: 2.0,
    }
    .serialize(&mut writer)
    .unwrap();
    let expected = ServerAvatarMetadata {
        sync_interval_ms: 1,
        base_multiplier: 1.0,
        increase_rate: 0.25,
        slowest_send_rate_secs: 2.5,
        uplink_delta_enabled: true,
    };
    // A later malformed update must leave the last valid metadata in place.
    for (sequence, payload) in [
        (1, writer.as_slice()),
        (2, writer.as_slice()),
        (3, &[0][..]),
    ] {
        client
            .handle_channeled(channel, sequence, payload)
            .await
            .unwrap();
        assert_eq!(*client.metadata_state(), Some(expected));
        assert!(eligible.load(Ordering::Acquire));
    }
}

#[tokio::test]
async fn receive_policy_respects_observers_voice_and_filter_opt_out() {
    use crate::net::ReceivePolicy::{Dedicated, SharedFiltered, SharedUnfiltered};
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    assert_eq!(test_client(0, addr).await.receive_policy(), Dedicated);
    let mut sink = test_client(1, addr).await;
    assert_eq!(
        sink.receive_policy(),
        SharedFiltered {
            receive_voice: false
        }
    );
    let mut voice = test_client_with_voice_diagnostics(2, addr, true).await;
    assert_eq!(
        voice.receive_policy(),
        SharedFiltered {
            receive_voice: true
        }
    );
    for client in [&mut sink, &mut voice] {
        let hooks = &mut Arc::get_mut(client).unwrap().hooks;
        hooks.disable_sink_filter = true;
        assert_eq!(client.receive_policy(), SharedUnfiltered);
        let hooks = &mut Arc::get_mut(client).unwrap().hooks;
        hooks.disable_sink_filter = false;
        hooks.avatar_observer = Some(Arc::new(ObserverSession::new(AvatarObserver::new(
            40.0,
            3,
            None,
            Duration::from_secs(1),
        ))));
        assert_eq!(client.receive_policy(), Dedicated);
    }
}

#[tokio::test]
async fn ordinary_receive_rejects_nested_merged_containers_before_dispatch() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    let initial_drops = client.hooks.packet_diagnostics.snapshot()[4];

    for property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
        // Header connection bits are valid LiteNetLib flags and must not hide
        // the nested property from the container check.
        let nested = [property as u8 | 0x60, 0];
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(nested.len() as u16).to_le_bytes());
        outer.extend_from_slice(&nested);
        client.handle_packet(&outer).await.unwrap();
    }

    // A maliciously deep chain is rejected at its first nested boundary,
    // without recursively walking the packet.
    let mut deep = vec![PacketProperty::Channeled as u8, 0, 0, 0, 0];
    for _ in 0..1000 {
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(deep.len() as u16).to_le_bytes());
        outer.extend_from_slice(&deep);
        deep = outer;
    }
    client.handle_packet(&deep).await.unwrap();
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot()[4] - initial_drops,
        3
    );
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[tokio::test]
async fn merged_entries_borrow_raw_packets_and_unreliable_payloads_in_wire_order() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let raw = [PacketProperty::Channeled as u8 | 0x80, 0, 0, 74, 9];
    let payload = [42; 256];
    for (mut bytes, raw_header) in [
        (
            vec![
                PacketProperty::Merged as u8 | 0x20,
                2,
                1,
                PacketProperty::Unreliable as u8 | 0x20,
                7,
            ],
            [5, 0],
        ),
        (
            vec![PacketProperty::CompactMerged as u8 | 0x20, 0x80 | 7, 0, 1],
            [0x40, 5],
        ),
    ] {
        let start = bytes.len();
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&raw_header);
        let raw_start = bytes.len();
        bytes.extend_from_slice(&raw);
        let mut entries = client.merged_entries(parse_packet(&bytes).unwrap());
        let Some(CompactEntry::Unreliable(7, data)) = entries.next() else {
            panic!("expected unreliable payload");
        };
        assert!(std::ptr::eq(data, &bytes[start..start + payload.len()]));
        let Some(CompactEntry::Raw(data)) = entries.next() else {
            panic!("expected raw packet");
        };
        assert!(std::ptr::eq(data, &bytes[raw_start..]));
        assert!(entries.next().is_none());
    }
    assert_eq!(client.hooks.packet_diagnostics.snapshot(), [0; 6]);
}

#[tokio::test]
async fn client_acks_only_the_prefix_before_nested_or_malformed_entries() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let channel = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let channeled = PacketProperty::Channeled as u8;
    for (property, header, invalid) in [
        (
            PacketProperty::Merged,
            [4, 0],
            [1, 0, PacketProperty::CompactMerged as u8 | 0x60],
        ),
        // A compact raw tag cannot include channel bits.
        (PacketProperty::CompactMerged, [0x40, 4], [0x41, 1, 0]),
        // Long-form lengths are canonical only above 255.
        (PacketProperty::CompactMerged, [0x40, 4], [0x80, 0, 0]),
    ] {
        let client = test_client(1, server.local_addr().unwrap()).await;
        let mut frame = vec![property as u8];
        frame.extend(header);
        frame.extend([channeled, 0, 0, channel]);
        frame.extend(invalid);
        frame.extend(header);
        frame.extend([channeled, 1, 0, channel]);
        client.handle_packet(&frame).await.unwrap();
        let (_, bits) = client
            .reliable_receive_state()
            .unwrap()
            .ack_window(channel)
            .unwrap();
        assert_eq!(bits[0], 1);
        assert_eq!(
            client.hooks.packet_diagnostics.snapshot(),
            [0, 0, 0, 0, 1, 0]
        );
    }
}

fn mtu_probe_fixture(mtu: usize, connection_number: u8) -> Vec<u8> {
    let mut packet = vec![0u8; mtu];
    packet[0] = PacketProperty::MtuCheck as u8 | (connection_number << 5);
    packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
    packet[5..13].copy_from_slice(&0x0123_4567_89ab_cdefu64.to_le_bytes());
    packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
    packet
}

#[test]
fn windows_mtu_reply_validates_probe_and_preserves_all_bytes_except_property() {
    for mtu in [1024, 1164, 1392, 1404, 1424, 1432] {
        let probe = mtu_probe_fixture(mtu, 2);
        let mut expected = probe.clone();
        expected[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        assert_eq!(mtu_probe_reply(&probe, 2), Some(expected));
        assert_eq!(probe[0], PacketProperty::MtuCheck as u8 | (2 << 5));
    }
    let probe = mtu_probe_fixture(1164, 2);
    for offset in [1, 13, probe.len() - 1] {
        let mut invalid = probe.clone();
        invalid[offset] ^= 1;
        assert!(mtu_probe_reply(&invalid, 2).is_none());
    }
    assert!(mtu_probe_reply(&probe, 1).is_none());
    for length in [0, 1, 13, 1023, 1433] {
        assert!(mtu_probe_reply(&vec![0; length], 2).is_none());
    }
    for mtu in [1023, 1433] {
        assert!(mtu_probe_reply(&mtu_probe_fixture(mtu, 2), 2).is_none());
    }
    for property in [
        PacketProperty::MtuOk as u8,
        PacketProperty::MtuCheck as u8 | 0x80,
    ] {
        let mut invalid = probe.clone();
        invalid[0] = property | (2 << 5);
        assert!(mtu_probe_reply(&invalid, 2).is_none());
    }
}

#[tokio::test]
async fn receive_handler_echoes_valid_mtu_probe_to_connected_server() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let mut received = [0u8; 2048];
    let mut invalid = mtu_probe_fixture(1164, 2);
    invalid[13] = 1;
    client.handle_packet(&invalid).await.unwrap();
    client
        .handle_packet(&mtu_probe_fixture(1164, 1))
        .await
        .unwrap();
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut received))
            .await
            .is_err()
    );
    for mtu in [1024, 1164, 1392, 1404, 1424, 1432] {
        let probe = mtu_probe_fixture(mtu, 2);
        client.handle_packet(&probe).await.unwrap();
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, mtu);
        assert_eq!(&received[..len], mtu_probe_reply(&probe, 2).unwrap());
    }
}

#[tokio::test]
async fn ping_and_merged_pong_keep_the_connection_number_and_sequence() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    client
        .transport
        .ping_sequence
        .store(0x1234, Ordering::Relaxed);
    client.send_ping().await.unwrap();
    let mut bytes = [0; 32];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        &bytes[..len],
        &[PacketProperty::Ping as u8 | 0x40, 0x34, 0x12]
    );

    let mut merged = vec![PacketProperty::Merged as u8 | 0x40, 3, 0];
    merged.extend_from_slice(&bytes[..len]);
    client.handle_packet(&merged).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(len, 11);
    assert_eq!(
        &bytes[..3],
        &[PacketProperty::Pong as u8 | 0x40, 0x34, 0x12]
    );
    assert!(i64::from_le_bytes(bytes[3..len].try_into().unwrap()) > 0);
}

#[tokio::test]
async fn post_login_control_replies_share_the_encrypted_counter_stream() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let key = [9u8; 32];
    *client.auth.sealed_outbound.lock().unwrap() =
        Some(basis_transport::OutboundSeal::test_with_counter(&key, 7));
    let probe = mtu_probe_fixture(1392, 2);
    let expected = mtu_probe_reply(&probe, 2).unwrap();
    let mut received = [0u8; 2048];

    // The async handler used on Windows and by per-client receive loops.
    client.handle_packet(&probe).await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(len, probe.len() + 24);
    assert_eq!(
        i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
        8
    );
    assert_eq!(open_client_datagram(&key, &received[..len]), expected);

    #[cfg(target_os = "linux")]
    {
        let fd = client.transport.socket.as_raw_fd();
        shared_receiver_send_mtu_ok(&client, fd, &mut probe.clone());
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, probe.len() + 24);
        assert_eq!(
            i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
            9
        );
        assert_eq!(open_client_datagram(&key, &received[..len]), expected);

        let ping = [PacketProperty::Ping as u8 | (2 << 5), 3, 0];
        assert!(!crate::receiver::shared_receiver_process_raw(
            &client, &ping
        ));
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            i64::from_le_bytes(received[len - 8..len].try_into().unwrap()),
            10
        );
        let pong = open_client_datagram(&key, &received[..len]);
        assert_eq!(pong.len(), 11);
        assert_eq!(&pong[..3], &[PacketProperty::Pong as u8 | (2 << 5), 3, 0]);
    }
}

#[test]
fn transport_mappings_are_shared_with_server_transport() {
    assert_eq!(
        PacketProperty::from_byte(PacketProperty::ConnectRequest as u8 | (2 << 5)),
        Some(PacketProperty::ConnectRequest)
    );
    assert_eq!(
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered),
        2
    );
    assert_eq!(
        DeliveryMethod::from_channel_id(DeliveryMethod::channel_id(
            channels::PLAYER_AVATAR_HIGH,
            DeliveryMethod::ReliableUnordered
        )),
        DeliveryMethod::ReliableUnordered
    );
    assert_eq!(
        DeliveryMethod::from_channel_id(DeliveryMethod::channel_id(
            channels::PLAYER_AVATAR_HIGH,
            DeliveryMethod::Sequenced
        )),
        DeliveryMethod::Sequenced
    );
}

#[tokio::test]
async fn malformed_packet_diagnostics_preserve_prefix_ack_and_discard_suffix() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(0, server.local_addr().unwrap()).await;
    for packet in [
        &[][..],
        &[31],
        &[PacketProperty::Ack as u8, 0, 0],
        &[PacketProperty::Ping as u8, 0],
    ] {
        client.handle_packet(packet).await.unwrap();
    }
    client
        .handle_packet(&[PacketProperty::Ack as u8, 0, 0, 0])
        .await
        .unwrap();
    // A valid reliable prefix must still be recorded/ACKed before a bad merged suffix.
    let child = [
        PacketProperty::Channeled as u8,
        0,
        0,
        DeliveryMethod::channel_id(channels::SERVER_LIBRARY, DeliveryMethod::ReliableOrdered),
    ];
    let mut merged = vec![PacketProperty::Merged as u8, child.len() as u8, 0];
    merged.extend_from_slice(&child);
    merged.push(1);
    client.handle_packet(&merged).await.unwrap();
    for merged in [
        vec![PacketProperty::Merged as u8, 0, 0],
        vec![PacketProperty::Merged as u8, 5, 0, 1],
        vec![PacketProperty::CompactMerged as u8, 0x40, 1, 0],
    ] {
        client.handle_packet(&merged).await.unwrap();
    }
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot(),
        [1, 1, 2, 1, 4, 0]
    );
    client.flush_acks().await.unwrap();
    let mut bytes = [0; 128];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let ack = parse_packet(&bytes[..len]).unwrap();
    assert_eq!(ack.property, PacketProperty::Ack);
    assert_eq!(ack.channel_id, Some(child[3]));
    assert_eq!(ack.payload[0] & 1, 1);
}

fn poison<T>(mutex: &StdMutex<T>) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = mutex.lock().unwrap();
        panic!("inject partial state failure");
    }));
    assert!(mutex.is_poisoned());
}

#[tokio::test]
async fn poisoned_reliable_state_deactivates_without_ack_or_repeat_panic() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    poison(&client.transport.received_reliable);
    client.handle_channeled(0, 0, &[]).await.unwrap();
    client.flush_acks().await.unwrap();
    assert!(client.reliable_receive_state().is_none());
    assert!(!client.transport.in_use.load(Ordering::Relaxed));
    assert!(!client.transport.connected.load(Ordering::Relaxed));
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
    let mut bytes = [0; 128];
    assert!(
        time::timeout(Duration::from_millis(20), server.recv(&mut bytes))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn poisoned_metadata_deactivates_and_replacement_can_refresh() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    client
        .transport
        .shared_receive_eligible
        .store(true, Ordering::Relaxed);
    poison(&client.avatar.server_avatar_metadata);
    assert!(client.metadata_state().is_none());
    assert!(!client.avatar.server_avatar_metadata.is_poisoned());
    assert!(!client
        .transport
        .shared_receive_eligible
        .load(Ordering::Relaxed));
    assert!(client.avatar.force_avatar_keyframe.load(Ordering::Relaxed));
    assert!(!client.transport.connected.load(Ordering::Acquire));
    assert!(!client.transport.in_use.load(Ordering::Acquire));
    let replacement = test_client(1, server.local_addr().unwrap()).await;
    *replacement.metadata_state() = Some(ServerAvatarMetadata {
        sync_interval_ms: 20,
        base_multiplier: 1.0,
        increase_rate: 1.0,
        slowest_send_rate_secs: 5.0,
        uplink_delta_enabled: true,
    });
    replacement.refresh_shared_receive_eligibility();
    assert!(replacement.metadata_state().is_some());
    assert!(replacement
        .transport
        .shared_receive_eligible
        .load(Ordering::Acquire));
    let metadata = replacement.metadata_state().unwrap();
    assert!(replacement
        .avatar
        .pose
        .lock()
        .await
        .write_unity_avatar_datagram(1.0, 0.0, metadata, true, 0.0)
        .is_some());
}
