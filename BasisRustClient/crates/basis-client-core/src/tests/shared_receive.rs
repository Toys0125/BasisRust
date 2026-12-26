//! Linux shared UDP receive, handoff and load-sink filtering.
use super::{test_client, test_client_with_voice_diagnostics};
use crate::receiver::{
    shared_maintenance_loop, shared_receive_registration_matches, shared_receiver_process_merged,
    shared_receiver_process_raw, shared_receiver_send_mtu_ok,
};
use crate::shutdown::Shutdown;
use crate::transport::{parse_packet, LITENETLIB_MAX_MTU};
use basis_protocol::channels;
use basis_protocol::io::NetWriter;
use basis_protocol::messages::{BasisSerialize, ClientMetaDataMessage};
use basis_transport::wire::{build_ack_packet, ACK_BITMAP_SIZE};
use basis_transport::{
    DeliveryMethod, PacketProperty, LITENETLIB_INITIAL_MTU, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use std::os::fd::AsRawFd;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};
use tokio::time;
use uuid::Uuid;

#[tokio::test]
async fn shared_sink_reliable_sequenced_acks_through_receive_handoff() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let channel = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::ReliableSequenced);
    let packet = [PacketProperty::Channeled as u8, 4, 0, channel];
    client.handle_packet(&packet).await.unwrap();
    client
        .reliable_receive_state()
        .unwrap()
        .take_dirty_channels();
    client.transport.ack_pending.store(false, Ordering::Relaxed);

    let mut classic = vec![PacketProperty::Merged as u8, 4, 0];
    classic.extend_from_slice(&packet);
    assert!(shared_receiver_process_merged(&client, &classic).is_empty());
    assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, 4];
    compact.extend_from_slice(&[PacketProperty::Channeled as u8, 3, 0, channel]);
    assert!(shared_receiver_process_merged(&client, &compact).is_empty());
    assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
    client.flush_acks().await.unwrap();
    let mut buffer = [0; 32];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buffer[..len], &[PacketProperty::Ack as u8, 4, 0, channel]);

    let plain = DeliveryMethod::channel_id(channels::VOICE, DeliveryMethod::Sequenced);
    assert!(!shared_receiver_process_raw(
        &client,
        &[PacketProperty::Channeled as u8, 4, 0, plain]
    ));
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[tokio::test]
async fn shared_receive_rejects_nested_merged_containers() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let initial_drops = client.hooks.packet_diagnostics.snapshot()[4];

    for property in [PacketProperty::Merged, PacketProperty::CompactMerged] {
        let nested = [property as u8 | 0x20, 0];
        let mut outer = vec![PacketProperty::Merged as u8];
        outer.extend_from_slice(&(nested.len() as u16).to_le_bytes());
        outer.extend_from_slice(&nested);
        assert!(shared_receiver_process_merged(&client, &outer).is_empty());
    }
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot()[4] - initial_drops,
        2
    );
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
}

#[tokio::test]
async fn linux_voice_sink_preserves_standalone_and_merged_voice() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client_with_voice_diagnostics(4, server.local_addr().unwrap(), true).await;
    let addr = (
        "127.0.0.1",
        client.transport.socket.local_addr().unwrap().port(),
    );
    crate::net::configure_load_sink_socket(&client.transport.socket, client.receive_policy())
        .unwrap();
    let bare = [
        PacketProperty::Unreliable as u8,
        channels::VOICE,
        7,
        1,
        0,
        0xf8,
        0,
    ];
    let mut classic = vec![PacketProperty::Merged as u8, bare.len() as u8, 0];
    classic.extend_from_slice(&bare);
    let compact = [
        PacketProperty::CompactMerged as u8,
        channels::VOICE_LARGE,
        6,
        7,
        0,
        2,
        0,
        0xf8,
        0,
    ];
    server
        .send_to(
            &[PacketProperty::Unreliable as u8, channels::AVATAR, 1],
            addr,
        )
        .await
        .unwrap();
    for frame in [bare.as_slice(), classic.as_slice(), compact.as_slice()] {
        server.send_to(frame, addr).await.unwrap();
        let mut buf = [0u8; 32];
        let len = time::timeout(
            Duration::from_secs(1),
            client.transport.socket.recv(&mut buf),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&buf[..len], frame);
        match PacketProperty::from_byte(frame[0]).unwrap() {
            PacketProperty::Merged | PacketProperty::CompactMerged => {
                assert!(shared_receiver_process_merged(&client, frame).is_empty())
            }
            _ => client.handle_packet(frame).await.unwrap(),
        }
    }
    assert_eq!(
        client
            .hooks
            .voice_diagnostics
            .as_ref()
            .unwrap()
            .receive_counts_for_test(7),
        (3, 1)
    );
}

#[tokio::test]
async fn shared_reliable_voice_reaches_diagnostics_only_once_across_handoff() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client_with_voice_diagnostics(4, server.local_addr().unwrap(), true).await;
    let sink = test_client(5, server.local_addr().unwrap()).await;
    for (i, channel) in [
        channels::VOICE,
        channels::VOICE_LARGE,
        channels::SHOUT_VOICE,
    ]
    .into_iter()
    .enumerate()
    {
        let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
        let mut packet = vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 7];
        if channel != channels::VOICE {
            packet.push(0);
        }
        packet.extend_from_slice(&[i as u8 + 1, 0, 0xf8, 0]);
        assert!(!shared_receiver_process_raw(&sink, &packet));
        assert!(sink.transport.ack_pending.swap(false, Ordering::Relaxed));
        // The shared receiver must not ACK a new voice packet before normal
        // dispatch sees it. Duplicate packets still need an ACK.
        for _ in 0..2 {
            assert!(shared_receiver_process_raw(&client, &packet));
            assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
            client.handle_packet(&packet).await.unwrap();
            assert!(client.transport.ack_pending.swap(false, Ordering::Relaxed));
        }
        assert_eq!(
            client
                .hooks
                .voice_diagnostics
                .as_ref()
                .unwrap()
                .receive_counts_for_test(7),
            (i as u64 + 1, 0)
        );
    }
}

#[tokio::test]
async fn shared_receiver_echoes_only_valid_mtu_probe() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(1, server.local_addr().unwrap()).await;
    Arc::get_mut(&mut client)
        .unwrap()
        .transport
        .connection_number = 2;
    let fd = client.transport.socket.as_raw_fd();
    let make_probe = |mtu: usize| {
        let mut packet = vec![0u8; mtu];
        packet[0] = PacketProperty::MtuCheck as u8 | (2 << 5);
        packet[1..5].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet[5..13].copy_from_slice(&0x0123_4567_89ab_cdefu64.to_le_bytes());
        packet[mtu - 4..].copy_from_slice(&(mtu as i32).to_le_bytes());
        packet
    };
    let probe = make_probe(1164);

    let mut bad_size = probe.clone();
    bad_size[1] ^= 1;
    let mut bad_trailer = probe.clone();
    bad_trailer[probe.len() - 1] ^= 1;
    let mut bad_padding = probe.clone();
    bad_padding[13] = 1;
    let mut bad_connection = probe.clone();
    bad_connection[0] = PacketProperty::MtuCheck as u8 | (1 << 5);
    for mut invalid in [
        bad_size,
        bad_trailer,
        bad_padding,
        bad_connection,
        make_probe(LITENETLIB_INITIAL_MTU - 1),
        make_probe(LITENETLIB_MAX_MTU + 1),
    ] {
        shared_receiver_send_mtu_ok(&client, fd, &mut invalid);
    }
    let mut received = [0u8; 2048];
    assert!(
        time::timeout(Duration::from_millis(50), server.recv(&mut received))
            .await
            .is_err()
    );

    for mtu in [LITENETLIB_INITIAL_MTU, 1164, LITENETLIB_MAX_MTU] {
        let mut probe = make_probe(mtu);
        let mut expected = probe.clone();
        expected[0] = PacketProperty::MtuOk as u8 | (2 << 5);
        shared_receiver_send_mtu_ok(&client, fd, &mut probe);
        let len = time::timeout(Duration::from_secs(1), server.recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(len, mtu);
        assert_eq!(&received[..len], expected);
    }
}

#[tokio::test]
async fn shared_receive_keeps_one_reliable_window_across_merged_and_compact_packets() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    // The shared epoll fast path handles Merged and CompactMerged reliably, updating
    // the same persistent window while discarding application payload for load sinks.
    let seq1 = vec![PacketProperty::Channeled as u8, 1, 0, channel_id, 0];
    assert!(!shared_receiver_process_raw(&client, &seq1));
    let seq2 = vec![PacketProperty::Channeled as u8, 2, 0, channel_id, 0];
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(seq2.len() as u16).to_le_bytes());
    merged.extend_from_slice(&seq2);
    assert!(shared_receiver_process_merged(&client, &merged).is_empty());
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));

    // Compact unreliable-only traffic remains allocation-free and produces no handoff.
    let compact_unreliable = [
        PacketProperty::CompactMerged as u8,
        channels::PLAYER_AVATAR_HIGH,
        1,
        7,
    ];
    assert!(shared_receiver_process_merged(&client, &compact_unreliable).is_empty());

    // A CompactMerged raw SCENE packet participates in the same ACK bitmap.
    let scene_channel =
        DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    let seq3 = vec![PacketProperty::Channeled as u8, 3, 0, scene_channel, 0];
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, seq3.len() as u8];
    compact.extend_from_slice(&seq3);
    assert!(shared_receiver_process_merged(&client, &compact).is_empty());

    let clients = Arc::new(Mutex::new(vec![Arc::clone(&client)]));
    let refresh = Arc::new(Notify::new());
    let shutdown = Shutdown::new();
    let task = tokio::spawn({
        let clients = Arc::clone(&clients);
        let refresh = Arc::clone(&refresh);
        let shutdown = shutdown.clone();
        async move { shared_maintenance_loop(clients, refresh, shutdown).await }
    });

    // The persistent window flushes header 0 with bits 1, 2 and 3 after the shared
    // maintenance tick, even though sequence zero has not arrived yet.
    let mut buffer = [0u8; 2048];
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert_eq!(
        u16::from_le_bytes([buffer[1], buffer[2]]),
        0,
        "the C# receive window remains anchored at zero after losing sequence zero"
    );
    assert_eq!(buffer[3], channel_id);
    assert_eq!(buffer[4] & 0b110, 0b110);

    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert_eq!(buffer[3], scene_channel);
    assert_eq!(buffer[4] & 0b1000, 0b1000);

    // A duplicate CompactMerged packet is ACKed from the accumulated window.
    assert!(shared_receiver_process_merged(&client, &compact).is_empty());
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));
    client.transport.ack_pending.store(false, Ordering::Relaxed);
    client.flush_acks().await.unwrap();
    let len = time::timeout(Duration::from_secs(1), server.recv(&mut buffer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parse_packet(&buffer[..len]).unwrap().property,
        PacketProperty::Ack
    );
    assert!(
        time::timeout(Duration::from_millis(40), server.recv(&mut buffer))
            .await
            .is_err(),
        "discardable reliable payloads must never reach application dispatch"
    );

    shutdown.request();
    refresh.notify_one();
    let _ = time::timeout(Duration::from_secs(1), task).await;
}

#[tokio::test]
async fn shared_receive_hands_critical_reliable_packets_to_normal_dispatch() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;

    let mut metadata = NetWriter::new();
    ClientMetaDataMessage {
        player_uuid: "test-uuid".to_string(),
        player_display_name: "test".to_string(),
        player_platform: "Headless".to_string(),
    }
    .serialize(&mut metadata)
    .unwrap();
    metadata.put_i32(20);
    metadata.put_i32(1);
    metadata.put_f32(0.0);
    metadata.put_f32(2.5);
    metadata.put_i32(1500);
    metadata.put_bytes_with_length(&[]).unwrap();
    metadata.put_u16(0);
    metadata.put_u8(1);

    let auth_channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    let metadata_channel =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let delta_channel =
        DeliveryMethod::channel_id(channels::DELTA_AVATAR, DeliveryMethod::ReliableOrdered);

    client
        .send_reliable_ordered(channels::AUTH_IDENTITY, b"pending-ack")
        .await
        .unwrap();

    let mut auth_payload = NetWriter::default();
    auth_payload.put_bytes_with_length(&[7u8; 32]).unwrap();
    auth_payload.put_bytes_with_length(&[8u8; 32]).unwrap();
    auth_payload.put_bytes_with_length(b"server-uuid").unwrap();
    let auth = [
        vec![PacketProperty::Channeled as u8, 0, 0, auth_channel],
        auth_payload.into_vec(),
    ]
    .concat();
    let metadata_packet = [
        vec![PacketProperty::Channeled as u8, 0, 0, metadata_channel],
        metadata.into_vec(),
    ]
    .concat();
    let mut ack_bits = [0; ACK_BITMAP_SIZE];
    ack_bits[0] = 1;
    let ack = build_ack_packet(0, auth_channel, 0, &ack_bits);

    let mut merged = vec![PacketProperty::Merged as u8];
    for packet in [&ack[..], &auth[..], &metadata_packet[..]] {
        merged.extend_from_slice(&(packet.len() as u16).to_le_bytes());
        merged.extend_from_slice(packet);
    }
    let handoff = shared_receiver_process_merged(&client, &merged);
    assert_eq!(handoff, vec![&ack[..], &auth[..], &metadata_packet[..]]);
    assert!(client.metadata_state().is_none());
    assert!(!client.transport.ack_pending.load(Ordering::Relaxed));
    client.handle_packet(handoff[0]).await.unwrap();
    assert!(
        client.transport.pending_reliable.lock().await.is_empty(),
        "the ACK handed out of Merged must release the matching send-window packet"
    );
    for packet in handoff.into_iter().skip(1) {
        client.handle_packet(packet).await.unwrap();
    }
    assert!(client.metadata_state().is_some());
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));

    let delta = [
        PacketProperty::Channeled as u8,
        0,
        0,
        delta_channel,
        channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST,
    ];
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, delta.len() as u8];
    compact.extend_from_slice(&delta);
    let handoff = shared_receiver_process_merged(&client, &compact);
    assert_eq!(handoff, vec![&delta[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[delta_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert!(client.avatar.force_avatar_keyframe.load(Ordering::Acquire));
}

#[tokio::test]
async fn shared_receive_dispatches_single_and_batched_net_id_assignments() {
    use basis_protocol::messages::{
        NetIdMessage, ServerNetIdMessage, ServerUniqueIdMessages, UshortUniqueIdMessage,
    };

    fn channel_packet(channel_id: u8, sequence: u16, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![PacketProperty::Channeled as u8];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(payload);
        packet
    }

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    let manager_id = |id| ServerNetIdMessage {
        net_id_message: NetIdMessage {
            player_id: crate::image_benchmark::IMAGE_MANAGER_IDENTIFIER.to_owned(),
        },
        ushort_unique_id_message: UshortUniqueIdMessage {
            unique_id_ushort: id,
        },
    };

    let mut single_payload = NetWriter::new();
    manager_id(42).serialize(&mut single_payload).unwrap();
    let single_channel =
        DeliveryMethod::channel_id(channels::NET_ID_ASSIGN, DeliveryMethod::ReliableOrdered);
    let single = channel_packet(single_channel, 1, single_payload.as_slice());
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(single.len() as u16).to_le_bytes());
    merged.extend_from_slice(&single);
    let handoff = shared_receiver_process_merged(&client, &merged);
    assert_eq!(handoff, vec![&single[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[single_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert_eq!(client.hooks.image_network_id.load(Ordering::Acquire), 42);
    assert!(client.reliable_receive_state().unwrap().started[single_channel as usize]);

    let mut batch_payload = NetWriter::new();
    ServerUniqueIdMessages {
        messages: vec![
            manager_id(43),
            ServerNetIdMessage {
                net_id_message: NetIdMessage {
                    player_id: "another-manager".into(),
                },
                ushort_unique_id_message: UshortUniqueIdMessage {
                    unique_id_ushort: 99,
                },
            },
        ],
    }
    .serialize(&mut batch_payload)
    .unwrap();
    let batch_channel =
        DeliveryMethod::channel_id(channels::NET_ID_ASSIGNS, DeliveryMethod::ReliableOrdered);
    let batch = channel_packet(batch_channel, 1, batch_payload.as_slice());
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, batch.len() as u8];
    compact.extend_from_slice(&batch);
    let handoff = shared_receiver_process_merged(&client, &compact);
    assert_eq!(handoff, vec![&batch[..]]);
    assert!(!client.reliable_receive_state().unwrap().started[batch_channel as usize]);
    client.handle_packet(handoff[0]).await.unwrap();
    assert_eq!(client.hooks.image_network_id.load(Ordering::Acquire), 43);
    assert!(client.reliable_receive_state().unwrap().started[batch_channel as usize]);
}

#[tokio::test]
async fn shared_receive_keeps_scene_reliable_only_for_scene_observers() {
    fn scene_packet(sequence: u16) -> Vec<u8> {
        let channel_id =
            DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
        let timestamp = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64;
        let mut packet = vec![PacketProperty::Channeled as u8];
        packet.extend_from_slice(&sequence.to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(&7u16.to_le_bytes());
        packet.extend_from_slice(&60000u16.to_le_bytes());
        packet.extend_from_slice(b"BSCR");
        packet.extend_from_slice(&1u32.to_le_bytes());
        packet.extend_from_slice(&1u64.to_le_bytes());
        packet.extend_from_slice(&timestamp.to_le_bytes());
        packet
    }

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut observer = test_client(1, server.local_addr().unwrap()).await;
    let session = Arc::new(crate::scene::SceneSession::new(24, None, 2));
    Arc::get_mut(&mut observer).unwrap().hooks.scene_session = Some(session.clone());
    let wire = scene_packet(1);
    let mut compact = vec![PacketProperty::CompactMerged as u8, 0x40, wire.len() as u8];
    compact.extend_from_slice(&wire);
    let handoff = shared_receiver_process_merged(&observer, &compact);
    assert_eq!(handoff, vec![&wire[..]]);
    let scene_channel =
        DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    assert!(!observer.reliable_receive_state().unwrap().started[scene_channel as usize]);
    observer.handle_packet(handoff[0]).await.unwrap();

    let csv = std::env::temp_dir().join(format!("basis-shared-scene-{}.csv", Uuid::new_v4()));
    session.write_csv(&csv).unwrap();
    let report = std::fs::read_to_string(&csv).unwrap();
    let _ = std::fs::remove_file(csv);
    assert!(
        report.lines().any(|line| line == "received_messages,1"),
        "{report}"
    );

    let cache_channel = DeliveryMethod::channel_id(
        channels::DIRECT_SCENE_SERVER,
        DeliveryMethod::ReliableOrdered,
    );
    let mut cache_wire = scene_packet(1);
    cache_wire[3] = cache_channel;
    let mut cache_container = vec![
        PacketProperty::CompactMerged as u8,
        0x40,
        cache_wire.len() as u8,
    ];
    cache_container.extend_from_slice(&cache_wire);
    assert!(shared_receiver_process_merged(&observer, &cache_container).is_empty());
    assert!(observer.reliable_receive_state().unwrap().started[cache_channel as usize]);

    // Ordinary load sinks still ACK the reliable scene packet without handing its body
    // to the async scene parser.
    let sink = test_client(2, server.local_addr().unwrap()).await;
    let wire = scene_packet(2);
    let mut merged = vec![PacketProperty::Merged as u8];
    merged.extend_from_slice(&(wire.len() as u16).to_le_bytes());
    merged.extend_from_slice(&wire);
    assert!(shared_receiver_process_merged(&sink, &merged).is_empty());
    assert!(sink.reliable_receive_state().unwrap().started[scene_channel as usize]);
}

#[tokio::test]
async fn shared_receive_hands_fragmented_scene_and_cache_to_image_benchmark_client() {
    fn merged(packet: &[u8]) -> Vec<u8> {
        let mut bytes = vec![PacketProperty::Merged as u8];
        bytes.extend_from_slice(&(packet.len() as u16).to_le_bytes());
        bytes.extend_from_slice(packet);
        bytes
    }

    let dir = std::env::temp_dir().join(format!("basis-shared-image-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let image_path = dir.join("fixture.jpg");
    let mut image = vec![0x55; 5 * 1024 * 1024];
    image[..2].copy_from_slice(&[0xff, 0xd8]);
    image[2..21].copy_from_slice(&[
        0xff, 0xc0, 0x00, 0x11, 0x08, 0x08, 0x00, 0x08, 0x00, 0x08, 0x03, 0x01, 0x11, 0x00, 0x02,
        0x11, 0x00, 0x03, 0x11,
    ]);
    let last = image.len();
    image[last - 2..].copy_from_slice(&[0xff, 0xd9]);
    std::fs::write(&image_path, image).unwrap();
    let session = crate::image_benchmark::ImageBenchmarkSession::new(
        crate::image_benchmark::ImageBenchmarkOptions {
            config_path: std::path::PathBuf::new(),
            ip: "127.0.0.1".into(),
            port: 4296,
            image_path,
            output_path: dir.join("image.jsonl"),
            live_start_file: dir.join("live.marker"),
            cache_start_file: dir.join("cache.marker"),
            clients: 4,
            sharers: 3,
            cache_recipients: 1,
            egress_megabits_per_second: 200,
        },
    )
    .unwrap();
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = test_client(3, server.local_addr().unwrap()).await;
    let mut with_voice =
        test_client_with_voice_diagnostics(3, server.local_addr().unwrap(), true).await;
    Arc::get_mut(&mut with_voice).unwrap().hooks.image_benchmark = Some(session.clone());
    assert_eq!(
        with_voice.receive_policy(),
        crate::net::ReceivePolicy::Dedicated
    );
    Arc::get_mut(&mut client).unwrap().hooks.image_benchmark = Some(session);
    assert_eq!(
        client.receive_policy(),
        crate::net::ReceivePolicy::SharedUnfiltered
    );
    client.hooks.image_network_id.store(42, Ordering::Release);

    for channel in [channels::SCENE, channels::DIRECT_SCENE_SERVER] {
        let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
        let mut scene = Vec::with_capacity(3000);
        scene.extend_from_slice(&100u16.to_le_bytes());
        scene.extend_from_slice(&42u16.to_le_bytes());
        scene.push(2); // image chunk operation; unknown image id is ignored by the observer.
        scene.extend_from_slice(&[0x5a; 2995]);
        client.send_reliable_ordered(channel, &scene).await.unwrap();

        let fragment_count = scene.len().div_ceil(RELIABLE_FRAGMENT_PAYLOAD_SIZE);
        let mut received = vec![0u8; LITENETLIB_INITIAL_MTU];
        for index in 0..fragment_count {
            let length = time::timeout(Duration::from_secs(1), server.recv(&mut received))
                .await
                .unwrap()
                .unwrap();
            let packet = received[..length].to_vec();
            assert_eq!(parse_packet(&packet).unwrap().channel_id, Some(channel_id));
            let container = if index % 2 == 0 {
                merged(&packet)
            } else {
                let mut compact = vec![PacketProperty::CompactMerged as u8, 0xc0];
                compact.extend_from_slice(&(packet.len() as u16).to_le_bytes());
                compact.extend_from_slice(&packet);
                compact
            };
            let handoff = shared_receiver_process_merged(&client, &container);
            assert_eq!(
                handoff.len(),
                1,
                "fragment {index} must reach normal dispatch"
            );
            client.handle_packet(handoff[0]).await.unwrap();
        }
    }
    assert!(client.transport.in_use.load(Ordering::Acquire));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn shared_registration_replaces_reused_fd_without_retaining_old_client() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let old_client = test_client(1, server.local_addr().unwrap()).await;
    let old_weak = Arc::downgrade(&old_client);
    assert!(shared_receive_registration_matches(
        42,
        42,
        &old_weak,
        &old_client
    ));

    let replacement = test_client(1, server.local_addr().unwrap()).await;
    assert!(
        !shared_receive_registration_matches(42, 42, &old_weak, &replacement),
        "a recycled descriptor must register the new receive window"
    );
    drop(old_client);
    assert!(
        old_weak.upgrade().is_none(),
        "the epoll registry stores only Weak"
    );
}

#[tokio::test]
async fn connect_accept_filters_non_observers_only() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let observer = test_client(0, server_addr).await;
    let load_sink = test_client(1, server_addr).await;
    let mut unfiltered = test_client(2, server_addr).await;
    Arc::get_mut(&mut unfiltered)
        .unwrap()
        .hooks
        .disable_sink_filter = true;
    let mut accept = vec![0u8; 15];
    accept[0] = PacketProperty::ConnectAccept as u8;
    accept[1..9].copy_from_slice(&0i64.to_le_bytes());
    accept[11..15].copy_from_slice(&1i32.to_le_bytes());
    for client in [&observer, &load_sink, &unfiltered] {
        client.handle_packet(&accept).await.unwrap();
    }

    let unreliable = vec![
        PacketProperty::Unreliable as u8,
        channels::PLAYER_AVATAR_HIGH,
        1,
        2,
        3,
    ];
    for client in [&observer, &load_sink, &unfiltered] {
        server
            .send_to(&unreliable, client.transport.socket.local_addr().unwrap())
            .await
            .unwrap();
    }
    let mut buffer = [0u8; 64];
    for client in [&observer, &unfiltered] {
        let len = time::timeout(
            Duration::from_secs(1),
            client.transport.socket.recv(&mut buffer),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&buffer[..len], unreliable);
    }
    assert!(time::timeout(
        Duration::from_millis(50),
        load_sink.transport.socket.recv(&mut buffer)
    )
    .await
    .is_err());

    let channel_id =
        DeliveryMethod::channel_id(channels::META_DATA, DeliveryMethod::ReliableOrdered);
    let nested = vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 42];
    let mut merged = vec![PacketProperty::Merged as u8, nested.len() as u8, 0];
    merged.extend_from_slice(&nested);
    server
        .send_to(&merged, observer.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    server
        .send_to(&merged, load_sink.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    let observer_len = time::timeout(
        Duration::from_secs(1),
        observer.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&buffer[..observer_len], merged);
    let load_sink_len = time::timeout(
        Duration::from_secs(1),
        load_sink.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&buffer[..load_sink_len], merged);

    // CompactMerged can contain raw Channeled and Ack entries alongside
    // compact Unreliable avatar entries. Load sinks need those reliable
    // control packets for metadata and reliable-window progress.
    let raw_metadata = [PacketProperty::Channeled as u8, 0, 0, channel_id, 42];
    let raw_ack = [PacketProperty::Ack as u8, 0, 0, channel_id, 1];
    let compact = [
        vec![
            PacketProperty::CompactMerged as u8,
            channels::PLAYER_AVATAR_HIGH,
            1,
            7,
        ],
        vec![0x40, raw_metadata.len() as u8],
        raw_metadata.to_vec(),
        vec![0x40, raw_ack.len() as u8],
        raw_ack.to_vec(),
    ]
    .concat();
    server
        .send_to(&compact, load_sink.transport.socket.local_addr().unwrap())
        .await
        .unwrap();
    let load_sink_len = time::timeout(
        Duration::from_secs(1),
        load_sink.transport.socket.recv(&mut buffer),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        &buffer[..load_sink_len],
        compact,
        "the load-sink kernel filter must admit CompactMerged raw control entries"
    );
}

#[tokio::test]
async fn shared_receive_drop_diagnostics_preserve_reliable_prefix() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = test_client(1, server.local_addr().unwrap()).await;
    assert!(!shared_receiver_process_raw(
        &client,
        &[PacketProperty::Channeled as u8]
    ));
    let child = [PacketProperty::Channeled as u8, 0, 0, 74];
    let mut merged = vec![PacketProperty::Merged as u8, 4, 0];
    merged.extend_from_slice(&child);
    merged.push(0);
    shared_receiver_process_merged(&client, &merged);
    assert_eq!(
        client.hooks.packet_diagnostics.snapshot(),
        [0, 0, 1, 0, 1, 0]
    );
    assert!(client.transport.ack_pending.load(Ordering::Relaxed));
    assert!(client
        .reliable_receive_state()
        .unwrap()
        .ack_window(74)
        .is_some());
}
