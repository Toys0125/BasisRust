use super::{loopback_addr, test_peer_state};
use crate::wire::PacketProperty;
#[cfg(target_os = "linux")]
use crate::wire::LITENETLIB_INITIAL_MTU;
use crate::TransportHandle;
use basis_protocol::channels;
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn dedicated_sender_preserves_the_receive_file_description_mode() {
    use rustix::fs::{fcntl_getfl, OFlags};

    for workers in [1, 2] {
        let (handle, _tx, _rx) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, workers)
                .await
                .unwrap();
        let sender = handle.dedicated_unreliable_sender().unwrap();
        let socket = sender.synchronous_sender.as_deref().unwrap();
        let check = || {
            let flags = fcntl_getfl(socket).unwrap();
            assert_eq!(flags.contains(OFlags::NONBLOCK), workers > 1);
            assert_eq!(handle.socket.is_some(), workers > 1);
            if workers == 1 {
                // Linux can round SO_RCVTIMEO up to the next scheduler tick.
                let timeout = socket.read_timeout().unwrap().unwrap();
                assert!((Duration::from_millis(50)..Duration::from_millis(100)).contains(&timeout));
            }
        };
        check();
        let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let destination = receiver.local_addr().unwrap();
        assert!(sender.try_send_raw_to(b"test", destination).unwrap());
        check();
        handle.shutdown();
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn single_and_grouped_sends_keep_distinct_segmentation_thresholds() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut peer = test_peer_state(0);
    Arc::get_mut(&mut peer).unwrap().addr = receiver.local_addr().unwrap();
    handle.peers.insert(0, peer);
    let session = handle.peer_session(0).unwrap();
    let mtu = session.mtu();
    for (count, size, single_gso, grouped_gso) in [
        (15, 300, false, false),
        (16, mtu / 16, true, false),
        (16, mtu / 4 - 1, true, false),
        (16, mtu / 4, true, true),
    ] {
        let packets = vec![(channels::VOICE, vec![1u8; size], None); count];
        assert_eq!(crate::linux_udp::gso_candidate(&packets, mtu), single_gso);
        let before = sender.stats_snapshot().raw_packets_sent;
        let (sent, result) = sender
            .try_send_unreliable_groups_with_failures([(&session, packets.as_slice())], |_| {
                panic!("unexpected send failure")
            });
        result.unwrap();
        let datagrams = sender.stats_snapshot().raw_packets_sent - before;
        assert!(datagrams > 1);
        assert_eq!(sent, if grouped_gso { 0 } else { datagrams as usize });
        for _ in 0..datagrams {
            let mut packet = [0; LITENETLIB_INITIAL_MTU];
            let len = time::timeout(Duration::from_secs(1), receiver.recv(&mut packet))
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                PacketProperty::from_byte(packet[0]),
                Some(PacketProperty::Unreliable | PacketProperty::CompactMerged)
            ));
            assert!(len > size);
        }
    }
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn sendmmsg_matches_scalar_bytes_source_port_and_counters_across_sessions() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let mut targets = Vec::new();
    for id in 0..3 {
        let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(id);
        Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
        handle.peers.insert(id, peer);
        targets.push((socket, handle.peer_session(id).unwrap()));
    }
    let packets = [
        (channels::VOICE, vec![5; 25], Some((3, 42))),
        (channels::VOICE_LARGE, vec![7; 290], None),
    ];
    let groups = [
        (&targets[0].1, &packets[..]),
        (&targets[1].1, &packets[..1]),
    ];
    let mut expected = Vec::new();
    for (index, (session, frames)) in groups.iter().enumerate() {
        assert_eq!(
            sender
                .try_send_session_many_unreliable_packets(session, frames)
                .unwrap(),
            1
        );
        let mut bytes = [0; 1200];
        let n = time::timeout(Duration::from_secs(1), targets[index].0.recv(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        expected.push(bytes[..n].to_vec());
    }
    let before = sender.stats_snapshot();
    // Reuse the last ID before the flush. No queued bytes can go to its old address.
    handle.peers.insert(2, test_peer_state(2));
    // Fill one 64-datagram batch, then flush the last two entries on their own.
    let sends_per_target = 33;
    let total = sends_per_target * groups.len();
    let requests = groups
        .into_iter()
        .cycle()
        .take(total)
        .chain([(&targets[2].1, &packets[..])]);
    let (sent, result) = sender
        .try_send_unreliable_groups_with_failures(requests, |_| panic!("unexpected send failure"));
    result.unwrap();
    assert_eq!(sent, total);
    for (i, (socket, _)) in targets.iter().take(2).enumerate() {
        for _ in 0..sends_per_target {
            let mut bytes = [0; 1200];
            let (n, source) = time::timeout(Duration::from_secs(1), socket.recv_from(&mut bytes))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(source, handle.local_addr().unwrap());
            assert_eq!(bytes[..n], expected[i]);
        }
    }
    let stats = sender.stats_snapshot();
    assert_eq!(
        stats.raw_packets_sent - before.raw_packets_sent,
        total as u64
    );
    assert_eq!(
        stats.raw_bytes_sent - before.raw_bytes_sent,
        before.raw_bytes_sent * sends_per_target as u64
    );
    assert!(targets[2].0.try_recv(&mut [0; 1200]).is_err());
}

#[tokio::test]
async fn scalar_groups_report_each_hard_error_and_skip_stale_or_blocked_targets() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    sender.set_compact_merge_send(false);
    let mut sessions = Vec::new();
    for id in 0..5 {
        let mut peer = test_peer_state(id);
        Arc::get_mut(&mut peer).unwrap().addr = loopback_addr(30000 + id);
        handle.peers.insert(id, peer);
        sessions.push(handle.peer_session(id).unwrap());
    }
    handle.peers.insert(1, test_peer_state(1));
    sessions[2].state.read_gate.close_admission();
    handle
        .hooks
        .blocked_send_addrs
        .write()
        .insert(sessions[3].state.addr);
    let invalid = [(channels::VOICE, Bytes::from(vec![0; 65536]))];
    let mut failures = Vec::new();
    let (batched, result) = sender.try_send_unreliable_groups_with_failures(
        sessions.iter().map(|session| (session, invalid.as_slice())),
        |session| failures.push(session.peer_id()),
    );
    assert!(result.is_err());
    assert_eq!(batched, 0);
    assert_eq!(failures, [0, 4]);
    let stats = handle.stats_snapshot();
    assert_eq!(stats.raw_packets_sent, 0);
    assert_eq!(stats.raw_send_would_block, 1);
    assert_eq!(stats.non_reliable_dropped_datagrams, 1);
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn sendmmsg_revalidates_entries_at_flush_even_if_no_new_group_is_added() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    for id in 0..2 {
        handle.peers.insert(id, test_peer_state(id));
    }
    let first = handle.peer_session(0).unwrap();
    let second = handle.peer_session(1).unwrap();
    let packets = [(channels::VOICE, Bytes::from_static(b"discard"))];
    let groups = [(&first, &packets[..]), (&second, &packets[..])]
        .into_iter()
        .chain(std::iter::from_fn(|| {
            handle.peers.insert(0, test_peer_state(0));
            second.state.read_gate.close_admission();
            None
        }));
    let (batched, result) = sender.try_send_unreliable_groups_with_failures(groups, |_| {
        panic!("retired sessions are skipped")
    });
    result.unwrap();
    assert_eq!(batched, 0);
    assert_eq!(sender.stats_snapshot().raw_packets_sent, 0);
}

#[tokio::test]
async fn group_failure_is_isolated_without_replaying_the_successful_prefix() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut peer = test_peer_state(0);
    Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
    handle.peers.insert(0, peer);
    let session = handle.peer_session(0).unwrap();
    let valid = [(channels::VOICE, Bytes::from_static(b"one"))];
    let later = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut other = test_peer_state(1);
    Arc::get_mut(&mut other).unwrap().addr = later.local_addr().unwrap();
    handle.peers.insert(1, other);
    let other_session = handle.peer_session(1).unwrap();
    let suffix = [(channels::VOICE, Bytes::from_static(b"three"))];
    // The second datagram cannot fit in any UDP packet. Linux accepts
    // the prefix, then the ordinary path reports the oversized suffix.
    let invalid = [(channels::VOICE, Bytes::from(vec![0u8; 65536]))];
    let mut failed = Vec::new();
    let (batched, result) = sender.try_send_unreliable_groups_with_failures(
        [
            (&session, &valid[..]),
            (&session, &invalid[..]),
            (&other_session, &suffix[..]),
        ],
        |peer| failed.push(peer.peer_id()),
    );
    assert!(result.is_err());
    assert_eq!(batched, usize::from(cfg!(target_os = "linux")));
    assert_eq!(failed, [session.peer_id()]);
    let mut bytes = [0; 32];
    let n = time::timeout(Duration::from_secs(1), socket.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[2..n], b"one");
    let m = time::timeout(Duration::from_secs(1), later.recv(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes[2..m], b"three");
    assert_eq!(sender.stats_snapshot().raw_packets_sent, 2);
    assert_eq!(sender.stats_snapshot().raw_bytes_sent, (n + m) as u64);
    assert!(socket.try_recv(&mut bytes).is_err());
    assert!(later.try_recv(&mut bytes).is_err());
}

#[tokio::test]
async fn dedicated_sender_preserves_source_port_merged_wire_and_statistics() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    // Pin the classic Merged framing: the default send path now packs CompactMerged.
    handle.set_compact_merge_send(false);
    let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut peer = test_peer_state(0);
    Arc::get_mut(&mut peer).unwrap().addr = receiver.local_addr().unwrap();
    handle.peers.insert(0, peer);
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let session = handle.peer_session(0).unwrap();
    let packets = [
        (channels::VOICE, Bytes::from_static(b"one")),
        (channels::VOICE_LARGE, Bytes::from_static(b"two")),
    ];
    assert_eq!(
        sender
            .try_send_session_many_unreliable_packets(&session, &packets)
            .unwrap(),
        1
    );
    let mut bytes = [0; 1200];
    let (length, source) = time::timeout(Duration::from_secs(1), receiver.recv_from(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(source, handle.local_addr().unwrap());
    assert_eq!(
        PacketProperty::from_byte(bytes[0]),
        Some(PacketProperty::Merged)
    );
    assert_eq!(&bytes[5..8], b"one");
    assert_eq!(&bytes[12..15], b"two");
    assert_eq!(handle.stats_snapshot().raw_packets_sent, 1);
    assert_eq!(handle.stats_snapshot().raw_bytes_sent, length as u64);
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn compact_voice_burst_preserves_both_segments_and_short_tail() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut peer = test_peer_state(0);
    Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
    handle.peers.insert(0, peer);
    let session = handle.peer_session(0).unwrap();
    let frames: Vec<_> = (0..20)
        .map(|i| (channels::VOICE, vec![i; 80], None))
        .collect();
    let mut expected = Vec::new();
    crate::framing::emit_unreliable(
        session.state.connection_number,
        session.mtu(),
        true,
        &frames,
        |packet| {
            expected.push(packet.to_vec());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(expected.len(), 2);
    assert!(expected[1].len() < expected[0].len());
    assert_eq!(
        sender
            .try_send_session_many_unreliable_packets(&session, &frames)
            .unwrap(),
        expected.len()
    );
    let mut buf = [0; 1500];
    for packet in expected {
        let n = time::timeout(Duration::from_secs(1), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], packet.as_slice());
    }
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn sendmmsg_batches_many_small_messages_per_receiver_without_gso_kickout() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let sender = handle.dedicated_unreliable_sender().unwrap();
    let mut targets = Vec::new();
    for id in 0..4 {
        let socket = UdpSocket::bind(loopback_addr(0)).await.unwrap();
        let mut peer = test_peer_state(id);
        Arc::get_mut(&mut peer).unwrap().addr = socket.local_addr().unwrap();
        handle.peers.insert(id, peer);
        targets.push((socket, handle.peer_session(id).unwrap()));
    }
    // 24 small messages per receiver pack into 1 compact datagram each, so all
    // 4 receivers should travel via sendmmsg rather than kicking out to GSO.
    let packets: Vec<_> = (0..24)
        .map(|i| (channels::DELTA_AVATAR, vec![i as u8; 24], None))
        .collect();
    let groups: Vec<_> = targets
        .iter()
        .map(|(_, session)| (session, packets.as_slice()))
        .collect();
    let (sent, result) = sender
        .try_send_unreliable_groups_with_failures(groups, |_| panic!("unexpected send failure"));
    result.unwrap();
    assert_eq!(sent, 4);
    for (socket, _) in &targets {
        let mut buf = [0u8; 1500];
        let n = time::timeout(Duration::from_secs(1), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            PacketProperty::from_byte(buf[0]),
            Some(PacketProperty::CompactMerged)
        );
        assert!(n > 24);
    }
}
