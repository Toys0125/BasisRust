use super::{loopback_addr, test_peer_state};
use crate::reliable::send::{
    build_outbound_packet, enqueue_reliable_payload, record_pending_reliable,
};
use crate::reliable::staging::StagedDatagram;
use crate::stats::TransportStats;
use crate::wire::DeliveryMethod;
use crate::{TransportDepthSnapshot, TransportHandle};
use basis_protocol::channels;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn transport_depths_track_actual_queues_and_disconnection() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    // Keep this queue-assembly test independent of the background dispatch timing.
    handle.shutdown();
    assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    enqueue_reliable_payload(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[1]);
    let built = build_outbound_packet(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[2]);
    let (channel_id, sequence) = built.reliable_key.unwrap();
    record_pending_reliable(&peer, channel_id, sequence, built.bytes.clone(), None);
    peer.send
        .pending_datagrams
        .lock()
        .push_back(StagedDatagram {
            bytes: built.bytes,
            oldest_generation: 0,
        });
    assert_eq!(
        handle.depths_snapshot(),
        TransportDepthSnapshot {
            peers: 1,
            reliable_pending: 1,
            reliable_queued: Some(1),
            pending_datagrams: Some(1),
        }
    );

    handle.disconnect(peer.id, "test").await.unwrap();
    // A retained Arc to old peer queues must not count as a live transport depth.
    assert_eq!(peer.total_pending(), 1);
    assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
}

#[tokio::test]
async fn contended_depth_sampling_does_not_wait_or_hold_peer_map_guards() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    enqueue_reliable_payload(&peer, channels::CHAT, DeliveryMethod::ReliableOrdered, &[1]);
    let outgoing = peer.send.outgoing_reliable.lock();
    let datagrams = peer.send.pending_datagrams.lock();
    let (tx, rx) = std::sync::mpsc::channel();
    let sampling_handle = handle.clone();
    let worker = std::thread::spawn(move || {
        tx.send(sampling_handle.depths_snapshot()).unwrap();
    });
    let result = rx.recv_timeout(Duration::from_secs(1));
    // While queue guards are still held, a returned sampler must leave the peer map free.
    if result.is_ok() {
        handle.peers.remove(&peer.id);
    }
    // Release locks even on failure so a regression cannot leave a worker stuck forever.
    drop(datagrams);
    drop(outgoing);
    worker.join().unwrap();
    let snapshot = result.expect("sampling must not wait for contended queue locks");
    assert_eq!(snapshot.peers, 1);
    assert_eq!(snapshot.reliable_pending, 0);
    assert_eq!(snapshot.reliable_queued, None);
    assert_eq!(snapshot.pending_datagrams, None);
    assert_eq!(handle.depths_snapshot(), TransportDepthSnapshot::default());
}

#[tokio::test]
async fn non_reliable_drop_counter_excludes_retries_and_respects_statistics_toggle() {
    let (handle, _events) =
        TransportHandle::bind_with_statistics_options(loopback_addr(0), true, false)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.hooks.blocked_send_addrs.write().insert(peer.addr);
    let session = handle.peer_session(peer.id).unwrap();

    // Retained reliable/ACK datagrams and MTU probes use this raw path.
    assert!(!handle.try_send_raw_to(&[1], peer.addr).unwrap());
    assert_eq!(handle.stats_snapshot().raw_send_would_block, 1);
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);

    let single = [(channels::AVATAR, Bytes::from_static(&[1]))];
    assert_eq!(
        handle
            .try_send_session_many_unreliable_packets(&session, &single)
            .unwrap(),
        0
    );
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);

    let merged = [single[0].clone(), single[0].clone()];
    assert_eq!(
        handle
            .try_send_session_many_unreliable_packets(&session, &merged)
            .unwrap(),
        0
    );
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 2);

    // Exercise the flush, oversized, and trailing-merged branches (three datagrams).
    let split = [
        single[0].clone(),
        (channels::AVATAR, Bytes::from(vec![1; 1300])),
        single[0].clone(),
    ];
    assert_eq!(
        handle
            .try_send_session_many_unreliable_packets(&session, &split)
            .unwrap(),
        0
    );
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 5);

    assert!(handle.queue_reliable_ordered_session(&session, channels::CHAT, &[3]));
    assert_eq!(
        handle
            .try_send_session_many_unreliable_packets(&session, &merged)
            .unwrap(),
        0
    );
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 6);
    assert_eq!(handle.queued_reliable_count(), 1);
    assert_eq!(handle.stats_snapshot().raw_send_would_block, 7);

    handle.set_statistics_enabled(false);
    handle
        .try_send_session_many_unreliable_packets(&session, &single)
        .unwrap();
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);
    assert_eq!(
        handle
            .stats
            .non_reliable_dropped_datagrams
            .load(Ordering::Relaxed),
        6
    );
    handle.set_statistics_enabled(true);
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 0);
    handle
        .try_send_session_many_unreliable_packets(&session, &single)
        .unwrap();
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);

    handle.disconnect(peer.id, "test").await.unwrap();
    handle
        .try_send_session_many_unreliable_packets(&session, &single)
        .unwrap();
    assert_eq!(handle.stats_snapshot().non_reliable_dropped_datagrams, 1);
}

#[test]
fn extended_reliable_counters_do_not_collect_until_enabled() {
    let peer = test_peer_state(1);
    let stats = TransportStats::new(true, false);

    record_pending_reliable(&peer, 1, 0, vec![1], Some(&stats));
    assert_eq!(stats.reliable_window_fills.load(Ordering::Relaxed), 0);

    stats.extended_enabled.store(true, Ordering::Relaxed);
    record_pending_reliable(&peer, 1, 1, vec![2], Some(&stats));
    assert_eq!(stats.reliable_window_fills.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn traffic_and_extended_statistics_toggle_and_reset_independently() {
    let (handle, _) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    handle.set_statistics_enabled(true);
    handle.set_extended_statistics_enabled(true);
    handle.record_raw_sent(2, || 13);
    handle
        .stats
        .ordered_reorder_buffered
        .fetch_add(3, Ordering::Relaxed);

    handle.set_statistics_enabled(false);
    handle.record_raw_sent(5, || {
        panic!("disabled traffic counters must skip byte accounting")
    });
    let snapshot = handle.stats_snapshot();
    assert_eq!(snapshot.raw_bytes_sent, 0);
    assert_eq!(snapshot.ordered_reorder_buffered, 3);

    handle.set_statistics_enabled(true);
    assert_eq!(handle.stats_snapshot().raw_packets_sent, 0);
    handle.record_raw_received(42);
    handle.set_extended_statistics_enabled(false);
    assert_eq!(handle.stats_snapshot().ordered_reorder_buffered, 0);
    handle.set_extended_statistics_enabled(true);
    let snapshot = handle.stats_snapshot();
    assert_eq!(snapshot.raw_bytes_received, 42);
    assert_eq!(snapshot.ordered_reorder_buffered, 0);
}
