use super::*;
use crate::avatar_sync::{
    flush::filter_fixed_mtu_oversized_sends,
    reduction_policy,
    tests::{receiver_build_test_config, receiver_build_test_peers_from_ids, register_test_peers},
    AvatarBundleCache, AvatarSyncConfig, AvatarSyncSystem, OutboundAvatarBatch, OutboundAvatarSend,
    ReceiverBuildScratch,
};
use basis_protocol::channels;
use basis_transport::UnreliablePacket;
use bytes::Bytes;
use std::time::Instant;

#[test]
fn sender_tracking_preserves_baselines_across_sparse_ids_growth_and_reclaim() {
    let mut row = SenderTracking::default();
    let baseline = || ReceiverTracking {
        incarnation: 9,
        last_seen_generation: 42,
        last_sent_ms: 100,
        late_ms: 0,
        cached_quality_index: 0,
        cached_interval_byte: 1,
        cached_interval_ms: 20,
        baseline_keyframe_generation: 41,
        baseline_quality: 0,
    };
    row.get_or_insert_with(100, 2, baseline);
    row.get_or_insert_with(u16::MAX, 2, baseline);
    assert!(row.dense.is_empty());
    row.get_or_insert_with(101, 100, baseline);
    assert_eq!(
        row.get_or_insert_with(100, 100, || unreachable!())
            .tracking
            .last_seen_generation,
        42
    );
    row.remove(&101);
    row.shrink_to_fit();
    assert!(row.dense.len() <= 2);
    assert_eq!(row.get(&100).unwrap().baseline_keyframe_generation, 41);
    assert_eq!(row.get(&u16::MAX).unwrap().incarnation, 9);
    row.invalidate_delta_baselines();
    for id in [100, u16::MAX] {
        let sender = row.get(&id).unwrap();
        assert_eq!(sender.baseline_keyframe_generation, 0);
        assert_eq!(sender.baseline_quality, u8::MAX);
        assert_eq!(sender.last_seen_generation, 42);
    }
    row.remove(&100);
    assert!(row.get(&100).is_none());
}

#[test]
fn distance_refresh_staggers_first_visit_and_reacts_to_policy_and_gpu_epochs() {
    let policy = reduction_policy(&receiver_build_test_config());
    for count in [63, 64] {
        let mut row = ReceiverTrackingState::default();
        let first = 1000;
        assert!(row.refresh_due(2, count, policy, None, first));
        let deadline = first + DISTANCE_UPDATE_INTERVAL_MS - if count >= 64 { 34 } else { 0 };
        assert!(!row.refresh_due(2, count, policy, None, deadline - 1));
        assert!(row.refresh_due(2, count, policy, None, deadline));
        // Subsequent visits use exactly one refresh interval.
        let early = deadline + DISTANCE_UPDATE_INTERVAL_MS - 1;
        assert!(!row.refresh_due(2, count, policy, None, early));
        assert!(row.refresh_due(2, count, policy, Some(1), early));
        assert!(row.refresh_due(2, count, policy, Some(2), early));
        let mut config = receiver_build_test_config();
        config.default_interval_ms += 1;
        assert!(row.refresh_due(2, count, reduction_policy(&config), Some(2), early));
    }
}

#[test]
fn delayed_sender_teardown_preserves_reused_incarnation_tracking() {
    use std::time::Duration;
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
    register_test_peers(&system, &peers);
    let _ = system
        .test_build_ctx(&peers, &config, &AvatarBundleCache::default(), 1000)
        .test_build(1, [0.0; 3], None, &mut ReceiverBuildScratch::default());
    let row = Arc::clone(system.tracking.get(&1).unwrap().value());
    let mut held = row.lock();
    let disconnect_system = system.clone();
    let disconnect = std::thread::spawn(move || disconnect_system.remove_player(2));
    let deadline = Instant::now() + Duration::from_secs(2);
    let closed = loop {
        if system
            .live_players
            .try_read()
            .is_some_and(|live| !live.contains_key(&2))
        {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        std::thread::yield_now();
    };
    if closed {
        system.register_player(2);
        held.senders
            .get_or_insert_with(2, 2, || unreachable!())
            .reset_incarnation(
                system.live_players.read()[&2],
                ReductionDecision {
                    quality: 3,
                    interval_byte: 0,
                    interval_ms: 1,
                },
            );
    }
    drop(held);
    disconnect.join().unwrap();
    assert!(
        closed,
        "teardown held admission while waiting for a receiver"
    );
    assert_eq!(
        row.lock().senders.get(&2).unwrap().incarnation,
        system.live_players.read()[&2]
    );
}

#[test]
fn fixed_mtu_batch_filter_keeps_valid_sends_and_retries_dropped_keyframe() {
    let system = AvatarSyncSystem::new(receiver_build_test_config());
    let sender = 7;
    let receiver = 9;
    system.register_player(sender);
    system.register_player(8);
    system.register_player(receiver);
    let sender_incarnation = system.live_players.read()[&sender];
    let row = Arc::clone(system.tracking.entry(receiver).or_default().value());
    row.lock()
        .senders
        .get_or_insert_with(sender, 2, || ReceiverTracking {
            incarnation: sender_incarnation,
            last_seen_generation: 12,
            last_sent_ms: 34,
            late_ms: 0,
            cached_quality_index: 3,
            cached_interval_byte: 4,
            cached_interval_ms: 56,
            baseline_keyframe_generation: 11,
            baseline_quality: 3,
        });

    let oversized = Bytes::from(vec![0; 1_199]);
    let valid = Bytes::from(vec![0; 1_120]);
    let mut batch = OutboundAvatarBatch {
        receiver,
        sends: vec![
            OutboundAvatarSend::Borrowed {
                sender_id: Some(sender),
                channel: channels::PLAYER_AVATAR_HIGH,
                payload: &oversized,
                patch: None,
            },
            OutboundAvatarSend::Borrowed {
                sender_id: Some(8),
                channel: channels::PLAYER_AVATAR_HIGH,
                payload: &valid,
                patch: None,
            },
        ],
        diagnostic_items: vec![(sender, 3, false), (8, 3, false)],
        logical_sends: 2,
        plan: None,
    };
    filter_fixed_mtu_oversized_sends(&system, &mut batch, 1_200);
    assert_eq!(batch.sends.len(), 2);
    filter_fixed_mtu_oversized_sends(&system, &mut batch, 1_198);

    assert_eq!(batch.sends.len(), 1);
    assert_eq!(batch.sends[0].payload().len(), 1_120);
    assert_eq!(batch.logical_sends, 1);
    assert_eq!(batch.diagnostic_items, vec![(8, 3, false)]);
    let tracking = row.lock();
    let retry = tracking.senders.get(&sender).unwrap();
    assert_eq!(retry.last_seen_generation, 0);
    assert_eq!(retry.last_sent_ms, 0);
    assert_eq!(retry.baseline_keyframe_generation, 0);
    assert_eq!(retry.baseline_quality, u8::MAX);
}

#[test]
fn sender_tracking_fast_seen_stays_synced_across_resets_growth_and_reclaim() {
    let mut senders = SenderTracking::default();
    let init = |incarnation, gen| ReceiverTracking {
        incarnation,
        last_seen_generation: gen,
        last_sent_ms: 100,
        late_ms: 0,
        cached_quality_index: 3,
        cached_interval_byte: 0,
        cached_interval_ms: 50,
        baseline_keyframe_generation: gen,
        baseline_quality: 3,
    };
    // Dense path
    senders.get_or_insert_with(2, 8, || init(1, 10));
    assert!(senders.fast_seen_up_to(2, 10));
    assert!(!senders.fast_seen_up_to(2, 11));

    // Reset single sender baseline (e.g. keyframe request / bypass toggle)
    senders.reset_sender_baseline(2, 999); // mismatched incarnation ignored
    assert!(senders.fast_seen_up_to(2, 10));
    senders.reset_sender_baseline(2, 1);
    assert!(!senders.fast_seen_up_to(2, 10));
    assert_eq!(senders.get(&2).unwrap().last_seen_generation, 0);

    // Sparse-to-dense migration preserves fast_seen mirror
    senders.get_or_insert_with(100, 2, || init(2, 42));
    assert!(!senders.fast_seen_up_to(100, 42)); // still sparse
    senders.get_or_insert_with(101, 100, || init(3, 55));
    assert!(senders.fast_seen_up_to(100, 42));
    assert!(!senders.fast_seen_up_to(100, 43));

    // Removal clears fast_seen mirror
    senders.remove(&100);
    assert!(!senders.fast_seen_up_to(100, 1));

    // Global reset clears all mirrors
    assert!(senders.fast_seen_up_to(101, 55));
    senders.reset_all_baselines();
    assert!(!senders.fast_seen_up_to(101, 1));

    // Shrink preserves remaining live entries
    senders
        .get_or_insert_with(2, 8, || unreachable!())
        .record_send(77, 1234, 2);
    assert_eq!(senders.get(&2).unwrap().last_seen_generation, 77);
    senders.shrink_to_fit();
    assert!(senders.fast_seen_up_to(2, 77));
}

#[test]
fn interval_byte_matches_csharp_formula() {
    let config = AvatarSyncConfig {
        default_interval_ms: 50,
        ..receiver_build_test_config()
    };
    let decision = reduction_policy(&config).decide(100.0);
    assert_eq!(decision.interval_byte, 25);
    assert_eq!(decision.interval_ms, 75);
}
