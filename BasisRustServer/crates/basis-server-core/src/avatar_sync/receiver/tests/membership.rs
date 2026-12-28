use super::*;
use crate::avatar_sync::frames::LazyQualityFrame;
use std::time::Instant;

fn membership_test_batch(
    system: &AvatarSyncSystem,
    peers: &[PeerFrame],
    live_snapshot: Option<&LiveSenderSnapshot<'_>>,
) -> Option<AvatarBatchSnapshot> {
    let batch = ReceiverBuildCtx {
        live_snapshot,
        ..system.test_build_ctx(
            peers,
            &receiver_build_test_config(),
            &AvatarBundleCache::default(),
            1_000,
        )
    }
    .test_build(1, [0.0; 3], None, &mut ReceiverBuildScratch::default());
    snapshot_avatar_batch(batch.as_ref())
}

#[test]
fn cohort_commit_revalidates_sent_incarnations_and_retries_cancelled_batches() {
    for departing in [1, 2, 4] {
        let config = receiver_build_test_config();
        let system = AvatarSyncSystem::new(config.clone());
        let peers = receiver_build_test_peers_from_ids([1, 2, 3, 4], &[]);
        register_test_peers(&system, &peers);
        let templates = SenderTemplates::for_peers(&peers);
        let cache = AvatarBundleCache::for_tick(Default::default(), true);
        let pairs = DashMap::new();
        pairs.insert(pack_pair(1, 4), ());
        let ctx = ReceiverBuildCtx {
            templates: Some(&templates),
            offloaded_pairs: Some(&pairs),
            ..system.test_build_ctx(&peers, &config, &cache, 1000)
        };
        let mut scratch = ReceiverBuildScratch::default();
        scratch.begin_cohort(peers.len());
        let mut row = ctx.test_build(1, [0.0; 3], None, &mut scratch).unwrap();
        assert_eq!(scratch.cohort_active_indices, [1, 2]);
        packetize_cohort(
            std::slice::from_mut(&mut row),
            &scratch.cohort_active_indices,
            &system.profiler,
            &config,
            &cache,
            &templates,
            &mut scratch.cohort_common,
            &mut scratch.cohort_packets,
        );
        assert_eq!(row.sends.len(), 2);
        let plan = row.plan.take().unwrap();
        system.remove_player(departing);
        system.register_player(departing);
        // A changed membership generation alone must not discard a batch:
        // sender 4 is offloaded, hence absent from the encoded packets.
        let committed = system.commit_or_rollback_receiver_batch(
            1,
            &plan.commit,
            Some(plan.ratio),
            plan.senders(&peers),
        );
        assert_eq!(committed, departing == 4);
        assert_eq!(system.bundle_ratios.contains_key(&1), committed);
        if departing == 1 {
            assert!(!system.tracking.contains_key(&1));
        } else {
            scratch.begin_cohort(peers.len());
            let retry = ctx.test_build(1, [0.0; 3], None, &mut scratch);
            if committed {
                assert!(retry.is_none());
            } else {
                // Sender 3 has not changed since the failed batch.
                assert_eq!(retry.unwrap().logical_sends, 1);
                assert_eq!(scratch.cohort_active_indices, [2]);
            }
        }
    }
}

#[test]
fn bundle_ratio_is_seeded_once_and_only_significant_drift_is_written() {
    let system = AvatarSyncSystem::new(receiver_build_test_config());
    let peers = receiver_build_test_peers_from_ids([1], &[]);
    register_test_peers(&system, &peers);
    let mut commit = ReceiverCommit {
        membership_generation: system.membership_generation.load(Ordering::Relaxed),
        incarnation: 1,
        row: TrackingRow::default(),
        previous_ratio: None,
    };
    let update = |commit: &ReceiverCommit, ratio| {
        assert!(system.commit_or_rollback_receiver_batch(1, commit, ratio, std::iter::empty()));
    };
    update(&commit, None);
    assert!(!system.bundle_ratios.contains_key(&1));
    update(&commit, Some(0.60));
    assert_eq!(*system.bundle_ratios.get(&1).unwrap(), 0.60);
    commit.previous_ratio = Some(0.60);
    update(&commit, Some(0.604));
    assert_eq!(*system.bundle_ratios.get(&1).unwrap(), 0.60);
    update(&commit, Some(0.594));
    assert_eq!(*system.bundle_ratios.get(&1).unwrap(), 0.594);
}

#[test]
fn shared_membership_snapshot_refreshes_after_departure_and_id_reuse() {
    for reuse in [false, true] {
        let config = receiver_build_test_config();
        let checked = AvatarSyncSystem::new(config.clone());
        let shared = AvatarSyncSystem::new(config);
        let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
        register_test_peers(&checked, &peers);
        register_test_peers(&shared, &peers);
        let snapshot = shared.live_sender_snapshot(&peers);
        for system in [&checked, &shared] {
            system.remove_player(2);
            if reuse {
                system.register_player(2);
            }
        }
        let actual = membership_test_batch(&shared, &peers, Some(&snapshot));
        assert_eq!(actual, membership_test_batch(&checked, &peers, None));
        let batch = actual.unwrap();
        assert_eq!(batch.1.len(), 1);
        assert_eq!(batch.1[0].1[0], 3); // No frame from departed incarnation 2.

        shared.remove_player(1);
        shared.register_player(1);
        assert!(membership_test_batch(&shared, &peers, Some(&snapshot)).is_none());
        assert!(!shared.tracking.contains_key(&1));
    }
}

#[test]
fn shared_membership_snapshot_cannot_apply_to_a_different_roster_order() {
    let config = receiver_build_test_config();
    let checked = AvatarSyncSystem::new(config.clone());
    let shared = AvatarSyncSystem::new(config);
    let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
    let live_peers = vec![peers[0].clone(), peers[2].clone()];
    register_test_peers(&checked, &live_peers);
    register_test_peers(&shared, &live_peers);
    let snapshot = shared.live_sender_snapshot(&peers);
    let reordered = vec![peers[2].clone(), peers[0].clone(), peers[1].clone()];
    let actual = membership_test_batch(&shared, &reordered, Some(&snapshot));
    assert_eq!(actual, membership_test_batch(&checked, &reordered, None));
    let batch = actual.unwrap();
    assert_eq!(batch.1.len(), 1);
    assert_eq!(batch.1[0].1[0], 3); // The old mask's true bit must not admit peer 2.
}

#[test]
fn stale_receiver_and_sender_snapshots_cannot_recreate_tracking() {
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    let peers = receiver_build_test_peers_from_ids([1, 2, 3], &[]);
    register_test_peers(&system, &peers);
    let build = |receiver| {
        let mut scratch = ReceiverBuildScratch::default();
        let cache = AvatarBundleCache::default();
        system
            .test_build_ctx(&peers, &config, &cache, 1000)
            .test_build(receiver, [0.0; 3], None, &mut scratch)
            .is_some()
    };
    assert!(build(1));
    system.remove_player(2);
    system.register_player(2);
    assert!(!build(2));
    let _ = build(1);
    assert!(!system.tracking.contains_key(&2));
    assert!(system
        .tracking
        .get(&1)
        .unwrap()
        .lock()
        .senders
        .get(&2)
        .is_none());
    assert!(system
        .tracking
        .get(&1)
        .unwrap()
        .lock()
        .senders
        .get(&3)
        .is_some());
}

#[test]
fn reused_sender_without_requested_quality_clears_dense_generation() {
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    let mut peers = receiver_build_test_peers_from_ids([1, 2], &[(2, 41)]);
    register_test_peers(&system, &peers);
    assert!(membership_test_batch(&system, &peers, None).is_some());
    let row = Arc::clone(system.tracking.get(&1).unwrap().value());
    assert!(row.lock().senders.fast_seen_up_to(2, 41));

    // A replacement can be admitted while old teardown waits for this row.
    // It only has a low-quality pose, so no send will repair the mirror.
    let replacement = Arc::make_mut(&mut peers[1].1);
    let low = LazyQualityFrame::new(
        &system.profiler,
        2,
        0,
        BitQuality::Low,
        &vec![0; BitQuality::Low.payload_len()],
        &[],
        true,
    )
    .unwrap();
    *replacement = PlayerAvatarState::new(
        replacement.incarnation + 1,
        replacement.position,
        replacement.generation + 1,
        0,
        low,
        Instant::now(),
    );
    register_test_peers(&system, &peers);
    assert!(membership_test_batch(&system, &peers, None).is_none());
    let row = row.lock();
    let sender = row.senders.get(&2).unwrap();
    assert_eq!(sender.incarnation, peers[1].1.incarnation);
    assert_eq!(sender.last_seen_generation, 0);
    assert!(!row.senders.fast_seen_up_to(2, 41));
}
