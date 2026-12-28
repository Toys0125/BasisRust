use super::*;
use crate::avatar_sync::tracking::DISTANCE_UPDATE_INTERVAL_MS;

#[test]
fn distance_cache_refresh_is_due_per_receiver() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 20;
    config.high_distance_sq = 100.0;
    config.medium_distance_sq = 400.0;
    config.low_distance_sq = 1600.0;
    config.enable_bundle_compression = false;
    let system = AvatarSyncSystem::new(config.clone());
    let mut peers = receiver_build_test_peers(&[]);
    register_test_peers(&system, &peers);
    peers.retain(|(id, _)| *id <= 3);
    for (_, state) in &mut peers {
        Arc::make_mut(state).position = [0.0; 3];
    }
    Arc::make_mut(&mut peers[2].1).position[0] = 5.0;
    let build = |receiver, peers: &[PeerFrame], now_ms| {
        let mut scratch = ReceiverBuildScratch::default();
        let cache = AvatarBundleCache::default();
        system
            .test_build_ctx(peers, &config, &cache, now_ms)
            .test_build(receiver, [0.0; 3], None, &mut scratch);
    };
    let assert_cached = |receiver, distance: f32, quality| {
        let row = Arc::clone(system.tracking.get(&receiver).unwrap().value());
        let tracking = row.lock();
        let pair = tracking.senders.get(&3).unwrap();
        assert_eq!(pair.cached_quality_index, quality as u8);
        let decision = reduction_policy(&config).decide(distance * distance);
        assert_eq!(pair.cached_interval_byte, decision.interval_byte);
        assert_eq!(pair.cached_interval_ms, decision.interval_ms);
    };
    build(1, &peers, 0);
    build(2, &peers, 0);
    for (step, distance, previous_distance, previous, expected) in [
        (1, 15.0, 5.0, BitQuality::High, BitQuality::Medium),
        (2, 30.0, 15.0, BitQuality::Medium, BitQuality::Low),
        (3, 45.0, 30.0, BitQuality::Low, BitQuality::VeryLow),
        (4, 5.0, 45.0, BitQuality::VeryLow, BitQuality::High),
    ] {
        let sender = Arc::make_mut(&mut peers[2].1);
        sender.position[0] = distance;
        sender.generation += 1;
        let due_ms = step * DISTANCE_UPDATE_INTERVAL_MS;
        build(1, &peers, due_ms - 1);
        assert_cached(1, previous_distance, previous);
        build(1, &peers, due_ms);
        assert_cached(1, distance, expected);
    }
    // Another receiver's refreshes must not consume this receiver's due time.
    assert_cached(2, 5.0, BitQuality::High);
    Arc::make_mut(&mut peers[2].1).position[0] = 15.0;
    build(2, &peers, 2_001);
    assert_cached(2, 15.0, BitQuality::Medium);
    system.remove_player(2);
    assert!(!system.tracking.contains_key(&2));
    Arc::make_mut(&mut peers[2].1).position[0] = 45.0;
    register_test_peers(&system, &peers);
    build(2, &peers, 2_002);
    assert_cached(2, 45.0, BitQuality::VeryLow);
}

#[test]
fn moving_quality_tiers_refresh_for_every_receiver_in_32_slices() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 20;
    config.high_distance_sq = 100.0;
    config.medium_distance_sq = 400.0;
    config.low_distance_sq = 1600.0;
    config.min_receiver_slices = 32;
    config.max_receiver_slices = 32;
    config.enable_bundle_compression = false;
    let system = AvatarSyncSystem::new(config.clone());
    let sender_id = 63;
    let mut peers = receiver_build_test_peers_from_ids(0..=sender_id, &[]);
    register_test_peers(&system, &peers);
    for (_, state) in &mut peers {
        Arc::make_mut(state).position = [0.0; 3];
    }
    let mut now_ms = 0;
    for (distance, quality) in [
        (5.0, BitQuality::High),
        (15.0, BitQuality::Medium),
        (30.0, BitQuality::Low),
        (45.0, BitQuality::VeryLow),
        (5.0, BitQuality::High),
    ] {
        for (id, state) in &mut peers {
            let state = Arc::make_mut(state);
            state.generation += 1;
            if *id == sender_id {
                state.position[0] = distance;
            }
        }
        let mut visited = vec![false; peers.len()];
        for _ in 0..32 {
            let plan = system.advance_slice_state(&peers, &config);
            assert_eq!(plan.receiver_cycle, 32);
            assert_eq!(plan.receivers.len(), 2);
            let cache = AvatarBundleCache::default();
            let mut scratch = ReceiverBuildScratch::default();
            for (receiver_id, receiver) in &plan.receivers {
                assert!(!visited[*receiver_id as usize]);
                visited[*receiver_id as usize] = true;
                let batch = ReceiverBuildCtx {
                    receiver_cycle: plan.receiver_cycle,
                    effective_tick_interval_ms: plan.effective_tick_interval_ms,
                    ..system.test_build_ctx(&peers, &config, &cache, now_ms)
                }
                .test_build(*receiver_id, receiver.position, None, &mut scratch)
                .unwrap();
                assert_eq!(batch.sends.len(), peers.len() - 1);
                if *receiver_id != sender_id {
                    // Direct sends preserve the peer snapshot's order. The moving
                    // sender is last, so verify the transmitted quality and interval.
                    let send = batch.sends.last().unwrap();
                    assert_eq!(
                        channels::quality_from_channel(send.channel()),
                        quality as u8
                    );
                    let row = Arc::clone(system.tracking.get(receiver_id).unwrap().value());
                    let tracking = row.lock();
                    let pair = tracking.senders.get(&sender_id).unwrap();
                    assert_eq!(pair.cached_quality_index, quality as u8);
                    let decision = reduction_policy(&config).decide(distance * distance);
                    assert_eq!(pair.cached_interval_byte, decision.interval_byte);
                    assert_eq!(pair.cached_interval_ms, decision.interval_ms);
                    let advertised = advertised_interval_byte(
                        decision.interval_byte,
                        decision.interval_ms,
                        plan.receiver_cycle,
                        plan.effective_tick_interval_ms,
                        config.default_interval_ms,
                    );
                    assert_eq!(send.interval_patch().unwrap().1, advertised);
                }
            }
            now_ms += 31;
        }
        assert!(visited.into_iter().all(|seen| seen));
    }
}

#[cfg(feature = "gpu")]
#[test]
fn gpu_bucket_epoch_refreshes_tiers_and_cpu_fallback_immediately() {
    use crate::gpu_distance::{DistanceBucket, DistancePeer};
    let mut config = receiver_build_test_config();
    config.high_distance_sq = 100.0;
    config.medium_distance_sq = 400.0;
    config.low_distance_sq = 1600.0;
    config.enable_bundle_compression = false;
    let system = AvatarSyncSystem::new(config.clone());
    let mut peers = receiver_build_test_peers_from_ids([1, 2], &[]);
    register_test_peers(&system, &peers);
    Arc::make_mut(&mut peers[0].1).position = [0.0; 3];
    Arc::make_mut(&mut peers[1].1).position = [15.0, 0.0, 0.0];
    let roster = peers
        .iter()
        .map(|(id, state)| DistancePeer {
            id: *id,
            incarnation: state.incarnation,
            position: [state.position[0], state.position[1], state.position[2], 0.0],
        })
        .collect::<Vec<_>>();
    let mut first_roster = roster.clone();
    first_roster[1].position[0] = 5.0;
    let first = DistanceBucket::for_test(
        1,
        first_roster,
        vec![0.0, 25.0, 25.0, 0.0],
        reduction_policy(&config),
    );
    let second = DistanceBucket::for_test(
        2,
        roster.clone(),
        vec![0.0, 225.0, 225.0, 0.0],
        reduction_policy(&config),
    );
    let build =
        |bucket: Option<&DistanceBucket>, peers: &[PeerFrame], roster: &[DistancePeer], now_ms| {
            let indices = bucket
                .map(|bucket| bucket.sender_indices(roster))
                .unwrap_or_default();
            let row = bucket.and_then(|bucket| bucket.row(&roster[0], &indices));
            let mut scratch = ReceiverBuildScratch::default();
            system
                .test_build_ctx(peers, &config, &AvatarBundleCache::default(), now_ms)
                .test_build(1, [0.0; 3], row, &mut scratch);
        };
    build(Some(&first), &peers, &roster, 0);
    assert_eq!(
        system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&2)
            .unwrap()
            .cached_quality_index,
        BitQuality::High as u8
    );
    build(Some(&second), &peers, &roster, 1);
    assert_eq!(
        system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&2)
            .unwrap()
            .cached_quality_index,
        BitQuality::Medium as u8
    );
    Arc::make_mut(&mut peers[1].1).position[0] = 30.0;
    build(None, &peers, &roster, 2);
    assert_eq!(
        system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&2)
            .unwrap()
            .cached_quality_index,
        BitQuality::Low as u8
    );
    system.remove_player(2);
    Arc::make_mut(&mut peers[1].1).position[0] = 45.0;
    Arc::make_mut(&mut peers[1].1).incarnation += 1;
    let mut reused = roster.clone();
    reused[1].incarnation += 1;
    register_test_peers(&system, &peers);
    build(Some(&second), &peers, &reused, 3);
    assert_eq!(
        system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&2)
            .unwrap()
            .cached_quality_index,
        BitQuality::VeryLow as u8
    );
}

#[test]
fn cpu_policy_changes_refresh_cached_decisions_immediately() {
    let mut config = receiver_build_test_config();
    config.enable_bundle_compression = false;
    config.high_distance_sq = 100.0;
    config.medium_distance_sq = 400.0;
    config.low_distance_sq = 1600.0;
    let system = AvatarSyncSystem::new(config.clone());
    let mut peers = receiver_build_test_peers_from_ids([1, 2], &[]);
    register_test_peers(&system, &peers);
    Arc::make_mut(&mut peers[0].1).position = [0.0; 3];
    Arc::make_mut(&mut peers[1].1).position = [15.0, 0.0, 0.0];
    for (now_ms, high, quality) in [(0, 100.0, BitQuality::Medium), (1, 900.0, BitQuality::High)] {
        config.high_distance_sq = high;
        system.update_config(config.clone());
        system
            .test_build_ctx(&peers, &config, &AvatarBundleCache::default(), now_ms)
            .test_build(1, [0.0; 3], None, &mut ReceiverBuildScratch::default());
        assert_eq!(
            system
                .tracking
                .get(&1)
                .unwrap()
                .lock()
                .senders
                .get(&2)
                .unwrap()
                .cached_quality_index,
            quality as u8
        );
    }
}
