use super::*;
use crate::avatar_sync::{
    tests::{receiver_build_test_config, receiver_build_test_peers_from_ids, register_test_peers},
    AvatarBundleCache, ReceiverBuildCtx, ReceiverBuildScratch,
};
use basis_protocol::avatar::BitQuality;
use std::time::Duration;

fn generation_map(states: &[(PeerId, u64)]) -> PeerIdMap<(usize, u64)> {
    let mut map = PeerIdMap::with_capacity_and_hasher(states.len(), Default::default());
    for (index, (peer_id, incarnation)) in states.iter().enumerate() {
        map.insert(*peer_id, (index, *incarnation));
    }
    map
}

#[test]
fn paced_receiver_tracks_deadlines_across_full_and_split_cycles() {
    for (min, max) in [(1, 32), (2, 2)] {
        for input_ms in [20, 50, 90] {
            let mut config = receiver_build_test_config();
            config.default_interval_ms = 50;
            config.tick_budget_ms = 3.0;
            config.receiver_cycle_budget_ms = 35.0;
            config.min_receiver_slices = min;
            config.max_receiver_slices = max;
            config.enable_delta_compression = true;
            let system = AvatarSyncSystem::new(config.clone());
            system.register_player(1);
            system.register_player(2);
            system.slice_state.lock().smoothed_tick_micros = 5_000;
            system.slice_state.lock().tick_period_ms = 12;
            let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
            system
                .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
                .unwrap();
            let mut due = 0;
            let mut sent = Vec::new();
            let mut offset = 0;
            for t in (0..3600u64).step_by(12) {
                if t >= due {
                    payload[0] = payload[0].wrapping_add(1);
                    system
                        .upsert_from_channel_payload(2, channels::PLAYER_AVATAR_HIGH, &payload)
                        .unwrap();
                    due += input_ms;
                }
                system.process_pending_updates(&config);
                let peers =
                    [1, 2].map(|id| (id, Arc::clone(system.states.get(&id).unwrap().value())));
                let plan = system.advance_slice_state(&peers, &config);
                assert_eq!(plan.receiver_cycle, min);
                assert_eq!(plan.effective_tick_interval_ms, 12);
                if plan.receivers.iter().any(|(id, _)| *id == 1) {
                    let batch = ReceiverBuildCtx {
                        receiver_cycle: plan.receiver_cycle,
                        effective_tick_interval_ms: plan.effective_tick_interval_ms,
                        ..system.test_build_ctx(
                            &peers,
                            &config,
                            &AvatarBundleCache::default(),
                            t + 1000,
                        )
                    }
                    .test_build(
                        1,
                        [0.; 3],
                        None,
                        &mut ReceiverBuildScratch::default(),
                    );
                    if batch.is_some() {
                        sent.push(t);
                    }
                }
                let start = system.slice_state.lock().cycle.as_ref().unwrap().started_at;
                system.adapt_slice_count(5_000, &config, start + Duration::from_millis(offset + 5));
                offset = (offset + 12) % (min as u64 * 12);
            }
            assert_eq!(
                sent.len(),
                3600 / input_ms.max(50) as usize,
                "{min} slices at {input_ms} ms"
            );
            assert!(sent.windows(2).all(|pair| pair[1] - pair[0] >= 25));
            assert_eq!(system.stats().pending_replacements, 0);
        }
    }
}

#[test]
fn completed_cycle_stats_include_final_scheduled_wait() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 50;
    let system = AvatarSyncSystem::new(config.clone());
    let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
    register_test_peers(&system, &peers);
    system.advance_slice_state(&peers, &config);
    system.slice_state.lock().cycle.as_mut().unwrap().started_at =
        Instant::now() - Duration::from_millis(12);
    system.advance_slice_state(&peers, &config);
    assert!(system.stats().receiver_cycle_micros >= 12_000);
}

#[test]
fn avatar_tick_pacing_backs_off_under_load_and_recovers_with_headroom() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 50;
    config.tick_budget_ms = 3.0;
    config.receiver_cycle_budget_ms = 35.0;
    let mut period = AVATAR_TICK_INTERVAL_MS;
    for expected in [6, 8, 10, 12, 12] {
        period = next_tick_period_ms(period, 5_110, 1, true, &config);
        assert_eq!(period, expected);
    }
    for work in [3_000, 2_500, 2_250] {
        assert_eq!(next_tick_period_ms(period, work, 1, true, &config), period);
    }
    for expected in (4..12).rev() {
        period = next_tick_period_ms(period, 2_000, 1, true, &config);
        assert_eq!(period, expected);
    }
    assert_eq!(next_tick_period_ms(period, 0, 1, true, &config), 4);
}

#[test]
fn avatar_tick_pacing_obeys_live_send_and_cycle_limits() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 50;
    config.tick_budget_ms = 3.0;
    config.receiver_cycle_budget_ms = 35.0;
    assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 12);
    assert_eq!(next_tick_period_ms(12, 5_110, 3, true, &config), 8);
    assert_eq!(next_tick_period_ms(12, 5_110, 32, true, &config), 4);
    config.receiver_cycle_budget_ms = 15.0;
    assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 7);
    config.default_interval_ms = 20;
    assert_eq!(next_tick_period_ms(12, 5_110, 2, true, &config), 5);
    config.default_interval_ms = 1;
    assert_eq!(next_tick_period_ms(12, 5_110, 1, true, &config), 4);
}

#[test]
fn avatar_tick_pacing_resets_for_broadcast_and_idle_rosters() {
    let mut config = receiver_build_test_config();
    config.default_interval_ms = 50;
    config.tick_budget_ms = 3.0;
    let system = AvatarSyncSystem::new(config.clone());
    let peers = receiver_build_test_peers_from_ids([1, 2], &[]);
    register_test_peers(&system, &peers);
    system.slice_state.lock().smoothed_tick_micros = 5_110;
    for _ in 0..5 {
        system.advance_slice_state(&peers, &config);
    }
    assert_eq!(system.stats().tick_period_ms, 12);
    system.set_bypass_reduction(1, true);
    let plan = system.advance_slice_state(&peers, &config);
    assert!(!plan.bypass_empty);
    assert_eq!(system.stats().tick_period_ms, 4);
    assert_eq!(plan.effective_tick_interval_ms, 6);

    system.set_bypass_reduction(1, false);
    system.advance_slice_state(&peers, &config);
    assert_eq!(system.stats().tick_period_ms, 6);
    system.advance_slice_state(&peers[..1], &config);
    assert_eq!(system.stats().tick_period_ms, 4);
}

#[test]
fn slicing_adapts_from_cycle_wall_time_with_hysteresis() {
    let finished_at = Instant::now();
    let config = AvatarSyncConfig {
        default_interval_ms: 50,
        tick_budget_ms: 3.0,
        receiver_cycle_budget_ms: 180.0,
        ..receiver_build_test_config()
    };
    let system = AvatarSyncSystem::new(config.clone());

    system.slice_state.lock().slice_count = 8;
    system.slice_state.lock().cycle = Some(ReceiverCycle {
        roster: (0..4).map(|id| (id, id as u64)).collect(),
        cursor: 4,
        slice_count: 8,
        started_at: finished_at - Duration::from_millis(250),
    });
    system.adapt_slice_count(4_000, &config, finished_at);
    assert_eq!(system.slice_state.lock().slice_count, 6);

    system.slice_state.lock().cycle = Some(ReceiverCycle {
        roster: (0..4).map(|id| (id, id as u64)).collect(),
        cursor: 4,
        slice_count: 6,
        started_at: finished_at - Duration::from_millis(150),
    });
    system.adapt_slice_count(1_000, &config, finished_at);
    assert_eq!(system.slice_state.lock().slice_count, 6);
}

#[test]
fn platform_default_budget_preserves_headroom_and_adapts_to_load() {
    let finished_at = Instant::now();
    let mut config = receiver_build_test_config();
    config.receiver_cycle_budget_ms = 180.0;
    // Windows keeps a 4-6 ms tick unsliced; the unchanged non-Windows
    // default subdivides it. Both still adapt above budget and recover.
    let intermediate_target = if cfg!(windows) { 1 } else { 2 };
    for (initial_slices, elapsed_micros, cycle_elapsed_ms, expected_slices) in [
        (1, 4_000, 170, intermediate_target),
        (1, 7_000, 170, 2),
        (8, 7_000, 250, 6),
        (2, 1_000, 100, 1),
    ] {
        let system = AvatarSyncSystem::new(config.clone());
        {
            let mut state = system.slice_state.lock();
            state.slice_count = initial_slices;
            state.cycle = Some(ReceiverCycle {
                roster: (0..4).map(|id| (id, id as u64)).collect(),
                cursor: 4,
                slice_count: initial_slices,
                started_at: finished_at - Duration::from_millis(cycle_elapsed_ms),
            });
        }
        system.adapt_slice_count(elapsed_micros, &config, finished_at);
        assert_eq!(
            system.slice_state.lock().slice_count,
            expected_slices,
            "initial_slices={initial_slices}, elapsed_micros={elapsed_micros}"
        );
    }
}

#[test]
fn overloaded_cycle_reduces_slice_count_without_crossing_minimum() {
    let finished_at = Instant::now();
    let mut config = receiver_build_test_config();
    config.min_receiver_slices = 1;
    config.max_receiver_slices = 32;
    config.tick_budget_ms = 1.0;
    config.receiver_cycle_budget_ms = 1.0;
    let system = AvatarSyncSystem::new(config.clone());
    system.slice_state.lock().slice_count = 32;

    for expected in [4, 4, 4] {
        system.slice_state.lock().cycle = Some(ReceiverCycle {
            roster: (0..1_500).map(|id| (id, id as u64)).collect(),
            cursor: 1_500,
            slice_count: 32,
            started_at: finished_at - Duration::from_millis(10),
        });
        system.adapt_slice_count(10_000, &config, finished_at);
        assert_eq!(system.slice_state.lock().slice_count, expected);
    }
}

#[test]
fn over_budget_slice_target_uses_controlled_cycle_duration() {
    assert_eq!(
        next_slice_target(8, 8, 1, 32, 39_000, 35_000, 1_000, 3_000),
        7
    );
    assert_eq!(
        next_slice_target(32, 32, 1, 32, 10_000, 1_000, 10_000, 1_000),
        4
    );
}

#[test]
fn slice_target_changes_only_after_active_cycle_completes() {
    let finished_at = Instant::now();
    let mut config = receiver_build_test_config();
    config.min_receiver_slices = 1;
    config.max_receiver_slices = 32;
    config.tick_budget_ms = 3.0;
    config.receiver_cycle_budget_ms = 180.0;
    let system = AvatarSyncSystem::new(config.clone());
    system.slice_state.lock().cycle = Some(ReceiverCycle {
        roster: (0..17).map(|id| (id, id as u64 + 1)).collect(),
        cursor: 1,
        slice_count: 1,
        started_at: finished_at,
    });

    for _ in 0..10 {
        system.adapt_slice_count(1_000, &config, finished_at);
    }
    {
        let state = system.slice_state.lock();
        assert_eq!(state.slice_count, 1);
        assert_eq!(state.cycle.as_ref().unwrap().slice_count, 1);
    }

    system.slice_state.lock().cycle.as_mut().unwrap().cursor = 17;
    system.adapt_slice_count(4_000, &config, finished_at);
    let state = system.slice_state.lock();
    assert_eq!(state.slice_count, 2);
    assert_eq!(state.cycle.as_ref().unwrap().slice_count, 1);
}

#[test]
fn identity_cycle_visits_stable_roster_once_across_slice_changes() {
    for receiver_count in [2, 17, 100, 1_500] {
        let mut visits = vec![0_u8; receiver_count];
        for slices in [32, 31, 7, 1, 32, 2] {
            let roster = (0..receiver_count)
                .map(|id| (id as PeerId, id as u64 + 1))
                .collect::<Vec<_>>();
            let mut cycle = ReceiverCycle {
                roster,
                cursor: 0,
                slice_count: slices,
                started_at: Instant::now(),
            };
            let current = generation_map(
                &(0..receiver_count)
                    .map(|id| (id as PeerId, id as u64 + 1))
                    .collect::<Vec<_>>(),
            );
            while cycle.cursor < cycle.roster.len() {
                for index in select_receiver_cycle_indices(&mut cycle, &current) {
                    visits[index] += 1;
                }
            }
            assert!(visits.iter().all(|count| *count == 1));
            visits.fill(0);
        }
    }
}

#[test]
fn identity_cycle_skips_departures_and_reused_ids_then_admits_joins_next_cycle() {
    let mut cycle = ReceiverCycle {
        roster: vec![(10, 1), (20, 2), (30, 3), (40, 4)],
        cursor: 0,
        slice_count: 2,
        started_at: Instant::now(),
    };
    let first = generation_map(&[(30, 3), (10, 1), (20, 99), (50, 5)]);
    assert_eq!(select_receiver_cycle_indices(&mut cycle, &first), vec![1]);
    assert_eq!(cycle.cursor, 2);
    // The same ID with a new incarnation is a replacement; new ID 50 waits for
    // the next cycle, and remaining old-roster peers are still progressed.
    let reordered = generation_map(&[(40, 4), (20, 99), (30, 3), (50, 5)]);
    assert_eq!(
        select_receiver_cycle_indices(&mut cycle, &reordered),
        vec![2, 0]
    );
    assert_eq!(cycle.cursor, 4);
    assert_eq!(cycle.slice_count, 2);

    let next = ReceiverCycle {
        roster: vec![(40, 4), (20, 99), (30, 3), (50, 5)],
        cursor: 0,
        slice_count: 3,
        started_at: Instant::now(),
    };
    assert_eq!(
        receiver_cycle_length(next.roster.len(), next.slice_count),
        2
    );
    assert_eq!(receiver_cycle_bounds(0, 32, 0), (0, 0));
    assert_eq!(receiver_cycle_bounds(1, 32, 0), (0, 1));
}

#[test]
fn current_snapshot_order_resolves_latest_pose_for_same_incarnation() {
    let mut cycle = ReceiverCycle {
        roster: vec![(10, 1), (20, 2)],
        cursor: 0,
        slice_count: 1,
        started_at: Instant::now(),
    };
    // The map index addresses this tick's current snapshot, whose position data
    // changed since roster creation; cycle entries retain identity, never poses.
    let current_positions = [[20.0, 0.0, 0.0], [10.0, 0.0, 0.0]];
    let reordered = generation_map(&[(20, 2), (10, 1)]);
    let selected = select_receiver_cycle_indices(&mut cycle, &reordered);
    assert_eq!(selected, vec![1, 0]);
    assert_eq!(
        selected
            .iter()
            .map(|index| current_positions[*index])
            .collect::<Vec<_>>(),
        vec![[10.0, 0.0, 0.0], [20.0, 0.0, 0.0]]
    );
}

#[test]
fn sustained_churn_does_not_reset_a_surviving_tail_peer() {
    let tail = 1499;
    let mut cycle = ReceiverCycle {
        roster: (0..=tail).map(|id| (id as PeerId, id as u64 + 1)).collect(),
        cursor: 0,
        slice_count: 32,
        started_at: Instant::now(),
    };
    let mut selected_tail = false;
    let mut joins = 0_u16;
    while cycle.cursor < cycle.roster.len() {
        let tick = cycle.cursor;
        let mut current = vec![(tail as PeerId, (0, tail as u64 + 1))];
        // Vary the lookup order and add IDs every selection window while keeping
        // the old-roster tail continuously authenticated.
        for id in tick..tick + 8 {
            if id < tail {
                current.push((id as PeerId, (current.len(), id as u64 + 1)));
            }
        }
        joins = joins.wrapping_add(1);
        current.push((joins.wrapping_add(2_000), (current.len(), u64::from(joins))));
        let map = current.into_iter().collect::<PeerIdMap<_>>();
        let selected = select_receiver_cycle_indices(&mut cycle, &map);
        if selected.contains(&0) {
            selected_tail = true;
        }
    }
    assert!(
        selected_tail,
        "the roster tail must receive its turn within one cycle"
    );
}

#[test]
fn effective_receiver_cycle_length_uses_ceil_geometry() {
    assert_eq!(receiver_cycle_length(0, 32), 0);
    assert_eq!(receiver_cycle_length(1, 32), 1);
    assert_eq!(receiver_cycle_length(17, 32), 17);
    assert_eq!(receiver_cycle_length(100, 32), 25);
    assert_eq!(receiver_cycle_length(1_500, 31), 31);
    assert_eq!(receiver_cycle_length(1_500, 32), 32);
    assert_eq!(receiver_cycle_length(1_500, 33), 33);

    for (count, slices, cycle_ms) in [
        (17, 32, 68),
        (100, 32, 100),
        (1_500, 31, 124),
        (1_500, 32, 128),
    ] {
        let cycle = receiver_cycle_length(count, slices);
        let encoded = advertised_interval_byte(0, 0, cycle, 4, 50);
        assert_eq!(channels::decode_avatar_interval_ms(encoded, 50), cycle_ms);
    }
}

#[test]
fn advertised_interval_accounts_for_receiver_slicing() {
    let base_interval_ms = 50;
    let cached_interval_byte = channels::encode_avatar_interval_byte(50, base_interval_ms);
    let cached_interval_ms =
        channels::decode_avatar_interval_ms(cached_interval_byte, base_interval_ms) as u64;

    assert_eq!(
        advertised_interval_byte(
            cached_interval_byte,
            cached_interval_ms,
            1,
            AVATAR_TICK_INTERVAL_MS,
            base_interval_ms as u64,
        ),
        cached_interval_byte
    );

    let sliced = advertised_interval_byte(
        cached_interval_byte,
        cached_interval_ms,
        32,
        AVATAR_TICK_INTERVAL_MS,
        base_interval_ms as u64,
    );
    assert_eq!(
        channels::decode_avatar_interval_ms(sliced, base_interval_ms),
        (AVATAR_TICK_INTERVAL_MS * 32) as i32
    );

    let distant_byte = channels::encode_avatar_interval_byte(500, base_interval_ms);
    let distant_ms = channels::decode_avatar_interval_ms(distant_byte, base_interval_ms) as u64;
    assert_eq!(
        advertised_interval_byte(
            distant_byte,
            distant_ms,
            32,
            AVATAR_TICK_INTERVAL_MS,
            base_interval_ms as u64,
        ),
        distant_byte
    );

    let overloaded = advertised_interval_byte(
        cached_interval_byte,
        cached_interval_ms,
        32,
        10,
        base_interval_ms as u64,
    );
    assert!(channels::decode_avatar_interval_ms(overloaded, base_interval_ms) >= 320);
}
