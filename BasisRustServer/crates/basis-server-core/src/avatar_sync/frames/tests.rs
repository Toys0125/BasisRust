use super::*;
use crate::avatar_sync::{
    tests::{receiver_build_test_config, test_frame},
    AvatarBundleCache, ReceiverBuildCtx, ReceiverBuildScratch,
};
use basis_protocol::avatar_delta::build_delta;

#[test]
fn stale_first_pose_cannot_block_a_valid_sequence_after_wrap() {
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    system.register_player(1);
    let send = |sequence| {
        let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
        payload[0] = sequence;
        system
            .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
    };
    send(0);
    system.process_pending_updates(&config);
    send(240);
    send(120);
    assert_eq!(system.process_pending_updates(&config), 1);
    assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 120);
    send(240);
    send(0);
    assert_eq!(system.process_pending_updates(&config), 2);
    assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 0);
}

#[test]
fn pending_pose_keeps_newest_sequence_across_reordering_duplicates_and_wrap() {
    let mut config = receiver_build_test_config();
    config.collect_extended_metrics = false;
    let system = AvatarSyncSystem::new(config.clone());
    system.register_player(1);
    let queue = |seq| {
        let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
        payload[0] = seq;
        system
            .upsert_from_channel_payload(1, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
    };
    queue(254);
    system.process_pending_updates(&config);
    for seq in [255, 0, 0, 255, 128] {
        queue(seq);
    }
    system.process_pending_updates(&config);
    assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 0);
    for seq in 1..=MAX_PENDING_POSES as u8 + 1 {
        queue(seq);
    }
    assert_eq!(system.process_pending_updates(&config), MAX_PENDING_POSES);
    assert_eq!(system.stats().pending_buffered, 0);
    assert_eq!(system.stats().pending_replacements, 0);
    config.collect_extended_metrics = true;
    system.update_config(config.clone());
    for seq in [12, 11, 12] {
        queue(seq);
    }
    system.process_pending_updates(&config);
    assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 12);
    assert_eq!(system.stats().pending_replacements, 0);
}

#[test]
fn pending_bursts_are_processed_in_order_and_bounded_per_sender() {
    let mut config = receiver_build_test_config();
    config.collect_extended_metrics = true;
    let system = AvatarSyncSystem::new(config.clone());
    let send = |id, sequence| {
        let mut payload = vec![0; 1 + BitQuality::High.payload_len()];
        payload[0] = sequence;
        system
            .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
    };
    system.register_player(1);
    system.register_player(2);
    send(1, 1);
    send(2, 1);
    assert_eq!(system.stats().pending_replacements, 0);
    send(1, 2);
    assert_eq!(system.stats().pending_updates, 3);
    assert_eq!(system.process_pending_updates(&config), 3);
    assert_eq!(system.states.get(&1).unwrap().last_inbound_sequence, 2);
    assert_eq!(system.states.get(&1).unwrap().current.outbound_sequence, 1);
    assert_eq!(system.stats().pending_buffered, 1);
    assert_eq!(system.stats().pending_replacements, 0);
    for seq in 3..=3 + MAX_PENDING_POSES as u8 {
        send(1, seq);
    }
    assert_eq!(system.stats().pending_updates, MAX_PENDING_POSES);
    assert_eq!(system.stats().pending_replacements, 1);
    assert_eq!(system.process_pending_updates(&config), MAX_PENDING_POSES);
    assert_eq!(
        system.states.get(&1).unwrap().last_inbound_sequence,
        3 + MAX_PENDING_POSES as u8
    );
}

#[test]
fn inline_and_parallel_drains_preserve_each_senders_wrapping_burst() {
    let config = receiver_build_test_config();
    let mut pose = vec![0; 1 + BitQuality::High.payload_len()];
    for count in [255, 256] {
        let system = AvatarSyncSystem::new(config.clone());
        for id in 0..count {
            system.register_player(id);
            for sequence in [254, 255, 0, 1] {
                pose[0] = sequence;
                system
                    .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &pose)
                    .unwrap();
            }
        }
        assert_eq!(
            system.process_pending_updates(&config),
            usize::from(count) * 4
        );
        assert!(system.pending.is_empty());
        for id in 0..count {
            let state = system.states.get(&id).unwrap();
            assert_eq!(state.last_inbound_sequence, 1);
            assert_eq!(state.current.outbound_sequence, 3);
        }
    }
}

#[test]
fn drained_update_cannot_recreate_disconnected_or_reused_peer() {
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    let peer = 7;
    system.register_player(peer);
    let payload = vec![0; 1 + BitQuality::High.payload_len()];
    system
        .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
        .unwrap();
    let (_, pending) = system.pending.remove(&peer).unwrap();
    let old_incarnation = pending.latest.incarnation;
    let update = process_pending_update(peer, pending.latest);
    system.remove_player(peer);
    system.register_player(peer);
    assert_ne!(system.live_players.read()[&peer], old_incarnation);
    system.commit_processed_update(update, &config);
    assert!(!system.states.contains_key(&peer));
    system
        .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
        .unwrap();
    system.process_pending_updates(&config);
    assert_eq!(
        system.states.get(&peer).unwrap().incarnation,
        system.live_players.read()[&peer]
    );
    system.remove_player(peer);
    system
        .upsert_from_channel_payload(peer, channels::PLAYER_AVATAR_HIGH, &payload)
        .unwrap();
    assert!(system.pending.is_empty());
}

fn assert_disconnect_during_blocked_encoding(departing_id: PeerId) {
    use std::sync::mpsc;
    use std::time::Duration;

    let mut config = receiver_build_test_config();
    config.high_distance_sq = 1.0;
    let system = AvatarSyncSystem::new(config.clone());
    let payload = vec![0; 1 + BitQuality::High.payload_len()];
    for id in [1, 2, 3] {
        system.register_player(id);
        system
            .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
    }
    system.process_pending_updates(&config);
    let mut peers = system
        .states
        .iter()
        .map(|entry| (*entry.key(), Arc::clone(entry.value())))
        .collect::<Vec<_>>();
    Arc::make_mut(&mut peers.iter_mut().find(|(id, _)| *id == 2).unwrap().1).position =
        [100.0, 0.0, 0.0];
    let frame = Arc::clone(&peers.iter().find(|(id, _)| *id == 2).unwrap().1.current);
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    // Hold an actual lazy quality initialization while the receiver waits on it.
    let encoding_frame = Arc::clone(&frame);
    let encoder_frame = Arc::clone(&frame);
    let encoder = std::thread::spawn(move || {
        encoding_frame.qualities[BitQuality::Medium as usize].get_or_init(|| {
            ready_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(Some(pre_serialize(
                encoder_frame.peer_id,
                encoder_frame.outbound_sequence,
                BitQuality::Medium,
                &vec![0; BitQuality::Medium.payload_len()],
                &[],
            )))
        });
    });
    ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let builder_system = system.clone();
    let builder = std::thread::spawn(move || {
        let live_sender_snapshot = builder_system.live_sender_snapshot(&peers);
        let sent = ReceiverBuildCtx {
            live_snapshot: Some(&live_sender_snapshot),
            ..builder_system.test_build_ctx(&peers, &config, &AvatarBundleCache::default(), 1000)
        }
        .test_build(1, [0.0; 3], None, &mut ReceiverBuildScratch::default())
        .is_some();
        (sent, peers, config)
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while frame.request_counts[BitQuality::Medium as usize].load(Ordering::Relaxed) == 0
        && Instant::now() < deadline
    {
        std::thread::yield_now();
    }
    let building = frame.request_counts[BitQuality::Medium as usize].load(Ordering::Relaxed) > 0;
    let disconnect_system = system.clone();
    let disconnect = std::thread::spawn(move || disconnect_system.remove_player(departing_id));
    let deadline = Instant::now() + Duration::from_secs(2);
    let admission_closed = loop {
        if system
            .live_players
            .try_read()
            .is_some_and(|live| !live.contains_key(&departing_id))
        {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        std::thread::yield_now();
    };
    let (done_tx, done_rx) = mpsc::channel();
    let registration_system = system.clone();
    let registration = std::thread::spawn(move || {
        registration_system.register_player(departing_id);
        done_tx.send(()).unwrap();
    });
    let progressed_while_encoding = done_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    // Always unblock the encoder before asserting, including on regression.
    release_tx.send(()).unwrap();
    encoder.join().unwrap();
    let (sent, peers, config) = builder.join().unwrap();
    disconnect.join().unwrap();
    registration.join().unwrap();
    assert!(building, "receiver did not reach lazy encoding");
    assert!(admission_closed, "encoding blocked closure of admission");
    assert!(
        progressed_while_encoding,
        "encoding blocked disconnect/new admission"
    );
    assert!(!sent, "departed/reused snapshot escaped after encoding");
    assert!(system.is_player_registered(departing_id));
    if departing_id == 1 {
        assert!(!system.tracking.contains_key(&1));
        assert!(!system.bundle_ratios.contains_key(&1));
    } else {
        assert!(system
            .tracking
            .get(&1)
            .unwrap()
            .lock()
            .senders
            .get(&departing_id)
            .is_none());
        // Sender 3 has not changed. It must be retried after cancelling the
        // raced batch instead of being suppressed by an unsent baseline.
        assert!(system
            .test_build_ctx(&peers, &config, &AvatarBundleCache::default(), 1001)
            .test_build(1, [0.0; 3], None, &mut ReceiverBuildScratch::default())
            .is_some());
    }
}

#[test]
fn blocked_avatar_encoding_does_not_block_disconnect_or_registration() {
    assert_disconnect_during_blocked_encoding(1);
}

#[test]
fn sender_reuse_during_encoding_cancels_and_retries_live_frames() {
    assert_disconnect_during_blocked_encoding(2);
}

#[test]
fn idle_reclaim_preserves_live_frames_pending_updates_and_receiver_baselines() {
    let config = receiver_build_test_config();
    let system = AvatarSyncSystem::new(config.clone());
    let payload = vec![0; 1 + BitQuality::High.payload_len()];
    for id in [1, 2, 3] {
        system.register_player(id);
        system
            .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
    }
    system.process_pending_updates(&config);
    let peers = system
        .states
        .iter()
        .map(|entry| (*entry.key(), Arc::clone(entry.value())))
        .collect::<Vec<_>>();
    let cache = AvatarBundleCache::default();
    let mut scratch = ReceiverBuildScratch::default();
    let _ = system
        .test_build_ctx(&peers, &config, &cache, 1000)
        .test_build(1, [0.0; 3], None, &mut scratch);
    system.remove_player(2);
    let frame = Arc::clone(system.states.get(&3).unwrap().value());
    let baseline = system
        .tracking
        .get(&1)
        .unwrap()
        .lock()
        .senders
        .get(&3)
        .unwrap()
        .clone();
    let mut newer = payload.clone();
    newer[0] = 1;
    system
        .upsert_from_channel_payload(3, channels::PLAYER_AVATAR_HIGH, &newer)
        .unwrap();
    system.reclaim_idle_capacity();
    assert_eq!(system.states.len(), 2);
    assert!(Arc::ptr_eq(&frame, system.states.get(&3).unwrap().value()));
    let row_handle = Arc::clone(system.tracking.get(&1).unwrap().value());
    let row = row_handle.lock();
    assert_eq!(
        row.senders.get(&3).unwrap().last_seen_generation,
        baseline.last_seen_generation
    );
    assert_eq!(
        row.senders.get(&3).unwrap().baseline_keyframe_generation,
        baseline.baseline_keyframe_generation
    );
    drop(row);
    assert!(system
        .payload_pool
        .shards
        .iter()
        .all(|shard| shard.lock().is_empty()));
    assert!(system.pending.contains_key(&3));
    system.process_pending_updates(&config);
    assert_eq!(system.states.get(&3).unwrap().last_inbound_sequence, 1);
}

// Independent unpooled reference for wire comparisons. No alternate state
// machine or packet storage is needed on the production type.
fn reference_qualities(
    peer_id: PeerId,
    sequence: u8,
    source: BitQuality,
    payload: &[u8],
    additional: &[u8],
    strip: bool,
) -> [Option<PreSerializedQuality>; 4] {
    std::array::from_fn(|index| {
        let quality = bit_quality_from_index(index as u8);
        let mut repacked;
        let payload = if quality == source {
            payload
        } else if source == BitQuality::High {
            repacked = vec![0; quality.payload_len()];
            repack_high_to_lower_into(payload, quality, &mut repacked).unwrap();
            &repacked
        } else {
            return None;
        };
        let extra = if strip && matches!(quality, BitQuality::VeryLow | BitQuality::Low) {
            &[][..]
        } else {
            additional
        };
        Some(pre_serialize(peer_id, sequence, quality, payload, extra))
    })
}

fn reference_deltas(
    peer_id: PeerId,
    sequence: u8,
    base_sequence: u8,
    baseline: &[Option<PreSerializedQuality>; 4],
    current: &[Option<PreSerializedQuality>; 4],
) -> [Option<PreSerializedDelta>; 4] {
    std::array::from_fn(|index| {
        let quality = bit_quality_from_index(index as u8);
        let range = 3..3 + quality.payload_len();
        let before = &baseline[index].as_ref()?.bytes_small[range.clone()];
        let packet = current[index].as_ref()?;
        let delta = build_delta(before, &packet.bytes_small[range], quality).unwrap();
        Some(pre_serialize_delta(
            peer_id,
            sequence,
            base_sequence,
            quality,
            &delta,
            &packet.additional_data,
        ))
    })
}

#[test]
fn packet_preserialization_uses_small_and_large_ids() {
    let payload = vec![0u8; BitQuality::High.payload_len()];
    let packet = pre_serialize(300, 7, BitQuality::High, &payload, &[]);
    assert_eq!(packet.channel_small, channels::PLAYER_AVATAR_HIGH);
    assert_eq!(packet.channel_large, channels::PLAYER_AVATAR_HIGH_LARGE);
    assert_eq!(&packet.bytes_large[0..2], &300u16.to_le_bytes());
    assert_eq!(packet.bytes_large[3], 7);
}

#[test]
fn additional_avatar_data_selects_odd_channels_and_is_preserved() {
    let payload = vec![0u8; BitQuality::High.payload_len()];
    let additional = [1, 0, 3, 9, 1, 2, 3];
    validate_additional_avatar_data(&additional).unwrap();
    let packet = pre_serialize(12, 7, BitQuality::High, &payload, &additional);
    assert_eq!(
        packet.channel_small,
        channels::PLAYER_AVATAR_HIGH_ADDITIONAL
    );
    assert_eq!(
        packet.channel_large,
        channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE
    );
    assert_eq!(&packet.bytes_small[3 + payload.len()..], &additional);
    assert_eq!(packet.additional_data.as_ref(), &additional);

    let delta = pre_serialize_delta(12, 8, 7, BitQuality::High, &[0, 0, 0, 0, 0], &additional);
    assert_ne!(
        delta.bytes_small[0] & channels::DELTA_HEADER_ADDITIONAL_DATA,
        0
    );
    assert_eq!(&delta.bytes_small[5 + 5..], &additional);
}

#[test]
fn additional_avatar_data_is_stripped_from_low_tiers_by_default_policy() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let payload = vec![0u8; BitQuality::High.payload_len()];
    let additional = [1, 0, 3, 9, 1, 2, 3];
    let frame = LazyQualityFrame::new(
        &profiler,
        12,
        7,
        BitQuality::High,
        &payload,
        &additional,
        true,
    )
    .unwrap();
    for (quality, channel) in [
        (BitQuality::High, channels::PLAYER_AVATAR_HIGH_ADDITIONAL),
        (
            BitQuality::Medium,
            channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL,
        ),
        (BitQuality::Low, channels::PLAYER_AVATAR_LOW),
        (BitQuality::VeryLow, channels::PLAYER_AVATAR_VERY_LOW),
    ] {
        let packet = frame.quality(&pool, &profiler, quality).unwrap().unwrap();
        assert_eq!(packet.channel_small, channel);
    }
}

#[test]
fn malformed_additional_avatar_data_is_rejected() {
    assert!(validate_additional_avatar_data(&[]).is_err());
    assert!(validate_additional_avatar_data(&[1]).is_err());
    assert!(validate_additional_avatar_data(&[1, 0, 3, 9, 1]).is_err());
    assert!(validate_additional_avatar_data(&[0, 1]).is_err());
}

#[test]
fn lazy_quality_packets_match_eager_packets_for_all_inputs_and_policies() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let additional = [1, 0, 1, 7, 42];
    for peer_id in [42, 300] {
        for source_quality in [
            BitQuality::VeryLow,
            BitQuality::Low,
            BitQuality::Medium,
            BitQuality::High,
        ] {
            for strip in [false, true] {
                let payload = (0..source_quality.payload_len())
                    .map(|index| (index as u8).wrapping_mul(17).wrapping_add(31))
                    .collect::<Vec<_>>();
                let eager =
                    reference_qualities(peer_id, 251, source_quality, &payload, &additional, strip);
                let lazy = LazyQualityFrame::new(
                    &profiler,
                    peer_id,
                    251,
                    source_quality,
                    &payload,
                    &additional,
                    strip,
                )
                .unwrap();
                for quality in [
                    BitQuality::VeryLow,
                    BitQuality::Low,
                    BitQuality::Medium,
                    BitQuality::High,
                ] {
                    let actual = lazy.quality(&pool, &profiler, quality).unwrap().cloned();
                    assert_eq!(actual, eager[quality as usize]);
                    if source_quality == BitQuality::High && quality != BitQuality::High {
                        assert_eq!(
                            lazy.init_counts[quality as usize].load(Ordering::Relaxed),
                            1
                        );
                    }
                }
            }
        }
    }

    let malformed = vec![0; BitQuality::High.payload_len() - 1];
    assert!(
        LazyQualityFrame::new(&profiler, 42, 0, BitQuality::High, &malformed, &[], false,).is_err()
    );
}

#[test]
fn lazy_deltas_match_eager_packets_and_keep_frozen_keyframe_across_generations() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let additional = [1, 0, 1, 7, 42];
    let baseline_payload = (0..BitQuality::High.payload_len())
        .map(|index| (index as u8).wrapping_mul(13).wrapping_add(9))
        .collect::<Vec<_>>();
    let mut current_payload = baseline_payload.clone();
    for index in [0usize, 12, 28, 55, 91, 127, 158] {
        current_payload[index] = current_payload[index].wrapping_add(1);
    }
    let baseline = LazyQualityFrame::new(
        &profiler,
        300,
        77,
        BitQuality::High,
        &baseline_payload,
        &additional,
        false,
    )
    .unwrap();
    let current = LazyQualityFrame::new(
        &profiler,
        300,
        78,
        BitQuality::High,
        &current_payload,
        &additional,
        false,
    )
    .unwrap();
    let eager_baseline = reference_qualities(
        300,
        77,
        BitQuality::High,
        &baseline_payload,
        &additional,
        false,
    );
    let eager_current = reference_qualities(
        300,
        78,
        BitQuality::High,
        &current_payload,
        &additional,
        false,
    );
    let high = build_delta(&baseline_payload, &current_payload, BitQuality::High).unwrap();
    let expected = reference_deltas(300, 78, 77, &eager_baseline, &eager_current);
    let lazy = LazyDeltaFrame::new(Arc::clone(&current), Arc::clone(&baseline), &high);
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        assert_eq!(
            lazy.quality(&pool, &profiler, quality).unwrap().cloned(),
            expected[quality as usize]
        );
    }
    let old_low = lazy
        .quality(&pool, &profiler, BitQuality::Low)
        .unwrap()
        .unwrap()
        .clone();

    let mut later_payload = current_payload;
    later_payload[63] ^= 0x80;
    let later = LazyQualityFrame::new(
        &profiler,
        300,
        79,
        BitQuality::High,
        &later_payload,
        &additional,
        false,
    )
    .unwrap();
    let later_high =
        build_delta(&baseline_payload, &later.source_payload, BitQuality::High).unwrap();
    let later_deltas = LazyDeltaFrame::new(Arc::clone(&later), baseline, &later_high);
    assert_eq!(
        lazy.quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .unwrap(),
        &old_low
    );
    assert!(later_deltas
        .quality(&pool, &profiler, BitQuality::Low)
        .unwrap()
        .is_some());
}

#[test]
fn cold_old_delta_demand_survives_keyframe_replacement_and_peer_id_reuse() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let additional = [1, 0, 1, 3, 91];
    let payload = |seed: u8| {
        (0..BitQuality::High.payload_len())
            .map(|index| (index as u8).wrapping_mul(23).wrapping_add(seed))
            .collect::<Vec<_>>()
    };

    // Keep an old High keyframe and a later generation whose Low delta has
    // never been requested. The same numeric peer ID is then reused after
    // a new keyframe, with sequence numbers wrapping across the reuse.
    let old_baseline_payload = payload(11);
    let mut old_current_payload = old_baseline_payload.clone();
    for index in [2usize, 17, 45, 90, 131] {
        old_current_payload[index] ^= 0x40;
    }
    let old_baseline = LazyQualityFrame::new(
        &profiler,
        42,
        254,
        BitQuality::High,
        &old_baseline_payload,
        &additional,
        false,
    )
    .unwrap();
    let old_current = LazyQualityFrame::new(
        &profiler,
        42,
        255,
        BitQuality::High,
        &old_current_payload,
        &additional,
        false,
    )
    .unwrap();
    let old_high_delta = build_delta(
        &old_baseline_payload,
        &old_current_payload,
        BitQuality::High,
    )
    .unwrap();
    let old_delta = LazyDeltaFrame::new(
        Arc::clone(&old_current),
        Arc::clone(&old_baseline),
        &old_high_delta,
    );
    assert!(old_delta.deltas[BitQuality::Low as usize].get().is_none());

    // Replacement/keyframe materialization and reuse do not mutate old
    // snapshots or change the source bytes they own.
    let replacement_payload = payload(99);
    let replacement_keyframe = LazyQualityFrame::new(
        &profiler,
        42,
        0,
        BitQuality::High,
        &replacement_payload,
        &additional,
        true,
    )
    .unwrap();
    let reused_id_payload = payload(177);
    let reused_id_current = LazyQualityFrame::new(
        &profiler,
        42,
        1,
        BitQuality::High,
        &reused_id_payload,
        &additional,
        true,
    )
    .unwrap();
    let replacement_low = replacement_keyframe
        .quality(&pool, &profiler, BitQuality::Low)
        .unwrap()
        .unwrap()
        .clone();
    let reused_low = reused_id_current
        .quality(&pool, &profiler, BitQuality::Low)
        .unwrap()
        .unwrap()
        .clone();

    let eager_old_baseline = reference_qualities(
        42,
        254,
        BitQuality::High,
        &old_baseline_payload,
        &additional,
        false,
    );
    let eager_old_current = reference_qualities(
        42,
        255,
        BitQuality::High,
        &old_current_payload,
        &additional,
        false,
    );
    let expected_old = reference_deltas(42, 255, 254, &eager_old_baseline, &eager_old_current);

    // First demand is deliberately cold and happens after both replacement
    // and ID reuse. It must still use the old sequence, additional data,
    // current frame, and frozen keyframe bytes.
    assert_eq!(
        old_delta
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .cloned(),
        expected_old[BitQuality::Low as usize]
    );
    assert_eq!(
        old_delta.init_counts[BitQuality::Low as usize].load(Ordering::Relaxed),
        1
    );
    assert_ne!(
        old_delta
            .quality(&pool, &profiler, BitQuality::Low)
            .unwrap()
            .unwrap()
            .bytes_small,
        reused_low.bytes_small
    );
    assert_ne!(replacement_low.bytes_small, reused_low.bytes_small);
    assert_eq!(old_delta.baseline.peer_id, 42);
    assert_eq!(old_delta.baseline.outbound_sequence, 254);
    assert_eq!(old_delta.current.outbound_sequence, 255);
}

#[test]
fn concurrent_first_quality_demand_publishes_one_immutable_cache_entry() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let payload = vec![0x53; BitQuality::High.payload_len()];
    let frame =
        LazyQualityFrame::new(&profiler, 42, 10, BitQuality::High, &payload, &[], false).unwrap();
    let results = (0..64usize)
        .into_par_iter()
        .map(|_| {
            frame
                .quality(&pool, &profiler, BitQuality::Medium)
                .unwrap()
                .unwrap()
                .bytes_small
                .clone()
        })
        .collect::<Vec<_>>();
    assert!(results.iter().all(|bytes| bytes == &results[0]));
    assert_eq!(
        frame.init_counts[BitQuality::Medium as usize].load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        frame.init_counts[BitQuality::Low as usize].load(Ordering::Relaxed),
        0
    );
}

#[test]
fn lazy_state_trace_preserves_keyframes_deltas_and_captured_strip_policy() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let mut config = AvatarSyncConfig {
        enable_delta_compression: true,
        delta_keyframe_max_interval_ms: 500,
        ..receiver_build_test_config()
    };
    let start = Instant::now();
    let additional = [1, 0, 1, 4, 22];
    let mut payload: Vec<_> = (0..BitQuality::High.payload_len())
        .map(|index| (index as u8).wrapping_mul(19).wrapping_add(8))
        .collect();
    let frame = |seq, data: &[u8], strip| {
        LazyQualityFrame::new(
            &profiler,
            42,
            seq,
            BitQuality::High,
            data,
            &additional,
            strip,
        )
        .unwrap()
    };
    let baseline = reference_qualities(42, 20, BitQuality::High, &payload, &additional, true);
    let initial = frame(20, &payload, true);
    let mut state = PlayerAvatarState::new(1, [0.0; 3], 1, 20, initial.clone(), start);
    payload[12] ^= 1;
    payload[85] ^= 2;
    let second = frame(21, &payload, true);
    let full = reference_qualities(42, 21, BitQuality::High, &payload, &additional, true);
    let deltas = reference_deltas(42, 21, 20, &baseline, &full);
    // Changing the setting after capture must not change this frame's bytes.
    config.strip_additional_data_at_low_quality = false;
    state.advance_frame(
        second,
        2,
        &config,
        start + Duration::from_millis(100),
        &pool,
    );
    assert!(!state.current_is_keyframe());
    assert!(Arc::ptr_eq(&state.keyframe, &initial));
    assert_eq!(state.keyframe_generation, 1);
    assert_eq!(state.keyframe.outbound_sequence, 20);
    assert_eq!(state.last_keyframe, start);
    for q in 0..4 {
        let quality = bit_quality_from_index(q);
        assert_eq!(
            state.current_quality(quality, &pool, &profiler),
            full[q as usize].as_ref()
        );
        assert_eq!(
            state.delta_quality(quality, &pool, &profiler),
            deltas[q as usize].as_ref()
        );
    }

    payload[63] ^= 4;
    let next = frame(22, &payload, false);
    let keyframe_time = start + Duration::from_millis(600);
    state.advance_frame(next.clone(), 3, &config, keyframe_time, &pool);
    assert!(state.current_is_keyframe());
    assert!(Arc::ptr_eq(&state.keyframe, &next));
    assert_eq!(state.keyframe_generation, 3);
    assert_eq!(state.keyframe.outbound_sequence, 22);
    assert_eq!(state.last_keyframe, keyframe_time);
    assert_eq!(
        state
            .keyframe_quality(BitQuality::Low, &pool, &profiler)
            .unwrap()
            .additional_data,
        &additional[..]
    );
}

#[test]
fn adaptive_keyframe_interval_matches_current_csharp_rules() {
    let mut config = AvatarSyncConfig {
        enable_delta_compression: true,
        ..receiver_build_test_config()
    };
    assert_eq!(effective_keyframe_interval_ms(&config, 0), 500);
    assert_eq!(effective_keyframe_interval_ms(&config, 1), 1000);
    assert_eq!(effective_keyframe_interval_ms(&config, 2), 2000);
    assert_eq!(effective_keyframe_interval_ms(&config, 3), 2000);

    config.delta_keyframe_max_interval_ms = 500;
    assert_eq!(effective_keyframe_interval_ms(&config, 4), 500);
}

#[test]
fn reused_high_delta_matches_recomputed_packet_bytes() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    for (id, base_seq, seq, base_byte, value, extras) in [
        (42, 255, 0, 0, 0, false),
        (300, 17, 18, 0, 1, true),
        (65_000, 128, 129, 0x55, 0xa1, true),
    ] {
        let baseline = test_frame(id, base_seq, base_byte, extras);
        let current = test_frame(id, seq, value, extras);
        let reference = |frame: &LazyQualityFrame| {
            reference_qualities(
                id,
                frame.outbound_sequence,
                BitQuality::High,
                &frame.source_payload,
                &frame.additional_data,
                true,
            )
        };
        let expected = reference_deltas(
            id,
            seq,
            base_seq,
            &reference(&baseline),
            &reference(&current),
        );
        let high = build_delta(
            &baseline.source_payload,
            &current.source_payload,
            BitQuality::High,
        )
        .unwrap();
        let lazy = LazyDeltaFrame::new(current, baseline, &high);
        for (index, packet) in expected.iter().enumerate() {
            let quality = bit_quality_from_index(index as u8);
            assert_eq!(
                lazy.quality(&pool, &profiler, quality).unwrap(),
                packet.as_ref()
            );
        }
    }
}

#[test]
fn malformed_or_missing_lower_quality_drops_only_its_delta() {
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let baseline = test_frame(300, 17, 0, true);
    let current = test_frame(300, 18, 1, true);
    baseline.qualities[BitQuality::Medium as usize]
        .set(Ok(Some(pre_serialize(
            300,
            17,
            BitQuality::Medium,
            &[0, 1, 2],
            &[],
        ))))
        .unwrap();
    current.qualities[BitQuality::Low as usize]
        .set(Ok(None))
        .unwrap();
    let high = build_delta(
        &baseline.source_payload,
        &current.source_payload,
        BitQuality::High,
    )
    .unwrap();
    let lazy = LazyDeltaFrame::new(current, baseline, &high);
    for quality in [BitQuality::Low, BitQuality::Medium] {
        assert!(lazy.quality(&pool, &profiler, quality).unwrap().is_none());
    }
    for quality in [BitQuality::High, BitQuality::VeryLow] {
        assert!(lazy.quality(&pool, &profiler, quality).unwrap().is_some());
    }
}

#[test]
fn high_delta_reuse_keeps_stretch_and_keyframe_transitions() {
    let config = AvatarSyncConfig {
        enable_delta_compression: true,
        ..receiver_build_test_config()
    };
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    let now = Instant::now();
    let baseline = test_frame(42, 10, 0, false);
    let identical = test_frame(42, 11, 0, false);
    let run = |base: Arc<LazyQualityFrame>, current, last_keyframe, shift, streak| {
        let mut state = PlayerAvatarState::new(1, [0.0; 3], 1, 10, base, last_keyframe);
        state.keyframe_stretch_shift = shift;
        state.small_delta_streak = streak;
        state.advance_frame(current, 2, &config, now, &pool);
        state
    };
    let small = run(baseline.clone(), identical.clone(), now, 0, 3);
    assert!(!small.current_is_keyframe());
    assert_eq!(
        (small.keyframe_stretch_shift, small.small_delta_streak),
        (1, 0)
    );
    assert!(small
        .delta_quality(BitQuality::High, &pool, &profiler)
        .is_some());

    let changed = test_frame(42, 12, u8::MAX, false);
    let delta_len = |frame: &LazyQualityFrame| {
        build_delta(
            &baseline.source_payload,
            &frame.source_payload,
            BitQuality::High,
        )
        .unwrap()
        .len()
    };
    assert!(delta_len(&changed) > SMALL_HIGH_DELTA_BYTES);
    assert!(delta_len(&changed) < BitQuality::High.payload_len());
    let large = run(baseline.clone(), changed, now, 2, 3);
    assert!(!large.current_is_keyframe());
    assert_eq!(
        (large.keyframe_stretch_shift, large.small_delta_streak),
        (0, 0)
    );

    let mut seed = 0x1357_9bdfu32;
    let noisy_high: Vec<_> = (0..BitQuality::High.payload_len())
        .map(|_| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (seed >> 24) as u8
        })
        .collect();
    let noisy =
        LazyQualityFrame::new(&profiler, 42, 13, BitQuality::High, &noisy_high, &[], true).unwrap();
    assert!(delta_len(&noisy) >= BitQuality::High.payload_len());
    let oversized = run(baseline.clone(), noisy, now, 2, 3);
    assert!(oversized.current_is_keyframe());
    assert_eq!(
        (
            oversized.keyframe_stretch_shift,
            oversized.small_delta_streak
        ),
        (0, 0)
    );
    assert_eq!(oversized.keyframe.outbound_sequence, 13);

    let low = LazyQualityFrame::new(
        &profiler,
        42,
        10,
        BitQuality::Low,
        &vec![0; BitQuality::Low.payload_len()],
        &[],
        true,
    )
    .unwrap();
    let missing = run(low, identical.clone(), now, 1, 2);
    assert!(missing.current_is_keyframe());
    assert_eq!(
        (missing.keyframe_stretch_shift, missing.small_delta_streak),
        (1, 2)
    );

    let due_time = now - Duration::from_millis(config.delta_keyframe_interval_ms);
    let due = run(baseline, identical, due_time, 0, 2);
    assert!(due.current_is_keyframe());
    assert_eq!(due.keyframe.outbound_sequence, 11);
}
