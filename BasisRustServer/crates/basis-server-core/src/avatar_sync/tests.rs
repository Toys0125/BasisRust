use super::*;
use basis_protocol::avatar::{decode_avatar_bundle, encode_avatar_bundle, AvatarBundleItem};
use basis_protocol::avatar_delta::build_delta;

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
fn worker_spread_preserves_cohort_boundaries_and_visits_each_receiver_once() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(8)
        .build()
        .unwrap();
    for size in [RECEIVER_BUILD_MIN_BATCH, RECEIVER_COHORT_SIZE] {
        for count in [1, 15, 16, 17, 129, 601] {
            let receivers = (0..count).collect::<Vec<_>>();
            for workers in [1, 2, 3, 5, 8] {
                let jobs = workers.min(receivers.len().div_ceil(size));
                let allocations = AtomicUsize::new(0);
                let active = AtomicUsize::new(0);
                let result = pool.install(|| {
                    let caller = thread::current().id();
                    build_receiver_groups(
                        &receivers,
                        size,
                        jobs,
                        |used: &mut bool, group, out: &mut Vec<usize>| {
                            if !*used {
                                *used = true;
                                allocations.fetch_add(1, Ordering::Relaxed);
                            }
                            if jobs == 1 {
                                assert_eq!(thread::current().id(), caller);
                            }
                            assert!(active.fetch_add(1, Ordering::SeqCst) < jobs);
                            assert_eq!(group[0] % size, 0);
                            assert_eq!(group.len(), size.min(count - group[0]));
                            thread::yield_now();
                            active.fetch_sub(1, Ordering::SeqCst);
                            out.extend_from_slice(group);
                        },
                    )
                });
                assert_eq!(result, receivers);
                assert_eq!(allocations.load(Ordering::Relaxed), jobs);
            }
        }
    }
}

#[test]
fn cloned_sync_shares_state_and_reconfiguration_preserves_in_flight_ticks() {
    let mut system = AvatarSyncSystem::new(receiver_build_test_config());
    let handle = system.clone();
    assert!(Arc::ptr_eq(&system.inner, &handle.inner));
    let old_tick = Arc::clone(&handle.config.read());
    let pairs = Arc::new(DashMap::new());
    system.set_offloaded_pairs(Arc::clone(&pairs));
    let mut config = receiver_build_test_config();
    config.send_phase_budget_percent = 63;
    system.update_config(config);
    let new_tick = Arc::clone(&handle.config.read());
    assert!(!Arc::ptr_eq(&old_tick.offloaded_pairs, &pairs));
    assert!(Arc::ptr_eq(&new_tick.offloaded_pairs, &pairs));
    assert_eq!(old_tick.settings.send_phase_budget_percent, 0);
    assert_eq!(new_tick.settings.send_phase_budget_percent, 63);
    assert!(!Arc::ptr_eq(&old_tick.workers, &new_tick.workers));
    assert!(Arc::ptr_eq(&old_tick.advisor, &new_tick.advisor));

    system.register_player(7);
    assert!(handle.is_player_registered(7));
    handle.remove_player(7);
    assert!(!system.is_player_registered(7));
}

#[test]
fn average_phase_durations_handle_empty_and_partial_ticks() {
    let mut stats = AvatarSyncStats {
        build_micros: 71,
        flush_micros: 11,
        ..Default::default()
    };
    assert_eq!((stats.avg_build_us(), stats.avg_flush_us()), (0, 0));
    stats.tick_count = 3;
    assert_eq!((stats.avg_build_us(), stats.avg_flush_us()), (23, 3));
}

#[test]
fn send_settings_refresh_isolated_from_old_ticks_and_unrelated_edits() {
    let mut settings = receiver_build_test_config();
    let system = AvatarSyncSystem::new(settings.clone());
    let before = system.config.read().workers.clone();
    settings.bundle_zstd_level += 1;
    system.update_config(settings.clone());
    assert!(Arc::ptr_eq(&before, &system.config.read().workers));
    settings.max_degree_of_parallelism = 1;
    system.update_config(settings.clone());
    let pinned = system.config.read().workers.clone();
    assert!(!Arc::ptr_eq(&before, &pinned));
    settings.send_phase_budget_percent = 70;
    system.update_config(settings);
    pinned.lock().record(1_000, 1, 4, Duration::from_millis(1));
    let send = system.stats().send;
    assert_eq!((send.workers, send.cap, send.budget_percent), (1, 1, 70));
    assert_eq!(send.pairs_per_worker_ms, 0.0);
}

#[test]
fn receiver_flush_visits_every_receiver_once_with_bounded_concurrency() {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(8)
        .build()
        .unwrap();
    for lanes in [0, 1, 2, 4, 6, 8] {
        for count in [0, 1, 3, 17, 65] {
            let receivers = (0..count).collect::<Vec<_>>();
            let visits = (0..count).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>();
            let active = AtomicUsize::new(0);
            let peak = AtomicUsize::new(0);
            pool.install(|| {
                try_for_each_receiver_flush(&receivers, lanes, |receiver| {
                    let concurrent = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(concurrent, Ordering::SeqCst);
                    visits[*receiver].fetch_add(1, Ordering::SeqCst);
                    thread::yield_now();
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                })
            })
            .unwrap();
            assert!(visits
                .iter()
                .all(|visits| visits.load(Ordering::SeqCst) == 1));
            assert_eq!(active.load(Ordering::SeqCst), 0);
            if lanes > 0 {
                assert!(peak.load(Ordering::SeqCst) <= lanes);
            }
        }
    }
}

#[test]
fn receiver_flush_propagates_transport_failure() {
    for lanes in [0, 1, 2, 4, 6, 8] {
        let visits = AtomicU64::new(0);
        let error = try_for_each_receiver_flush(&[1, 2, 3], lanes, |receiver| {
            visits.fetch_add(1, Ordering::Relaxed);
            if *receiver == 2 {
                anyhow::bail!("send failed");
            }
            Ok(())
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "send failed");
        assert_eq!(visits.load(Ordering::Relaxed), 3);
    }
}

#[test]
fn profile_window_capture_preserves_counters_and_gating() {
    let profiler = BsrProfiler::new(false);
    profiler.add_tick(3);
    profiler.try_capture_window();
    assert!(profiler.latest().is_none());
    profiler.set_enabled(true);
    profiler.add_tick(3);
    profiler.add_sends(2);
    profiler.add_phase_micros(BsrPhase::Drain, 12);
    profiler.add_bundle_emitted(2, 100, 50, 7, true);
    profiler.try_capture_window();
    assert!(profiler.latest().is_none()); // Five-second gate still applies.
    profiler.last_capture_micros.store(0, Ordering::Relaxed);
    profiler.try_capture_window();
    let snapshot = profiler.latest().unwrap();
    assert_eq!(
        (snapshot.ticks, snapshot.messages, snapshot.sends),
        (1, 3, 2)
    );
    assert_eq!(snapshot.drain_micros, 12);
    assert_eq!(snapshot.bundle_messages, 2);
    assert_eq!(snapshot.bundle_raw_bytes, 100);
    assert_eq!(snapshot.bundle_compressed_bytes, 50);
    assert_eq!(snapshot.bundle_zstd_micros, 7);
    assert_eq!(profiler.tick_count.load(Ordering::Relaxed), 0);
    profiler.try_capture_window();
    assert_eq!(profiler.latest().unwrap().captured_at, snapshot.captured_at);
}

#[test]
fn bundle_cache_retains_borrowed_payload_backing_until_cache_drop() {
    struct Owner {
        dropped: Arc<AtomicBool>,
    }
    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &[1, 2, 3, 4]
        }
    }
    impl Drop for Owner {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Relaxed);
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let cache = AvatarBundleCache::default();
    {
        let payload = Bytes::from_owner(Owner {
            dropped: Arc::clone(&dropped),
        });
        cache
            .cell_for(
                &[BundleAvatarSend {
                    sender_id: 0,
                    original_channel: channels::DELTA_AVATAR,
                    payload: &payload,
                    interval_offset: 1,
                    interval_byte: 20,
                }],
                AvatarBundleCompression::Lz4,
            )
            .unwrap();
    }
    assert!(!dropped.load(Ordering::Relaxed));
    drop(cache);
    assert!(dropped.load(Ordering::Relaxed));
}

#[test]
fn bundle_cache_fingerprint_collisions_preserve_full_identity() {
    let first = Bytes::from_static(&[1, 2, 3, 4]);
    let second = Bytes::from_static(&[5, 6, 7, 8]);
    let different_backing = Bytes::from(vec![1, 2, 3, 4]);
    let base = vec![
        BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload: &first,
            interval_offset: 1,
            interval_byte: 20,
        },
        BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload: &second,
            interval_offset: 1,
            interval_byte: 20,
        },
    ];
    let mut variants = vec![(base.clone(), AvatarBundleCompression::Lz4)];
    let mut patched = base.clone();
    patched[0].interval_byte += 1;
    variants.push((patched, AvatarBundleCompression::Lz4));
    let mut offset = base.clone();
    offset[0].interval_offset += 1;
    variants.push((offset, AvatarBundleCompression::Lz4));
    let mut channel = base.clone();
    channel[0].original_channel += 1;
    variants.push((channel, AvatarBundleCompression::Lz4));
    let mut reversed = base.clone();
    reversed.reverse();
    variants.push((reversed, AvatarBundleCompression::Lz4));
    let mut backing = base.clone();
    backing[0].payload = &different_backing;
    variants.push((backing, AvatarBundleCompression::Lz4));
    variants.push((
        base.clone(),
        AvatarBundleCompression::ZstdDictionary { level: -2 },
    ));
    variants.push((base, AvatarBundleCompression::ZstdDictionary { level: 1 }));
    let collide = |items: &[BundleAvatarSend<'_>], compression| {
        let mut lookup = BundleCacheLookup::new(items, compression);
        lookup.fingerprint = 7;
        lookup
    };
    let mut entries = HashMap::new();
    for (index, (items, compression)) in variants.iter().enumerate() {
        entries.insert(
            BundleCacheKey {
                lookup: collide(items, *compression),
                _owners: items
                    .iter()
                    .map(|item| Bytes::clone(item.payload))
                    .collect(),
            },
            index,
        );
    }
    assert_eq!(entries.len(), variants.len());
    for (index, (items, compression)) in variants.iter().enumerate() {
        assert_eq!(entries.get(&collide(items, *compression)), Some(&index));
    }
}

#[test]
fn bundle_cache_preserves_exact_encoded_bytes_and_patch_identity() {
    let config = receiver_build_test_config();
    let profiler = BsrProfiler::new(false);
    let cache = AvatarBundleCache::default();
    let payloads = (0..6)
        .map(|index| {
            Bytes::from(
                (0..80)
                    .map(|offset| ((index * 37 + offset * 13) % 256) as u8)
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    let mut bundle = payloads
        .iter()
        .map(|payload| BundleAvatarSend {
            sender_id: 0,
            original_channel: channels::DELTA_AVATAR,
            payload,
            interval_offset: 2,
            interval_byte: 20,
        })
        .collect::<Vec<_>>();
    let expected = |items: &[BundleAvatarSend<'_>]| {
        let slices = items
            .iter()
            .map(|item| AvatarBundleSlice {
                original_channel: item.original_channel,
                payload: item.payload,
                interval_patch: Some((item.interval_offset, item.interval_byte)),
            })
            .collect::<Vec<_>>();
        try_encode_avatar_bundle_slices_with_compression(&slices, AvatarBundleCompression::Lz4)
            .unwrap()
    };
    let key = BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4);
    assert_eq!(key.raw_len, expected(&bundle).raw_len);
    assert_eq!(key.flags, expected(&bundle).bytes[0]);
    for _ in 0..2 {
        let mut direct = Vec::new();
        let mut slices = Vec::new();
        let result = try_emit_bundle_range(
            &mut direct,
            &bundle,
            0..bundle.len(),
            &profiler,
            &config,
            &cache,
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &mut slices,
        )
        .unwrap();
        assert!(matches!(result, BundleEmit::Emitted { .. }));
        assert_eq!(direct.len(), 1);
        assert_eq!(direct[0].payload(), expected(&bundle).bytes);
    }
    assert_eq!(cache.entries.len(), 1);

    bundle[0].interval_byte += 1;
    let mut direct = Vec::new();
    let mut slices = Vec::new();
    try_emit_bundle_range(
        &mut direct,
        &bundle,
        0..bundle.len(),
        &profiler,
        &config,
        &cache,
        AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
        &mut slices,
    )
    .unwrap();
    assert_eq!(direct[0].payload(), expected(&bundle).bytes);
    assert_eq!(cache.entries.len(), 2);
    assert_ne!(
        BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4),
        BundleCacheLookup::new(
            &bundle,
            AvatarBundleCompression::ZstdDictionary { level: -2 }
        )
    );
}

#[test]
fn bundle_cache_charges_one_range_once_and_bypasses_large_rooms() {
    let config = receiver_build_test_config();
    let profiler = BsrProfiler::new(false);
    // A complete 64-sender group used to have a second cache layer.
    let payloads: Vec<_> = (0..64).map(|i| Bytes::from(vec![i; 8])).collect();
    let items: Vec<_> = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| BundleAvatarSend {
            sender_id: index as PeerId,
            original_channel: channels::PLAYER_AVATAR_HIGH,
            payload,
            interval_offset: 2,
            interval_byte: index as u8,
        })
        .collect();
    let charge = BundleCacheLookup::new(&items, AvatarBundleCompression::Lz4).admission_charge();
    let mut expected = None;
    for large_room in [false, true] {
        let cache = AvatarBundleCache {
            large_room,
            ..Default::default()
        };
        for _ in 0..2 {
            let mut sends = Vec::new();
            let mut ratio = AVATAR_BUNDLE_INITIAL_RATIO;
            emit_greedy_avatar_bundles(
                &mut sends,
                &items,
                &mut ratio,
                &profiler,
                &config,
                &cache,
                AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            );
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0].channel(), channels::COMPRESSED_AVATAR_BUNDLE);
            let bytes = sends[0].payload();
            assert_eq!(expected.get_or_insert_with(|| bytes.to_vec()), bytes);
            let count = usize::from(!large_room);
            assert_eq!(cache.entries.len(), count);
            assert_eq!(cache.reserved_entries.load(Ordering::Relaxed), count);
            assert_eq!(cache.reserved_bytes.load(Ordering::Relaxed), count * charge);
        }
        let mut fallback = Vec::new();
        let mut ratio = AVATAR_BUNDLE_INITIAL_RATIO;
        emit_greedy_avatar_bundles(
            &mut fallback,
            &items,
            &mut ratio,
            &profiler,
            &config,
            &cache,
            4,
        );
        assert_eq!(fallback.len(), items.len());
        for (send, input) in fallback.iter().zip(&items) {
            assert_eq!(send.channel(), input.original_channel);
            assert_eq!(send.payload().as_ptr(), input.payload.as_ptr());
            assert_eq!(
                send.interval_patch(),
                Some((input.interval_offset, input.interval_byte))
            );
        }
    }
}

#[test]
fn failed_bundle_encoding_is_not_cached() {
    let cell = BundleCacheCell::default();
    let mut attempts = 0;
    assert!(cell
        .get_or_encode(|| {
            attempts += 1;
            anyhow::bail!("transient encode failure")
        })
        .is_err());
    let (encoded, _) = cell
        .get_or_encode(|| {
            attempts += 1;
            Ok(EncodedAvatarBundle {
                bytes: vec![1, 2, 3],
                raw_len: 5,
                compressed_len: 0,
            })
        })
        .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(encoded.bytes.as_ref(), &[1, 2, 3]);
}

#[test]
fn confirmed_mtu_expands_bundle_without_changing_encoded_bytes() {
    let mut random = 0x9876_5432u32;
    let payload = (0..1200)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            random as u8
        })
        .collect::<Vec<_>>();
    let payload = Bytes::from(payload);
    let bundle = vec![BundleAvatarSend {
        sender_id: 0,
        original_channel: channels::DELTA_AVATAR,
        payload: &payload,
        interval_offset: 2,
        interval_byte: 17,
    }];
    let cache = AvatarBundleCache::default();
    let config = receiver_build_test_config();
    let profiler = BsrProfiler::new(false);
    let mut direct = Vec::new();
    let mut slices = Vec::new();
    assert!(matches!(
        try_emit_bundle_range(
            &mut direct,
            &bundle,
            0..1,
            &profiler,
            &config,
            &cache,
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &mut slices,
        )
        .unwrap(),
        BundleEmit::Overshot { .. }
    ));
    assert!(direct.is_empty());
    assert!(matches!(
        try_emit_bundle_range(
            &mut direct,
            &bundle,
            0..1,
            &profiler,
            &config,
            &cache,
            1392 - AVATAR_BUNDLE_MTU_HEADROOM_BYTES,
            &mut slices,
        )
        .unwrap(),
        BundleEmit::Emitted { .. }
    ));
    let expected = try_encode_avatar_bundle_slices_with_compression(
        &[AvatarBundleSlice {
            original_channel: bundle[0].original_channel,
            payload: bundle[0].payload,
            interval_patch: Some((2, 17)),
        }],
        AvatarBundleCompression::Lz4,
    )
    .unwrap();
    assert_eq!(direct[0].payload(), expected.bytes);
    assert!(direct[0].payload().len() <= 1392 - AVATAR_BUNDLE_MTU_HEADROOM_BYTES);
}

#[test]
fn bundle_cache_budget_falls_back_and_preserves_overshoot() {
    let mut random = 0x1234_5678u32;
    let payload = (0..2048)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            random as u8
        })
        .collect::<Vec<_>>();
    let payload = Bytes::from(payload);
    let mut bundle = vec![BundleAvatarSend {
        sender_id: 0,
        original_channel: channels::DELTA_AVATAR,
        payload: &payload,
        interval_offset: 2,
        interval_byte: 20,
    }];
    let charge = BundleCacheLookup::new(&bundle, AvatarBundleCompression::Lz4).admission_charge();
    let cache = AvatarBundleCache {
        entry_limit: 2,
        byte_limit: charge,
        ..AvatarBundleCache::default()
    };
    let config = receiver_build_test_config();
    let profiler = BsrProfiler::new(false);
    for patch_byte in [20, 21] {
        bundle[0].interval_byte = patch_byte;
        let expected = try_encode_avatar_bundle_slices_with_compression(
            &[AvatarBundleSlice {
                original_channel: bundle[0].original_channel,
                payload: bundle[0].payload,
                interval_patch: Some((bundle[0].interval_offset, patch_byte)),
            }],
            AvatarBundleCompression::Lz4,
        )
        .unwrap();
        assert!(expected.bytes.len() > AVATAR_BUNDLE_WIRE_BUDGET_BYTES);
        let mut direct = Vec::new();
        let mut slices = Vec::new();
        let actual = try_emit_bundle_range(
            &mut direct,
            &bundle,
            0..1,
            &profiler,
            &config,
            &cache,
            AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
            &mut slices,
        )
        .unwrap();
        assert!(matches!(
            actual,
            BundleEmit::Overshot {
                raw_len,
                compressed_len
            } if raw_len == expected.raw_len && compressed_len == expected.compressed_len
        ));
        assert!(direct.is_empty());
    }
    assert_eq!(cache.entries.len(), 1);
    assert_eq!(cache.reserved_entries.load(Ordering::Relaxed), 1);
    assert_eq!(cache.reserved_bytes.load(Ordering::Relaxed), charge);
}

#[test]
fn oversized_first_avatar_preserves_bundling_for_following_senders() {
    let mut config = receiver_build_test_config();
    config.bundle_min_messages = 2;
    let big = Bytes::from(vec![19; 4096]);
    let small = Bytes::from(vec![5; 160]);
    let entry = |payload| BundleAvatarSend {
        sender_id: 0,
        original_channel: channels::DELTA_AVATAR,
        payload,
        interval_offset: 2,
        interval_byte: 20,
    };
    let mut items = vec![entry(&big)];
    items.extend((0..12).map(|_| entry(&small)));
    let mut emitted = Vec::new();
    emit_greedy_avatar_bundles(
        &mut emitted,
        &items,
        &mut 0.9,
        &BsrProfiler::new(false),
        &config,
        &AvatarBundleCache::default(),
        1100,
    );
    assert!(matches!(
        emitted.first(),
        Some(OutboundAvatarSend::Borrowed { .. })
    ));
    let following: usize = emitted[1..]
        .iter()
        .map(|packet| match packet {
            OutboundAvatarSend::Owned { payload, .. } => {
                decode_avatar_bundle(payload).unwrap().len()
            }
            OutboundAvatarSend::Borrowed { .. } => 1,
        })
        .sum();
    assert_eq!(following, 12);
    assert!(emitted.len() < 13);
}

#[test]
fn cohort_frames_match_individual_build_across_baselines_and_quality_changes() {
    fn decode_rows(rows: &[OutboundAvatarBatch<'_>]) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        for packet in rows.iter().flat_map(|row| &row.sends) {
            if packet.channel() == channels::COMPRESSED_AVATAR_BUNDLE {
                out.extend(
                    decode_avatar_bundle(packet.payload())
                        .unwrap()
                        .into_iter()
                        .map(|item| (item.original_channel, item.payload)),
                );
            } else {
                let mut bytes = packet.payload().to_vec();
                if let Some((offset, value)) = packet.interval_patch() {
                    bytes[offset] = value;
                }
                out.push((packet.channel(), bytes));
            }
        }
        out.sort_unstable();
        out
    }
    let mut config = receiver_build_test_config();
    config.enable_delta_compression = true;
    config.high_distance_sq = 9.0;
    config.medium_distance_sq = 25.0;
    config.low_distance_sq = 81.0;
    let reference = AvatarSyncSystem::new(config.clone());
    let cohort = AvatarSyncSystem::new(config.clone());
    let mut peers = receiver_build_test_peers(&[]);
    let offloaded_pairs = DashMap::new();
    offloaded_pairs.insert(pack_pair(1, 2), ());
    for system in [&reference, &cohort] {
        register_test_peers(system, &peers);
        system.set_bypass_reduction(6, true);
    }
    let start = Instant::now();
    for step in 1..=3u8 {
        for (id, state) in &mut peers {
            let state = Arc::make_mut(state);
            let frame = test_frame(*id, step, 0, true);
            if step == 1 {
                *state = PlayerAvatarState::new(
                    state.incarnation,
                    state.position,
                    1,
                    step,
                    frame,
                    start,
                );
            } else {
                state.advance_frame(
                    frame,
                    u64::from(step),
                    &config,
                    start + Duration::from_millis(50 * u64::from(step)),
                    &reference.payload_pool,
                );
            }
        }
        let reference_cache = AvatarBundleCache::default();
        let cohort_cache = AvatarBundleCache {
            large_room: true,
            ..Default::default()
        };
        let templates = SenderTemplates::for_peers(&peers);
        let position = if step == 3 {
            [20.0, 0.0, 0.0]
        } else {
            [0.0; 3]
        };
        let expected = ReceiverBuildCtx {
            receiver_cycle: 2,
            effective_tick_interval_ms: 4,
            offloaded_pairs: Some(&offloaded_pairs),
            bypass_empty: false,
            templates: None,
            ..reference.test_build_ctx(&peers, &config, &reference_cache, u64::from(step) * 1000)
        }
        .build(
            ReceiverTarget {
                id: 1,
                incarnation: 1,
                position,
                wire_budget: 1024,
                distance_row: None,
            },
            &mut ReceiverBuildScratch::default(),
        )
        .into_iter()
        .collect::<Vec<_>>();
        let mut actual = ReceiverBuildCtx {
            receiver_cycle: 2,
            effective_tick_interval_ms: 4,
            offloaded_pairs: Some(&offloaded_pairs),
            bypass_empty: false,
            templates: Some(&templates),
            ..cohort.test_build_ctx(&peers, &config, &cohort_cache, u64::from(step) * 1000)
        }
        .build(
            ReceiverTarget {
                id: 1,
                incarnation: 1,
                position,
                wire_budget: 1024,
                distance_row: None,
            },
            &mut ReceiverBuildScratch::default(),
        )
        .into_iter()
        .collect::<Vec<_>>();
        let mut common = Vec::new();
        let mut packets = Vec::new();
        packetize_cohort(
            &mut actual,
            &(0..peers.len()).collect::<Vec<_>>(),
            &cohort.profiler,
            &config,
            &cohort_cache,
            &templates,
            &mut common,
            &mut packets,
        );
        for row in &mut actual {
            let plan = row.plan.take().unwrap();
            assert!(cohort.commit_or_rollback_receiver_batch(
                row.receiver,
                &plan.commit,
                Some(plan.ratio),
                plan.senders(&peers)
            ));
        }
        let expected = decode_rows(&expected);
        assert!(!expected.is_empty());
        if step == 2 {
            assert!(expected.iter().any(|(c, _)| *c == channels::DELTA_AVATAR));
        }
        assert_eq!(decode_rows(&actual), expected);
        let state = |system: &AvatarSyncSystem| {
            let reference = system.tracking.get(&1).unwrap();
            let row = reference.lock();
            peers
                .iter()
                .map(|(id, _)| {
                    row.senders.get(id).map(|t| {
                        (
                            t.last_seen_generation,
                            t.last_sent_ms,
                            t.cached_interval_byte,
                            t.cached_interval_ms,
                            t.cached_quality_index,
                            t.baseline_keyframe_generation,
                            t.baseline_quality,
                        )
                    })
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(state(&reference), state(&cohort));
    }
}

#[test]
fn frame_selection_never_replays_an_old_keyframe_or_uses_a_bypassed_baseline() {
    let config = AvatarSyncConfig {
        enable_delta_compression: true,
        ..receiver_build_test_config()
    };
    let profiler = BsrProfiler::new(false);
    let pool = BytePool::new();
    let now = Instant::now();
    let mut sender = PlayerAvatarState::new(1, [0.0; 3], 5, 1, test_frame(300, 255, 0, false), now);
    sender.advance_frame(test_frame(300, 0, 0, true), 6, &config, now, &pool);
    assert!(!sender.current_is_keyframe());
    let current = sender
        .current_quality(BitQuality::High, &pool, &profiler)
        .unwrap();
    for (mode, prefer_full, baseline, delta) in [
        (FrameMode::Current, false, None, false),
        (
            FrameMode::Keyframe,
            false,
            Some(NO_RECEIVER_BASELINE),
            false,
        ),
        (FrameMode::Delta, true, Some(NO_RECEIVER_BASELINE), false),
        (FrameMode::Delta, false, None, true),
    ] {
        let choice = select_sender_frame(
            &sender,
            BitQuality::High,
            mode,
            &pool,
            &profiler,
            |extras| {
                assert!(extras);
                assert!(mode == FrameMode::Delta);
                prefer_full
            },
        );
        assert_eq!(choice.baseline_after, baseline);
        assert_eq!(choice.delta, delta);
        let (_, packet) = choice.packet.unwrap();
        if delta {
            assert_eq!(packet.channel, channels::DELTA_AVATAR);
            assert_eq!(packet.offset, 3);
        } else {
            assert_eq!(
                packet.channel,
                channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE
            );
            assert_eq!(packet.bytes.as_ptr(), current.bytes_large.as_ptr());
            assert_eq!(packet.offset, 2);
        }
    }
}

#[test]
fn equal_cohort_choices_resolve_to_the_same_packet_and_patch() {
    let peers = receiver_build_test_peers_from_ids([1, 300], &[]);
    let pool = BytePool::new();
    let profiler = BsrProfiler::new(false);
    for (_, sender) in &peers {
        let templates = SenderTemplates::default();
        for quality in [BitQuality::VeryLow, BitQuality::Medium, BitQuality::High] {
            let select = |mode| {
                templates.select(quality, mode, || {
                    select_sender_frame(sender, quality, mode, &pool, &profiler, |_| false)
                })
            };
            let current = select(FrameMode::Current);
            let key = select(FrameMode::Keyframe);
            // This fixture's keyframe and current frame share the same allocation.
            assert_eq!(current.packet, key.packet);
            assert_eq!(current.baseline_after, None);
            assert_eq!(key.baseline_after, Some(sender.keyframe_generation));
            let output = templates.resolve(PacketToken::new(key.packet.unwrap(), 73));
            let packet = sender.current_quality(quality, &pool, &profiler).unwrap();
            let actual = PacketTemplate::full(packet, sender.small_id);
            assert_eq!(output.original_channel, actual.channel);
            assert_eq!(output.payload.as_ptr(), actual.bytes.as_ptr());
            assert_eq!(output.payload.len(), actual.bytes.len());
            assert_eq!(output.interval_offset, actual.offset);
            assert_eq!(output.interval_byte, 73);
        }
    }
}

#[test]
fn cohort_token_distinguishes_every_template_and_interval() {
    let mut seen = std::collections::HashSet::new();
    for template in 0..12 {
        for interval in 0..=u8::MAX {
            let token = PacketToken::new(template, interval);
            assert!(token.present());
            assert_eq!(token.template(), usize::from(template));
            assert_eq!(token.interval(), interval);
            assert!(seen.insert(token.0));
        }
    }
    assert!(!PacketToken::default().present());
}

#[test]
fn receiver_cohort_preserves_selected_payloads_and_patches() {
    let payloads: Vec<_> = (0..40)
        .map(|id| {
            let mut bytes = vec![42; 80];
            bytes[0] = id;
            Bytes::from(bytes)
        })
        .collect();
    let config = receiver_build_test_config();
    let cache = AvatarBundleCache {
        large_room: true,
        ..Default::default()
    };
    let profiler = BsrProfiler::new(false);
    let templates: Vec<_> = payloads
        .iter()
        .map(|bytes| {
            let table = SenderTemplates::default();
            for (i, channel) in [channels::PLAYER_AVATAR_HIGH, channels::PLAYER_AVATAR_MEDIUM]
                .into_iter()
                .enumerate()
            {
                table.packets[i].get_or_init(|| PacketTemplate {
                    channel,
                    bytes,
                    offset: 1,
                });
            }
            table
        })
        .collect();
    let mut rows: Vec<_> = (0..9)
        .map(|r: usize| {
            let entries = (0..payloads.len())
                .map(|i| {
                    if (i + r).is_multiple_of(5) {
                        PacketToken::default()
                    } else {
                        PacketToken::new(
                            u8::from(i >= 32 && r >= 3),
                            if i % 3 == 0 { r as u8 } else { 0 },
                        )
                    }
                })
                .collect();
            OutboundAvatarBatch {
                receiver: r as PeerId,
                sends: vec![],
                diagnostic_items: vec![],
                logical_sends: 0,
                plan: Some(CohortPlan {
                    entries,
                    ratio: 0.6,
                    wire_budget: if r == 0 { 18 } else { 1024 },
                    commit: ReceiverCommit {
                        membership_generation: 0,
                        incarnation: 0,
                        row: Default::default(),
                        previous_ratio: None,
                    },
                }),
            }
        })
        .collect();
    let mut common = Vec::new();
    let mut packets = Vec::new();
    packetize_cohort(
        &mut rows,
        &(0..payloads.len()).collect::<Vec<_>>(),
        &profiler,
        &config,
        &cache,
        &templates,
        &mut common,
        &mut packets,
    );
    for row in rows {
        let plan = row.plan.unwrap();
        let mut expected = Vec::new();
        let r = usize::from(row.receiver);
        for (i, payload) in payloads.iter().enumerate() {
            if (i + r).is_multiple_of(5) {
                continue;
            }
            let mut bytes = payload.to_vec();
            bytes[1] = if i % 3 == 0 { r as u8 } else { 0 };
            expected.push((
                if i < 32 || r < 3 {
                    channels::PLAYER_AVATAR_HIGH
                } else {
                    channels::PLAYER_AVATAR_MEDIUM
                },
                bytes,
            ));
        }
        let mut actual = Vec::new();
        for send in row.sends {
            if send.channel() == channels::COMPRESSED_AVATAR_BUNDLE {
                assert!(send.payload().len() <= plan.wire_budget);
                for item in decode_avatar_bundle(send.payload()).unwrap() {
                    actual.push((item.original_channel, item.payload));
                }
            } else {
                let mut bytes = send.payload().to_vec();
                if let Some((offset, patch)) = send.interval_patch() {
                    bytes[offset] = patch;
                }
                actual.push((send.channel(), bytes));
            }
        }
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
    }
}

#[test]
fn frame_selection_compares_encoded_bundle_contents() {
    let mut seed = 314159_u32;
    let random: Vec<_> = (0..4096)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    let repeated = vec![42; 4096];
    fn items(channel: u8, data: &[u8]) -> Vec<AvatarBundleSlice<'_>> {
        data.chunks(256)
            .map(|payload| AvatarBundleSlice {
                original_channel: channel,
                payload,
                interval_patch: None,
            })
            .collect()
    }
    let mut config = receiver_build_test_config();
    config.enable_bundle_zstd = true;
    let full_small = items(channels::PLAYER_AVATAR_HIGH, &repeated);
    let full_large = items(channels::PLAYER_AVATAR_HIGH, &random);
    let delta_small = items(channels::DELTA_AVATAR, &repeated);
    let delta_large = items(channels::DELTA_AVATAR, &random);
    for zstd_delta in [true, false] {
        config.bundle_zstd_delta_bundles = zstd_delta;
        assert!(prefer_encoded_full_bundle(
            &full_small,
            &delta_large,
            super::bundle_codec::avatar_bundle_codec(&config, false),
            super::bundle_codec::avatar_bundle_codec(&config, true),
        ));
        assert!(!prefer_encoded_full_bundle(
            &full_large,
            &delta_small,
            super::bundle_codec::avatar_bundle_codec(&config, false),
            super::bundle_codec::avatar_bundle_codec(&config, true),
        ));
    }
}

impl AvatarSyncSystem {
    fn test_build_ctx<'tick, 'frames>(
        &'tick self,
        peers: &'frames [PeerFrame],
        config: &'tick AvatarSyncConfig,
        cache: &'tick AvatarBundleCache,
        now_ms: u64,
    ) -> ReceiverBuildCtx<'tick, 'frames> {
        ReceiverBuildCtx {
            system: self,
            peers,
            config,
            cache,
            policy: reduction_policy(config),
            now_ms,
            receiver_cycle: 1,
            effective_tick_interval_ms: AVATAR_TICK_INTERVAL_MS,
            offloaded_pairs: None,
            bypass_empty: true,
            sender_generations: None,
            live_snapshot: None,
            templates: None,
        }
    }
}

impl<'frames> ReceiverBuildCtx<'_, 'frames> {
    fn test_build(
        &self,
        id: PeerId,
        position: [f32; 3],
        distance_row: Option<DistanceRow<'_>>,
        scratch: &mut ReceiverBuildScratch<'frames>,
    ) -> Option<OutboundAvatarBatch<'frames>> {
        let state = &self.peers.iter().find(|(peer_id, _)| *peer_id == id)?.1;
        self.build(
            ReceiverTarget {
                id,
                position,
                incarnation: state.incarnation,
                wire_budget: AVATAR_BUNDLE_WIRE_BUDGET_BYTES,
                distance_row,
            },
            scratch,
        )
    }
}

pub(super) fn receiver_build_test_config() -> AvatarSyncConfig {
    AvatarSyncConfig {
        max_degree_of_parallelism: 0,
        send_phase_budget_percent: 0,
        default_interval_ms: 1,
        base_multiplier: 1.0,
        increase_rate: 0.005,
        high_distance_sq: 1.0e6,
        medium_distance_sq: 1.0e7,
        low_distance_sq: 1.0e8,
        enable_bundle_compression: true,
        enable_bundle_zstd: false,
        bundle_zstd_delta_bundles: false,
        bundle_zstd_level: -2,
        enable_delta_compression: false,
        delta_keyframe_interval_ms: 500,
        delta_keyframe_max_interval_ms: 2000,
        strip_additional_data_at_low_quality: true,
        bundle_min_messages: 4,
        bundle_min_bytes: 128,
        min_receiver_slices: 1,
        max_receiver_slices: MAX_SLICE_COUNT,
        tick_budget_ms: DEFAULT_AVATAR_TICK_BUDGET_MS,
        receiver_cycle_budget_ms: DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
        receiver_flush_lanes: DEFAULT_RECEIVER_FLUSH_LANES,
        sendmmsg: true,
        enable_compute_offload: false,
        compute_device: String::new(),
        compute_distance_update_interval_ticks: 32,
        enable_bsr_profiling: true,
        collect_extended_metrics: true,
    }
}

fn register_test_peers(system: &AvatarSyncSystem, peers: &[PeerFrame]) {
    let mut live = system.live_players.write();
    system.membership_generation.fetch_add(1, Ordering::Relaxed);
    for (id, state) in peers {
        live.insert(*id, state.incarnation);
        system
            .generation
            .fetch_max(state.incarnation + 1, Ordering::Relaxed);
    }
}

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
        let cache = AvatarBundleCache {
            large_room: true,
            ..Default::default()
        };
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
fn wire_budget_respects_unconfirmed_ceiling_and_confirmed_mtu_headroom() {
    assert_eq!(bundle_wire_budget(30), 0);
    assert_eq!(bundle_wire_budget(900), 865);
    assert_eq!(bundle_wire_budget(1200), AVATAR_BUNDLE_WIRE_BUDGET_BYTES);
    assert_eq!(bundle_wire_budget(1201), 1166);
    assert_eq!(bundle_wire_budget(1500), 1465);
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
    replacement.incarnation += 1;
    replacement.generation += 1;
    replacement.current = LazyQualityFrame::new(
        &system.profiler,
        2,
        0,
        BitQuality::Low,
        &vec![0; BitQuality::Low.payload_len()],
        &[],
        true,
    )
    .unwrap();
    replacement.keyframe = Arc::clone(&replacement.current);
    register_test_peers(&system, &peers);
    assert!(membership_test_batch(&system, &peers, None).is_none());
    let row = row.lock();
    let sender = row.senders.get(&2).unwrap();
    assert_eq!(sender.incarnation, peers[1].1.incarnation);
    assert_eq!(sender.last_seen_generation, 0);
    assert!(!row.senders.fast_seen_up_to(2, 41));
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

fn generation_map(states: &[(PeerId, u64)]) -> PeerIdMap<(usize, u64)> {
    let mut map = PeerIdMap::with_capacity_and_hasher(states.len(), Default::default());
    for (index, (peer_id, incarnation)) in states.iter().enumerate() {
        map.insert(*peer_id, (index, *incarnation));
    }
    map
}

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
    use crate::gpu_distance::DistanceBucket;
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

fn test_frame(peer_id: PeerId, sequence: u8, value: u8, extras: bool) -> Arc<LazyQualityFrame> {
    LazyQualityFrame::new(
        &BsrProfiler::new(false),
        peer_id,
        sequence,
        BitQuality::High,
        &vec![value; BitQuality::High.payload_len()],
        if extras { &[0] } else { &[] },
        true,
    )
    .unwrap()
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

fn receiver_build_test_peers(changed: &[(PeerId, u64)]) -> Vec<PeerFrame> {
    receiver_build_test_peers_from_ids((1..=8).map(|id| id as PeerId).chain([300]), changed)
}

fn receiver_build_test_peers_from_ids(
    peer_ids: impl IntoIterator<Item = PeerId>,
    changed: &[(PeerId, u64)],
) -> Vec<PeerFrame> {
    peer_ids
        .into_iter()
        .map(|peer_id| {
            let generation = changed
                .iter()
                .find_map(|(id, generation)| (*id == peer_id).then_some(*generation))
                .unwrap_or(1);
            let payload = (0..BitQuality::High.payload_len())
                .map(|offset| (offset as u8).wrapping_mul(31).wrapping_add(peer_id as u8))
                .collect::<Vec<_>>();
            let frame = LazyQualityFrame::new(
                &BsrProfiler::new(false),
                peer_id,
                generation as u8,
                BitQuality::High,
                &payload,
                &[],
                true,
            )
            .unwrap();
            (
                peer_id,
                Arc::new(PlayerAvatarState::new(
                    1,
                    [peer_id as f32, 0.0, 0.0],
                    generation,
                    generation as u8,
                    frame,
                    Instant::now(),
                )),
            )
        })
        .collect()
}

type AvatarBatchSnapshot = (PeerId, Vec<(u8, Vec<u8>, Option<(usize, u8)>)>);

fn snapshot_avatar_batch(batch: Option<&OutboundAvatarBatch<'_>>) -> Option<AvatarBatchSnapshot> {
    batch.map(|batch| {
        (
            batch.receiver,
            batch
                .sends
                .iter()
                .map(|send| {
                    (
                        send.channel(),
                        send.payload().to_vec(),
                        send.interval_patch(),
                    )
                })
                .collect(),
        )
    })
}

fn build_fresh_and_reused<'a>(
    fresh_system: &AvatarSyncSystem,
    reused_system: &AvatarSyncSystem,
    scratch: &mut ReceiverBuildScratch<'a>,
    config: &AvatarSyncConfig,
    peers: &'a [PeerFrame],
    receiver: PeerId,
    now_ms: u64,
) -> (Option<AvatarBatchSnapshot>, Option<OutboundAvatarBatch<'a>>) {
    let receiver_position = peers
        .iter()
        .find(|(id, _)| *id == receiver)
        .unwrap()
        .1
        .position;
    let bundle_cache = AvatarBundleCache::default();
    let build = |system: &AvatarSyncSystem,
                 scratch: &mut ReceiverBuildScratch<'a>,
                 live_snapshot: Option<&LiveSenderSnapshot<'a>>| {
        ReceiverBuildCtx {
            receiver_cycle: 8,
            live_snapshot,
            ..system.test_build_ctx(peers, config, &bundle_cache, now_ms)
        }
        .test_build(receiver, receiver_position, None, scratch)
    };
    let mut fresh_scratch = ReceiverBuildScratch::default();
    let fresh = build(fresh_system, &mut fresh_scratch, None);
    let live_snapshot = reused_system.live_sender_snapshot(peers);
    let reused = build(reused_system, scratch, Some(&live_snapshot));
    let expected = snapshot_avatar_batch(fresh.as_ref());
    assert_eq!(expected, snapshot_avatar_batch(reused.as_ref()));
    assert!(fresh_scratch.bundle.is_empty());
    assert!(scratch.bundle.is_empty());
    (expected, reused)
}

fn logical_channels(snapshot: &Option<AvatarBatchSnapshot>) -> Vec<u8> {
    snapshot
        .as_ref()
        .into_iter()
        .flat_map(|(_, sends)| sends)
        .flat_map(|(channel, payload, _)| {
            if *channel == channels::COMPRESSED_AVATAR_BUNDLE {
                decode_avatar_bundle(payload)
                    .unwrap()
                    .into_iter()
                    .map(|item| item.original_channel)
                    .collect::<Vec<_>>()
            } else {
                vec![*channel]
            }
        })
        .collect()
}

#[test]
fn receiver_build_scratch_reuse_preserves_output_across_receivers_and_empty_builds() {
    let config = receiver_build_test_config();
    let fresh_system = AvatarSyncSystem::new(config.clone());
    let reused_system = AvatarSyncSystem::new(config.clone());
    let mut scratch = ReceiverBuildScratch::default();
    let base = receiver_build_test_peers(&[]);
    register_test_peers(&fresh_system, &base);
    register_test_peers(&reused_system, &base);

    // Populate for one receiver, then another. Keep the first owned result alive while
    // later calls clear and refill scratch; it must remain unchanged.
    let (initial, held_batch) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        1,
        1_000,
    );
    let held_batch = held_batch.expect("initial receiver sends keyframes");
    assert_eq!(logical_channels(&initial).len(), 8);
    assert!(initial
        .as_ref()
        .unwrap()
        .1
        .iter()
        .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));
    let scratch_ptr = scratch.bundle.as_ptr();

    let (alternate, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        300,
        1_001,
    );
    assert_eq!(logical_channels(&alternate).len(), 8);
    assert_eq!(scratch_ptr, scratch.bundle.as_ptr());

    // An unchanged receiver is empty; the next changed frame repopulates the same vector.
    let (empty, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &base,
        1,
        1_002,
    );
    assert!(empty.is_none());

    let four_changed = receiver_build_test_peers(&[(2, 2), (3, 2), (4, 2), (5, 2)]);
    let (boundary, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &four_changed,
        1,
        1_003,
    );
    assert_eq!(logical_channels(&boundary).len(), 4);
    assert!(boundary
        .as_ref()
        .unwrap()
        .1
        .iter()
        .any(|(channel, _, _)| { *channel == channels::COMPRESSED_AVATAR_BUNDLE }));

    let three_changed = receiver_build_test_peers(&[(2, 3), (3, 3), (4, 3), (5, 2)]);
    let (fallback, _) = build_fresh_and_reused(
        &fresh_system,
        &reused_system,
        &mut scratch,
        &config,
        &three_changed,
        1,
        1_004,
    );
    assert_eq!(logical_channels(&fallback).len(), 3);
    assert!(fallback
        .as_ref()
        .unwrap()
        .1
        .iter()
        .all(|(channel, _, _)| { *channel != channels::COMPRESSED_AVATAR_BUNDLE }));
    assert_eq!(scratch_ptr, scratch.bundle.as_ptr());
    assert_eq!(snapshot_avatar_batch(Some(&held_batch)), initial);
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
fn interval_byte_matches_csharp_formula() {
    let config = AvatarSyncConfig {
        default_interval_ms: 50,
        ..receiver_build_test_config()
    };
    let decision = reduction_policy(&config).decide(100.0);
    assert_eq!(decision.interval_byte, 25);
    assert_eq!(decision.interval_ms, 75);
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

fn test_diagnostics() -> AvatarSyncDiagnostics {
    let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    AvatarSyncDiagnostics {
        observer_id: OnceLock::new(),
        observer_file: Some(dir.join("observer.id")),
        start_marker: dir.join("start"),
        output_path: dir.join("pairs.csv"),
        global_output_path: dir.join("pairs.global.csv"),
        window_duration: Duration::from_secs(60),
        state: parking_lot::Mutex::default(),
    }
}

#[test]
fn late_observer_does_not_shift_the_server_capture() {
    let diagnostics = test_diagnostics();
    let counters = AvatarSyncCounters::default();
    let dir = diagnostics.start_marker.parent().unwrap();
    std::fs::create_dir(dir).unwrap();
    let states = DashMap::new();
    let tracking = DashMap::new();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    assert!(!diagnostics.global_output_path.exists());
    std::fs::write(&diagnostics.start_marker, "").unwrap();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    let start = diagnostics.state.lock().started_at.unwrap();
    assert!(diagnostics.observer_id.get().is_none());
    let samples = std::fs::read_to_string(&diagnostics.global_output_path).unwrap();
    assert!(samples.lines().nth(1).unwrap().starts_with("0,"));
    std::fs::write(diagnostics.observer_file.as_ref().unwrap(), "42").unwrap();
    diagnostics.maybe_emit(&counters, &states, &tracking);
    assert_eq!(diagnostics.observer_id.get(), Some(&42));
    assert_eq!(diagnostics.state.lock().started_at, Some(start));
    std::fs::remove_dir_all(dir).unwrap();
}

async fn connect_avatar_receiver(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<basis_transport::ServerEvent>,
) -> (tokio::net::UdpSocket, basis_transport::PeerSession) {
    use basis_protocol::io::NetWriter;
    use basis_transport::{PacketProperty, ServerEvent};
    let client = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut request = NetWriter::new();
    request.put_u8(PacketProperty::ConnectRequest as u8);
    request.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
    request.put_i64(1);
    request.put_i32(0);
    request.put_u8(16);
    request.put_bytes(&[0; 16]);
    request.put_bytes(b"test");
    client
        .send_to(request.as_slice(), transport.local_addr().unwrap())
        .await
        .unwrap();
    let Some(ServerEvent::ConnectionRequest(request)) =
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
    else {
        panic!("expected connection request");
    };
    (client, transport.accept_session(&request).await.unwrap())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn partial_flush_counts_accepted_prefix_and_only_successful_observers() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_a, first) = connect_avatar_receiver(&transport, &mut events).await;
    let (_b, failed) = connect_avatar_receiver(&transport, &mut events).await;
    let (_c, last) = connect_avatar_receiver(&transport, &mut events).await;
    let sender = transport.dedicated_unreliable_sender().unwrap();
    let batch = |session: &basis_transport::PeerSession, size| {
        (
            session.clone(),
            OutboundAvatarBatch {
                receiver: session.peer_id(),
                sends: vec![OutboundAvatarSend::Owned {
                    sender_id: Some(7),
                    channel: channels::PLAYER_AVATAR_HIGH,
                    payload: Bytes::from(vec![0; size]),
                    patch: None,
                }],
                diagnostic_items: vec![(7, 3, false)],
                logical_sends: 1,
                plan: None,
            },
        )
    };
    for (observer, expected) in [(&first, 1), (&failed, 0), (&last, 1)] {
        let mut system = AvatarSyncSystem::new(receiver_build_test_config());
        let diagnostics = test_diagnostics();
        diagnostics.observer_id.set(observer.peer_id()).unwrap();
        Arc::get_mut(&mut system.inner).unwrap().diagnostics = Some(diagnostics);
        let diagnostics = system.diagnostics.as_ref().unwrap();
        let groups = vec![batch(&first, 20), batch(&failed, 65_536), batch(&last, 20)];
        assert!(flush_receiver_groups_parallel(sender.clone(), groups, &system, 1, true).is_err());
        assert_eq!(
            system.counters.sendmmsg_datagrams.load(Ordering::Relaxed),
            1
        );
        let counts = diagnostics.state.lock().pair_counts[&7];
        assert_eq!(counts.built_full, 1);
        assert_eq!(counts.queue_ok_full, expected);
    }
    transport.shutdown();
}

#[tokio::test]
async fn flush_counts_only_mtu_eligible_sends_with_and_without_extended_metrics() {
    use basis_protocol::config::ServerConfig;

    let (transport, mut events) = TransportHandle::bind_with_server_config(
        "127.0.0.1:0".parse().unwrap(),
        &ServerConfig {
            mtu_override: 900,
            ..ServerConfig::default()
        },
    )
    .await
    .unwrap();
    let (_client, session) = connect_avatar_receiver(&transport, &mut events).await;
    let receiver = session.peer_id();
    let pose = vec![0; 1 + BitQuality::High.payload_len()];
    let mut oversized = pose.clone();
    oversized.extend_from_slice(&[4, 0]);
    for index in 0..4 {
        oversized.extend_from_slice(&[250, index]);
        oversized.extend_from_slice(&[0; 250]);
    }
    for extended in [false, true] {
        let system = AvatarSyncSystem::new(AvatarSyncConfig {
            collect_extended_metrics: extended,
            enable_bsr_profiling: true,
            enable_bundle_compression: false,
            ..receiver_build_test_config()
        });
        // Only the receiver has a transport session. Its batch contains two
        // logical sends before filtering and just one after filtering.
        for id in [receiver, 7, 8] {
            system.register_player(id);
            let (channel, payload) = if id == 8 {
                (channels::PLAYER_AVATAR_HIGH_ADDITIONAL, &oversized)
            } else {
                (channels::PLAYER_AVATAR_HIGH, &pose)
            };
            system
                .upsert_from_channel_payload(id, channel, payload)
                .unwrap();
        }
        system
            .flush_tick(&transport, &|| vec![receiver, 7, 8])
            .unwrap();
        assert_eq!(system.profiler.send_count.load(Ordering::Relaxed), 1);
        let stats = system.stats();
        assert_eq!(stats.outbound_logical_avatar_sends, u64::from(extended));
        assert_eq!(stats.outbound_messages, u64::from(extended));
        assert_eq!(stats.outbound_batches, u64::from(extended));
    }
    transport.shutdown();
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

#[test]
fn bundle_decoder_accepts_encoded_sync_items() {
    let items = vec![AvatarBundleItem {
        original_channel: channels::PLAYER_AVATAR_HIGH,
        payload: vec![1, 2, 3],
    }];
    let encoded = encode_avatar_bundle(&items).unwrap();
    assert_eq!(decode_avatar_bundle(&encoded).unwrap(), items);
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
fn peers_are_colocated_distinguishes_dense_spread_and_non_finite() {
    let config = receiver_build_test_config();
    let make_peer = |id: PeerId, pos: [f32; 3]| {
        let system = AvatarSyncSystem::new(config.clone());
        system.register_player(id);
        let mut payload = vec![0u8; 1 + BitQuality::High.payload_len()];
        payload[0] = 1;
        system
            .upsert_from_channel_payload(id, channels::PLAYER_AVATAR_HIGH, &payload)
            .unwrap();
        system.process_pending_updates(&config);
        let mut state = (*system.states.get(&id).unwrap().value().clone()).clone();
        state.position = pos;
        (id, Arc::new(state))
    };
    let colocated = vec![make_peer(0, [0.0, 0.0, 0.0]), make_peer(1, [1.0, 0.0, 0.0])];
    assert!(peers_are_colocated(&colocated, 100.0));
    let spread = vec![
        make_peer(0, [0.0, 0.0, 0.0]),
        make_peer(1, [20.0, 0.0, 0.0]),
    ];
    assert!(!peers_are_colocated(&spread, 100.0));
    let non_finite = vec![
        make_peer(0, [f32::NAN, 0.0, 0.0]),
        make_peer(1, [0.0, 0.0, 0.0]),
    ];
    assert!(!peers_are_colocated(&non_finite, 100.0));
}
