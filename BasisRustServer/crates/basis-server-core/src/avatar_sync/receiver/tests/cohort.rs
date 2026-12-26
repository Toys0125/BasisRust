use super::*;
use crate::avatar_sync::tests::test_frame;
use crate::test_support::connect_transport;
use std::time::{Duration, Instant};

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
        let cohort_cache = AvatarBundleCache::for_tick(Default::default(), true);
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
    let cache = AvatarBundleCache::for_tick(Default::default(), true);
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

#[tokio::test]
async fn large_room_ticks_preserve_generation_order_and_retry_only_the_requested_pair() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_first_client, first) = connect_transport(&transport, &mut events).await;
    let (_second_client, second) = connect_transport(&transport, &mut events).await;
    let receivers = [first.peer_id(), second.peer_id()];

    for colocated in [true, false] {
        let config = AvatarSyncConfig {
            enable_bsr_profiling: false,
            enable_delta_compression: true,
            high_distance_sq: 1.0,
            max_receiver_slices: 1,
            ..receiver_build_test_config()
        };
        let mut system = AvatarSyncSystem::new(config.clone());
        let mut ids: Vec<_> = (0..128)
            .filter(|id| !receivers.contains(id))
            .take(126)
            .collect();
        let retry = ids[37];
        let changed = *ids.last().unwrap();
        ids.extend(receivers);
        ids.reverse();
        let generations: Vec<_> = ids.iter().map(|id| (*id, u64::from(*id) + 10)).collect();
        let mut peers = receiver_build_test_peers_from_ids(ids.iter().copied(), &generations);
        for (id, state) in &mut peers {
            // The spread room spans more than the high-quality threshold,
            // yet both receivers are close enough to see every sender at High.
            let x = if colocated || receivers.contains(id) {
                0.0
            } else if id.is_multiple_of(2) {
                -0.75
            } else {
                0.75
            };
            Arc::make_mut(state).position = [x, 0.0, 0.0];
            system.states.insert(*id, Arc::clone(state));
        }
        assert_eq!(
            crate::avatar_sync::peers_are_colocated(&peers, config.high_distance_sq),
            colocated
        );
        register_test_peers(&system, &peers);
        system.flush_tick(&transport, &|| ids.clone()).unwrap();
        let first_pass = system.stats();
        assert_eq!(first_pass.outbound_batches, 2);
        assert_eq!(first_pass.outbound_logical_avatar_sends, 254);
        assert!(first_pass.outbound_messages < first_pass.outbound_logical_avatar_sends);
        for receiver in receivers {
            let row = system.tracking.get(&receiver).unwrap();
            let row = row.lock();
            for &(sender, generation) in &generations {
                if sender != receiver {
                    assert_eq!(
                        row.senders.get(&sender).unwrap().last_seen_generation,
                        generation
                    );
                    assert!(row.senders.fast_seen_up_to(sender, generation));
                }
            }
        }

        // Reordering the transport roster must not shift the compact generation
        // array relative to the sorted frame snapshot.
        ids.rotate_left(51);
        system.flush_tick(&transport, &|| ids.clone()).unwrap();
        assert_eq!(system.stats().outbound_batches, 2);
        // Advance the visit clock past the minimum interval without sleeping.
        // The fixture uses distinct generations. Real updates must follow them.
        Arc::get_mut(&mut system.inner).unwrap().monotonic_origin -= Duration::from_millis(20);
        system.generation.fetch_max(1_000, Ordering::Relaxed);
        let mut pose = vec![0; 1 + BitQuality::High.payload_len()];
        pose[0] = system
            .states
            .get(&changed)
            .unwrap()
            .last_inbound_sequence
            .wrapping_add(1);
        system
            .upsert_from_channel_payload(changed, channels::PLAYER_AVATAR_HIGH, &pose)
            .unwrap();
        system.flush_tick(&transport, &|| ids.clone()).unwrap();
        let changed_pass = system.stats();
        assert_eq!(changed_pass.outbound_logical_avatar_sends, 256);
        assert_eq!(changed_pass.outbound_batches, 4);

        system.request_keyframe(retry, receivers[0]);
        system.flush_tick(&transport, &|| ids.clone()).unwrap();
        let retried = system.stats();
        assert_eq!(retried.outbound_batches, 5);
        assert_eq!(retried.outbound_logical_avatar_sends, 257);
        assert_eq!(
            retried.outbound_messages,
            changed_pass.outbound_messages + 1
        );
    }
    transport.shutdown();
}
