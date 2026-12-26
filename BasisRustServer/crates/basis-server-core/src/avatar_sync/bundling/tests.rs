use super::*;
use crate::avatar_sync::{
    bundle_codec::avatar_bundle_codec, tests::receiver_build_test_config, AvatarSyncSystem,
};
use basis_protocol::avatar::{decode_avatar_bundle, encode_avatar_bundle, AvatarBundleItem};
use basis_transport::UnreliablePacket;
use std::{collections::HashMap, sync::atomic::AtomicBool};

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
            avatar_bundle_codec(&config, false),
            avatar_bundle_codec(&config, true),
        ));
        assert!(!prefer_encoded_full_bundle(
            &full_large,
            &delta_small,
            avatar_bundle_codec(&config, false),
            avatar_bundle_codec(&config, true),
        ));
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
fn bundle_decoder_accepts_encoded_sync_items() {
    let items = vec![AvatarBundleItem {
        original_channel: channels::PLAYER_AVATAR_HIGH,
        payload: vec![1, 2, 3],
    }];
    let encoded = encode_avatar_bundle(&items).unwrap();
    assert_eq!(decode_avatar_bundle(&encoded).unwrap(), items);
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
