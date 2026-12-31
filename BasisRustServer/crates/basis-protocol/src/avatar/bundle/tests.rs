use super::*;

fn compress_avatar_bundle_zstd_fresh(raw: &[u8], level: i32) -> Result<Vec<u8>> {
    use zstd_safe::{CCtx, CParameter, FrameFormat};

    let mut context = CCtx::default();
    context
        .set_parameter(CParameter::CompressionLevel(level))
        .map_err(|code| zstd_error("setting zstd compression level", code))?;
    context
        .set_parameter(CParameter::ContentSizeFlag(false))
        .map_err(|code| zstd_error("disabling zstd content-size flag", code))?;
    context
        .set_parameter(CParameter::ChecksumFlag(false))
        .map_err(|code| zstd_error("disabling zstd checksum", code))?;
    context
        .set_parameter(CParameter::DictIdFlag(false))
        .map_err(|code| zstd_error("disabling zstd dictionary id", code))?;
    context
        .set_parameter(CParameter::WindowLog(BUNDLE_ZSTD_WINDOW_LOG))
        .map_err(|code| zstd_error("setting zstd window log", code))?;
    context
        .set_parameter(CParameter::Format(FrameFormat::Magicless))
        .map_err(|code| zstd_error("setting magicless zstd format", code))?;
    context
        .load_dictionary(avatar_bundle_dictionary::bytes())
        .map_err(|code| zstd_error("loading avatar bundle zstd dictionary", code))?;
    let mut compressed = vec![0u8; zstd_safe::compress_bound(raw.len())];
    let written = context
        .compress2(&mut compressed[..], raw)
        .map_err(|code| zstd_error("compressing avatar bundle with zstd", code))?;
    compressed.truncate(written);
    Ok(compressed)
}

fn reference_bundle(
    items: &[AvatarBundleSlice<'_>],
    compression: AvatarBundleCompression,
) -> Result<EncodedAvatarBundle> {
    let mut raw = NetWriter::new();
    // v50+ bundles are grouped by channel. Keep each channel's original item order while grouping
    // runs together; group counts are bytes, so runs longer than 255 continue as another group.
    let mut channels = items
        .iter()
        .map(|item| item.original_channel)
        .collect::<Vec<_>>();
    channels.sort_unstable();
    channels.dedup();

    for channel in channels {
        let matching = items
            .iter()
            .filter(|item| item.original_channel == channel)
            .collect::<Vec<_>>();
        for chunk in matching.chunks(u8::MAX as usize) {
            if chunk.is_empty() {
                continue;
            }
            raw.put_u8(channel);
            raw.put_u8(chunk.len() as u8);
            for item in chunk {
                anyhow::ensure!(
                    item.payload.len() <= u16::MAX as usize,
                    "bundle item payload too large"
                );
                raw.put_u16(item.payload.len() as u16);
            }

            if channel != DELTA_CHANNEL {
                for item in chunk {
                    write_bundle_payload(&mut raw, item);
                }
            } else {
                // Current Basis transposes only delta bodies by byte column before compression.
                let max_len = chunk
                    .iter()
                    .map(|item| item.payload.len())
                    .max()
                    .unwrap_or(0);
                for offset in 0..max_len {
                    for item in chunk {
                        if offset < item.payload.len() {
                            let value = item
                                .interval_patch
                                .filter(|(patch_offset, _)| *patch_offset == offset)
                                .map(|(_, value)| value)
                                .unwrap_or(item.payload[offset]);
                            raw.put_u8(value);
                        }
                    }
                }
            }
        }
    }

    let raw = raw.into_vec();
    anyhow::ensure!(
        raw.len() <= u16::MAX as usize,
        "bundle raw payload too large"
    );
    let (flags, compressed) = match compression {
        AvatarBundleCompression::Lz4 => (BUNDLE_CODEC_LZ4, lz4_flex::compress(&raw)),
        AvatarBundleCompression::ZstdDictionary { level } => {
            let compressed = compress_avatar_bundle_zstd_fresh(&raw, level)?;
            let flags = BUNDLE_CODEC_ZSTD_DICTIONARY
                | (avatar_bundle_dictionary::GENERATION << BUNDLE_DICTIONARY_SHIFT);
            (flags, compressed)
        }
    };
    let mut out = NetWriter::with_capacity(compressed.len() + 3);
    out.put_u8(flags);
    out.put_u16(raw.len() as u16);
    out.put_bytes(&compressed);
    Ok(EncodedAvatarBundle {
        bytes: out.into_vec(),
        raw_len: raw.len(),
        compressed_len: compressed.len(),
    })
}

fn write_bundle_payload(writer: &mut NetWriter, item: &AvatarBundleSlice<'_>) {
    if let Some((offset, value)) = item.interval_patch {
        if offset < item.payload.len() {
            writer.put_bytes(&item.payload[..offset]);
            writer.put_u8(value);
            writer.put_bytes(&item.payload[offset + 1..]);
            return;
        }
    }
    writer.put_bytes(item.payload);
}

#[test]
fn optimized_bundle_frames_match_reference_on_homogeneous_and_ragged_groups() {
    let payloads: Vec<_> = (1..=530)
        .map(|i| {
            (0..(i * 37 % 113))
                .map(|j| (i * 13 + j * 7) as u8)
                .collect::<Vec<_>>()
        })
        .collect();
    for homogeneous in [Some(12), Some(DELTA_CHANNEL), None] {
        for n in [
            0,
            1,
            8,
            SMALL_DELTA_ROWS - 1,
            SMALL_DELTA_ROWS,
            SMALL_DELTA_ROWS + 1,
            63,
            64,
            65,
            254,
            255,
            256,
            530,
        ] {
            let slices: Vec<_> = payloads[..n]
                .iter()
                .enumerate()
                .map(|(i, body)| AvatarBundleSlice {
                    original_channel: homogeneous
                        .unwrap_or([DELTA_CHANNEL, 12, 7, DELTA_CHANNEL, 250][i % 5]),
                    payload: body,
                    interval_patch: match i % 5 {
                        0 => None,
                        1 => Some((body.len().saturating_sub(1), 17)),
                        2 => Some((2, 137)),
                        3 => Some((0, 99)),
                        _ => Some((usize::MAX, 0)),
                    },
                })
                .collect();
            for codec in [
                AvatarBundleCompression::Lz4,
                AvatarBundleCompression::ZstdDictionary { level: -2 },
            ] {
                let expected = reference_bundle(&slices, codec).unwrap();
                let got = try_encode_avatar_bundle_slices_with_compression(&slices, codec).unwrap();
                assert_eq!(got.bytes, expected.bytes);
                assert_eq!(
                    (got.compressed_len, got.raw_len),
                    (expected.compressed_len, expected.raw_len)
                );
            }
        }
    }
}

#[test]
fn delta_decoder_matches_reference_across_row_lengths_and_group_boundaries() {
    // Exercise short prefixes, empty entries and groups spanning the row limit.
    // The last surviving row has patches before, at and after the switch to a copy.
    for shortest in 0usize..=11 {
        for count in [
            1,
            2,
            3,
            SMALL_DELTA_ROWS,
            SMALL_DELTA_ROWS + 1,
            255,
            256,
            258,
        ] {
            let bodies: Vec<Vec<u8>> = (0..count)
                .map(|i| {
                    let len = shortest + if i % MAX_GROUP_ROWS == 1 { 8 } else { i % 3 };
                    (0..len).map(|j| (i * 17 + j * 31) as u8).collect()
                })
                .collect();
            for offset in [
                shortest.saturating_sub(1),
                shortest,
                shortest + 2,
                shortest + 7,
                usize::MAX,
            ] {
                let rows: Vec<_> = bodies
                    .iter()
                    .map(|body| AvatarBundleSlice {
                        original_channel: DELTA_CHANNEL,
                        payload: body,
                        interval_patch: Some((offset, 0xfe)),
                    })
                    .collect();
                let expected = reference_bundle(&rows, AvatarBundleCompression::Lz4).unwrap();
                let encoded = try_encode_avatar_bundle_slices(&rows).unwrap();
                assert_eq!(encoded.bytes, expected.bytes);
                let decoded = decode_avatar_bundle(&expected.bytes);
                if shortest == 0 {
                    // The encoder permits empty entries, but the decoder rejects them.
                    assert!(decoded.is_err());
                    continue;
                }
                let decoded = decoded.unwrap();
                assert_eq!(decoded.len(), count);
                for (row, body) in decoded.iter().zip(&bodies) {
                    let mut expected = body.clone();
                    if let Some(byte) = expected.get_mut(offset) {
                        *byte = 0xfe;
                    }
                    assert_eq!(row.original_channel, DELTA_CHANNEL);
                    assert_eq!(row.payload, expected);
                }
            }
        }
    }
}

#[test]
fn bundle_raw_limit_includes_run_headers_and_lengths() {
    let payload = vec![7; u16::MAX as usize - 4];
    let item = AvatarBundleSlice {
        original_channel: 7,
        payload: &payload,
        interval_patch: None,
    };
    assert_eq!(
        try_encode_avatar_bundle_slices(&[item]).unwrap().raw_len,
        u16::MAX as usize
    );
    let empty = AvatarBundleSlice {
        original_channel: 1,
        payload: &[],
        interval_patch: None,
    };
    assert!(try_encode_avatar_bundle_slices(&[item, empty]).is_err());
}

#[test]
fn delta_patch_offsets_are_checked_before_narrowing_at_the_raw_limit() {
    let payload = vec![0x2a; u16::MAX as usize - 4];
    for offset in [payload.len() - 1, payload.len(), 1 << 16, usize::MAX] {
        let item = AvatarBundleSlice {
            original_channel: DELTA_CHANNEL,
            payload: &payload,
            interval_patch: Some((offset, 0xff)),
        };
        let frame = try_encode_avatar_bundle_slices(&[item]).unwrap();
        let decoded = decode_avatar_bundle(&frame.bytes).unwrap();
        let mut expected = payload.clone();
        if let Some(byte) = expected.get_mut(offset) {
            *byte = 0xff;
        }
        assert_eq!(decoded[0].payload, expected);
    }
}

#[test]
fn avatar_bundle_round_trips() {
    let items = vec![
        AvatarBundleItem {
            original_channel: 12,
            payload: vec![1, 2, 3],
        },
        AvatarBundleItem {
            original_channel: 47,
            payload: vec![4, 5],
        },
    ];
    let encoded = encode_avatar_bundle(&items).unwrap();
    let decoded = decode_avatar_bundle(&encoded).unwrap();
    assert_eq!(decoded, items);
}

#[test]
fn avatar_bundle_zstd_dictionary_round_trips_current_wire_flags() {
    let payload_a = vec![7u8; 159];
    let payload_b = vec![9u8; 159];
    let slices = [
        AvatarBundleSlice {
            original_channel: 12,
            payload: &payload_a,
            interval_patch: None,
        },
        AvatarBundleSlice {
            original_channel: 12,
            payload: &payload_b,
            interval_patch: None,
        },
    ];
    let encoded = try_encode_avatar_bundle_slices_with_compression(
        &slices,
        AvatarBundleCompression::ZstdDictionary { level: -2 },
    )
    .unwrap();
    assert_eq!(
        encoded.bytes[0] & BUNDLE_CODEC_MASK,
        BUNDLE_CODEC_ZSTD_DICTIONARY
    );
    assert_eq!(
        encoded.bytes[0] >> BUNDLE_DICTIONARY_SHIFT,
        avatar_bundle_dictionary::GENERATION
    );
    let decoded = decode_avatar_bundle(&encoded.bytes).unwrap();
    assert_eq!(decoded[0].payload, payload_a);
    assert_eq!(decoded[1].payload, payload_b);
}

#[test]
fn avatar_bundle_zstd_cached_context_matches_fresh_frames_across_levels() {
    let payloads = [
        vec![7u8; 159],
        (0..251).map(|index| (index * 37) as u8).collect(),
        vec![0x5a; 4096],
    ];
    let mut raw = NetWriter::new();
    raw.put_u8(12);
    raw.put_u8(payloads.len() as u8);
    for payload in &payloads {
        raw.put_u16(payload.len() as u16);
    }
    for payload in &payloads {
        raw.put_bytes(payload);
    }
    let raw = raw.into_vec();

    // Reusing the context must produce independent frames identical to the former fresh
    // context path, even after changing levels and returning to the previous level.
    let mut buffer = vec![0; zstd_safe::compress_bound(raw.len())];
    for level in [-2, 3, -2] {
        let written = compress_avatar_bundle_zstd(&raw, level, &mut buffer).unwrap();
        let cached = &buffer[..written];
        let fresh = compress_avatar_bundle_zstd_fresh(&raw, level).unwrap();
        assert_eq!(cached, fresh, "compressed frame differs at level {level}");

        let mut frame = Vec::with_capacity(cached.len() + 3);
        frame.push(
            BUNDLE_CODEC_ZSTD_DICTIONARY
                | (avatar_bundle_dictionary::GENERATION << BUNDLE_DICTIONARY_SHIFT),
        );
        frame.extend_from_slice(&(raw.len() as u16).to_le_bytes());
        frame.extend_from_slice(cached);
        let decoded = decode_avatar_bundle(&frame).unwrap();
        assert_eq!(decoded.len(), payloads.len());
        for (item, expected) in decoded.iter().zip(&payloads) {
            assert_eq!(&item.payload, expected);
        }
    }
}

#[test]
fn bundle_codecs_reuse_and_reclaim_the_same_thread_scratch() {
    clear_current_thread_avatar_bundle_zstd_context();
    let payload = [0x5a; 180];
    let items: Vec<_> = (0..100)
        .map(|i| AvatarBundleSlice {
            original_channel: if i % 2 == 0 { DELTA_CHANNEL } else { 12 },
            payload: &payload,
            interval_patch: Some((i, i as u8)),
        })
        .collect();
    let lz4 = AvatarBundleCompression::Lz4;
    let zstd = AvatarBundleCompression::ZstdDictionary { level: -2 };
    let encode = |items: &[AvatarBundleSlice<'_>], codec| {
        let frame = try_encode_avatar_bundle_slices_with_compression(items, codec).unwrap();
        assert_eq!(frame.bytes, reference_bundle(items, codec).unwrap().bytes);
        frame
    };

    // Warm both bounds and the stable grouping workspace with a mixed batch.
    encode(&items, lz4);
    let warm = encode(&items, zstd);
    let allocations = || {
        BUNDLE_SCRATCH.with_borrow(|scratch| {
            (
                scratch.raw.as_ptr(),
                scratch.compressed.as_ptr(),
                scratch.indices.as_ptr(),
            )
        })
    };
    let original = allocations();
    for codec in [
        zstd,
        lz4,
        AvatarBundleCompression::ZstdDictionary { level: 3 },
        zstd,
    ] {
        for batch in [&items[..1], &items[..16], &items[..]] {
            encode(batch, codec);
            assert_eq!(allocations(), original);
        }
    }

    AVATAR_BUNDLE_ZSTD_CONTEXT.with_borrow(|cached| assert!(cached.is_some()));
    clear_current_thread_avatar_bundle_zstd_context();
    BUNDLE_SCRATCH.with_borrow(|scratch| {
        assert_eq!(scratch.raw.capacity(), 0);
        assert_eq!(scratch.compressed.capacity(), 0);
        assert_eq!(scratch.indices.capacity(), 0);
    });
    AVATAR_BUNDLE_ZSTD_CONTEXT.with_borrow(|cached| assert!(cached.is_none()));
    assert_eq!(encode(&items, zstd).bytes, warm.bytes);
}

#[test]
fn zstd_decoder_recovers_after_invalid_frames_and_releases_its_workspace() {
    clear_current_thread_avatar_bundle_zstd_context();
    let bodies = [vec![0xab; 17], vec![0x34; 97], vec![0xcd; 18]];
    let rows: Vec<_> = bodies
        .iter()
        .map(|payload| AvatarBundleSlice {
            original_channel: DELTA_CHANNEL,
            payload,
            interval_patch: None,
        })
        .collect();
    let codec = AvatarBundleCompression::ZstdDictionary { level: -2 };
    let frame = reference_bundle(&rows, codec).unwrap().bytes;
    let check_valid = || {
        let items = decode_avatar_bundle(&frame).unwrap();
        assert_eq!(items.len(), bodies.len());
        for (item, body) in items.iter().zip(&bodies) {
            assert_eq!(&item.payload, body);
        }
    };

    for end in 3..frame.len() {
        assert!(decode_avatar_bundle(&frame[..end]).is_err());
        check_valid();
    }
    let mut wrong_size = frame.clone();
    wrong_size[1] -= 1;
    assert!(decode_avatar_bundle(&wrong_size).is_err());
    check_valid();
    AVATAR_BUNDLE_ZSTD_DECODER.with_borrow(|cached| assert!(cached.is_some()));
    clear_current_thread_avatar_bundle_zstd_context();
    AVATAR_BUNDLE_ZSTD_DECODER.with_borrow(|cached| assert!(cached.is_none()));
    check_valid();
}

#[test]
fn delta_decoder_rejects_invalid_lengths_before_transposing() {
    for raw in [
        &[DELTA_CHANNEL, 0][..],
        &[DELTA_CHANNEL, 2, 1, 0, 2],
        &[DELTA_CHANNEL, 2, 0, 0, 1, 0, 42],
        &[DELTA_CHANNEL, 2, 1, 0, 2, 0, 42, 43],
        &[DELTA_CHANNEL, 2, 0xff, 0xff, 0xff, 0xff],
    ] {
        let mut frame = vec![BUNDLE_CODEC_LZ4, raw.len() as u8, 0];
        frame.extend_from_slice(&lz4_flex::compress(raw));
        assert!(decode_avatar_bundle(&frame).is_err());
    }
}

#[test]
fn avatar_bundle_zstd_cached_contexts_are_thread_local_and_concurrent() {
    std::thread::scope(|scope| {
        for worker in 0..8 {
            scope.spawn(move || {
                for iteration in 0..40 {
                    let level = if iteration % 2 == 0 { -2 } else { 1 };
                    let payload = (0..(128 + worker * 17 + iteration * 3))
                        .map(|index| (index * 31 + worker) as u8)
                        .collect::<Vec<_>>();
                    let items = [AvatarBundleItem {
                        original_channel: 12,
                        payload: payload.clone(),
                    }];
                    let slices = [AvatarBundleSlice {
                        original_channel: 12,
                        payload: &payload,
                        interval_patch: None,
                    }];
                    let encoded = try_encode_avatar_bundle_slices_with_compression(
                        &slices,
                        AvatarBundleCompression::ZstdDictionary { level },
                    )
                    .unwrap();
                    assert_eq!(decode_avatar_bundle(&encoded.bytes).unwrap(), items);
                }
            });
        }
    });
}

#[test]
fn delta_bundle_transpose_handles_ragged_lengths_and_tail_patches() {
    // Mix short and long delta payloads with interval patches both inside the
    // common prefix (< min_len) and in the ragged tail (>= min_len).
    let payloads: Vec<Vec<u8>> = (0..40)
        .map(|i| {
            let len = if i == 0 { 3 } else { 4 + ((i * 7) % 37) };
            (0..len)
                .map(|j| ((i * 13 + j * 5 + 1) & 0xff) as u8)
                .collect()
        })
        .collect();
    let slices: Vec<AvatarBundleSlice<'_>> = payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| {
            let patch = if i % 2 == 0 {
                Some((2.min(payload.len() - 1), (0x80 + i) as u8))
            } else {
                Some((payload.len() - 1, (0xc0 + i) as u8))
            };
            AvatarBundleSlice {
                original_channel: DELTA_CHANNEL,
                payload,
                interval_patch: patch,
            }
        })
        .collect();
    let encoded = encode_avatar_bundle_slices(&slices).unwrap();
    let decoded = decode_avatar_bundle(&encoded).unwrap();
    assert_eq!(decoded.len(), payloads.len());
    for (i, item) in decoded.iter().enumerate() {
        assert_eq!(item.original_channel, DELTA_CHANNEL);
        let mut expected = payloads[i].clone();
        if let Some((offset, value)) = slices[i].interval_patch {
            expected[offset] = value;
        }
        assert_eq!(item.payload, expected, "mismatch at delta row {i}");
    }
}
