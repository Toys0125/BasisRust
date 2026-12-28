use super::*;
use std::{hint::black_box, time::Instant};

type PayloadPair = (Vec<u8>, Vec<u8>);

fn benchmark_corpora(quality: BitQuality) -> [(&'static str, Vec<PayloadPair>); 3] {
    let layout = layout(quality);
    let mut corpora = [
        ("clean", Vec::new()),
        ("single_axis", Vec::new()),
        ("dense", Vec::new()),
    ];
    for seed in 1..=32 {
        let baseline = deterministic_payload(layout.payload_bytes, seed * 0x13579);
        let mut sparse = baseline.clone();
        for (slot, field) in layout.fields.iter().enumerate().skip(1).take(9) {
            let delta_channels = field
                .iter()
                .filter(|c| c.kind == ChannelKind::Delta)
                .collect::<Vec<_>>();
            if let Some(channel) =
                delta_channels.get((seed as usize + slot) % delta_channels.len().max(1))
            {
                let value =
                    read_channel(&baseline, **channel).wrapping_add(1 + seed % 3) & channel.mask();
                replace_channel_reference(&mut sparse, **channel, value);
            }
        }
        let dense = deterministic_payload(layout.payload_bytes, seed * 0x2468b + 73);
        corpora[0].1.push((baseline.clone(), baseline.clone()));
        corpora[1].1.push((baseline.clone(), sparse));
        corpora[2].1.push((baseline, dense));
    }
    corpora
}

#[test]
#[ignore = "manual release-only comparison of word extraction against the former bit loop"]
fn bench_word_channel_read_against_bit_loop_reference() {
    let layout = layout(BitQuality::High);
    let channels = layout.fields.iter().flatten().copied().collect::<Vec<_>>();
    let payloads = [
        deterministic_payload(layout.payload_bytes, 0x1234_5678),
        deterministic_payload(layout.payload_bytes, 0xdead_beef),
        deterministic_payload(layout.payload_bytes, 0x7f4a_7c15),
        deterministic_payload(layout.payload_bytes, 0x9e37_79b9),
    ];
    let iterations = 50_000;

    let start = Instant::now();
    let mut word_checksum = 0u64;
    for iteration in 0..iterations {
        for (index, channel) in channels.iter().copied().enumerate() {
            let payload = black_box(&payloads[(iteration + index) & 3]);
            word_checksum =
                word_checksum.wrapping_add(u64::from(black_box(read_channel(payload, channel))));
        }
    }
    let word_elapsed = start.elapsed();

    let start = Instant::now();
    let mut reference_checksum = 0u64;
    for iteration in 0..iterations {
        for (index, channel) in channels.iter().copied().enumerate() {
            let payload = black_box(&payloads[(iteration + index) & 3]);
            reference_checksum = reference_checksum
                .wrapping_add(u64::from(black_box(bit_loop_reference(payload, channel))));
        }
    }
    let reference_elapsed = start.elapsed();

    assert_eq!(word_checksum, reference_checksum);
    eprintln!(
        "high-quality layout: {} channels x {iterations} passes; word={word_elapsed:?}, bit_loop={reference_elapsed:?}, speedup={:.2}x, checksum={word_checksum}",
        channels.len(),
        reference_elapsed.as_secs_f64() / word_elapsed.as_secs_f64(),
    );
}

/// Full encoder cost, including allocation, on fixed clean, sparse and dense inputs.
#[test]
#[ignore]
fn bench_build_delta_corpus() {
    const PASSES: usize = 1024;
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let layout = layout(quality);
        let corpora = benchmark_corpora(quality);
        let mut identities = [0u64; 3];
        let mut zero_channels = [0usize; 3];
        for (index, (_, pairs)) in corpora.iter().enumerate() {
            for (baseline, current) in pairs {
                let encoded = build_delta(baseline, current, quality).unwrap();
                assert_eq!(
                    apply_delta(baseline, &encoded, quality).unwrap(),
                    (current.clone(), encoded.len())
                );
                for byte in &encoded {
                    identities[index] = identities[index]
                        .wrapping_mul(257)
                        .wrapping_add(u64::from(*byte));
                }
                for field in &layout.fields {
                    if field
                        .iter()
                        .any(|c| read_channel(baseline, *c) != read_channel(current, *c))
                    {
                        zero_channels[index] += field
                            .iter()
                            .filter(|c| {
                                c.kind == ChannelKind::Delta
                                    && read_channel(baseline, **c) == read_channel(current, **c)
                            })
                            .count();
                    }
                }
            }
        }
        let run = |index: usize, passes: usize| {
            let pairs = &corpora[index].1;
            let mut checksum = 0u64;
            let started = Instant::now();
            for _ in 0..passes {
                for (baseline, current) in black_box(pairs) {
                    let encoded = black_box(
                        build_delta(black_box(baseline), black_box(current), quality).unwrap(),
                    );
                    checksum = checksum
                        .wrapping_add(encoded.len() as u64)
                        .wrapping_add(u64::from(encoded[0]))
                        .wrapping_add(u64::from(*encoded.last().unwrap()));
                }
            }
            (started.elapsed().as_nanos(), checksum)
        };
        for index in 0..3 {
            run(index, 8);
        }
        let mut checksums = [None; 3];
        for round in 0..8 {
            let order = if round % 2 == 0 { [0, 1, 2] } else { [2, 1, 0] };
            for index in order {
                let (elapsed_ns, checksum) = run(index, PASSES);
                assert_eq!(*checksums[index].get_or_insert(checksum), checksum);
                println!("delta_build quality={} case={} round={round} operations={} elapsed_ns={elapsed_ns} checksum={checksum} corpus_checksum={} zero_delta_channels={}", quality as u8, corpora[index].0, PASSES * corpora[index].1.len(), identities[index], zero_channels[index]);
            }
        }
    }
}

/// Full decode cost, including allocation, on a fixed prebuilt corpus.
///
/// Ignored screen harness for the `read_bit` follow-up. The encoded corpus
/// is built once with the accepted encoder outside timing and validated
/// against the bit-loop reference (roundtrip, consumed length, truncation
/// errors, checksums, operation counts) before any timing. Timing covers
/// only `apply_delta` with `black_box` inputs/outputs and a live checksum.
/// Expected decoded bytes come from the validated reference decoder, never
/// fabricated: encoder quantization must not be assumed away.
#[test]
#[ignore]
fn bench_apply_delta_corpus() {
    const ROUNDS: usize = 8;
    // ~20k decodes per round for clean/single-axis, ~3k for dense.
    const PASSES_CLEAN: usize = 625;
    const PASSES_DENSE: usize = 94;

    struct Entry {
        baseline: Vec<u8>,
        encoded: Vec<u8>,
        expected: Vec<u8>,
        consumed: usize,
    }
    fn fold_byte(checksum: u64, byte: u8) -> u64 {
        checksum.wrapping_mul(257).wrapping_add(u64::from(byte))
    }

    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let corpora = benchmark_corpora(quality);

        // Encode once outside timing; validate everything before timing.
        let mut encoded_corpora: Vec<(&str, Vec<Entry>)> = Vec::new();
        let mut corpus_checksums = Vec::new();
        let mut dirty_fields = Vec::new();
        let mut expected_totals = Vec::new();
        for (case, pairs) in &corpora {
            let mut entries = Vec::with_capacity(pairs.len());
            let mut corpus_checksum = 0u64;
            let mut dirty = 0usize;
            for (baseline, current) in pairs {
                let encoded = build_delta(baseline, current, quality).unwrap();
                let (decoded, consumed) = apply_delta(baseline, &encoded, quality).unwrap();
                let (ref_decoded, ref_consumed) =
                    apply_delta_reference(baseline, &encoded, quality).unwrap();
                assert_eq!(decoded, ref_decoded, "quality={quality:?} case={case}");
                assert_eq!(consumed, ref_consumed);
                assert_eq!(consumed, encoded.len());
                for byte in &encoded {
                    corpus_checksum = fold_byte(corpus_checksum, *byte);
                }
                dirty += encoded
                    .iter()
                    .take(DIRTY_MASK_BYTES)
                    .map(|b| b.count_ones() as usize)
                    .sum::<usize>();
                entries.push(Entry {
                    baseline: baseline.clone(),
                    encoded,
                    expected: decoded,
                    consumed,
                });
            }
            // Truncation errors on the first entry must match the reference
            // for every prefix; failure aborts via `?` so post-failure
            // advance is unobservable publicly.
            if let Some(first) = entries.first() {
                for end in 0..first.encoded.len() {
                    let optimized = apply_delta(&first.baseline, &first.encoded[..end], quality)
                        .unwrap_err()
                        .to_string();
                    let reference =
                        apply_delta_reference(&first.baseline, &first.encoded[..end], quality)
                            .unwrap_err()
                            .to_string();
                    assert_eq!(
                        optimized, reference,
                        "quality={quality:?} case={case} end={end}"
                    );
                }
            }
            // Expected live checksum over the same fold the timed loop uses.
            let passes = if *case == "dense" {
                PASSES_DENSE
            } else {
                PASSES_CLEAN
            };
            let mut expected = 0u64;
            for _ in 0..passes {
                for entry in &entries {
                    for byte in &entry.expected {
                        expected = fold_byte(expected, *byte);
                    }
                    expected = expected.wrapping_add(entry.consumed as u64);
                }
            }
            corpus_checksums.push(corpus_checksum);
            dirty_fields.push(dirty);
            expected_totals.push((passes, expected));
            encoded_corpora.push((*case, entries));
        }

        let run = |index: usize, pass_count: usize| {
            let entries = black_box(&encoded_corpora[index].1);
            let mut checksum = 0u64;
            let mut operations = 0usize;
            let started = Instant::now();
            for _ in 0..pass_count {
                for entry in black_box(entries) {
                    let (decoded, consumed) = black_box(
                        apply_delta(
                            black_box(&entry.baseline),
                            black_box(&entry.encoded),
                            quality,
                        )
                        .unwrap(),
                    );
                    for byte in black_box(decoded.iter()) {
                        checksum = fold_byte(checksum, *byte);
                    }
                    checksum = checksum.wrapping_add(black_box(consumed) as u64);
                    operations += 1;
                }
            }
            (started.elapsed().as_nanos(), checksum, operations)
        };
        for index in 0..3 {
            run(index, 8);
        }
        let mut checksums = [None; 3];
        for round in 0..ROUNDS {
            let order = if round % 2 == 0 { [0, 1, 2] } else { [2, 1, 0] };
            for index in order {
                let (passes, expected) = expected_totals[index];
                let (elapsed_ns, checksum, operations) = run(index, passes);
                assert_eq!(checksum, expected, "live checksum drift");
                assert_eq!(*checksums[index].get_or_insert(checksum), checksum);
                println!("delta_apply quality={} case={} round={round} operations={operations} elapsed_ns={elapsed_ns} checksum={checksum} corpus_checksum={} dirty_fields={} expected_checksum={expected}", quality as u8, encoded_corpora[index].0, corpus_checksums[index], dirty_fields[index]);
            }
        }
    }
}
