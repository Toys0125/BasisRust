use super::*;

#[test]
fn residual_writer_matches_bit_loop_at_boundaries_and_preserves_neighbors() {
    for start in 0usize..16 {
        for count in 0usize..=64 {
            for value in [0, u64::MAX, 0xaaaa_5555_1234_5678, 0x735a_0f1e_9a63_142b] {
                for extra in [0, 3] {
                    let mut actual = deterministic_payload((start + count).div_ceil(8) + extra, 73);
                    let mut expected = actual.clone();
                    let mut position = start;
                    write_bits_reference(&mut expected, &mut position, value, count);
                    let actual_position = {
                        let mut writer = ResidualBitWriter::new(&mut actual, start);
                        writer.write_bits(value, count);
                        writer.bit_position
                    };
                    assert_eq!(actual_position, position);
                    assert_eq!(
                        actual, expected,
                        "start={start} count={count} value={value}"
                    );
                }
            }
        }
    }
}

#[test]
fn exp_golomb_writer_matches_legacy_codes_and_concatenated_streams() {
    let mut values = vec![0, -1, 1, i32::MAX, -i32::MAX];
    for width in 1..=24 {
        let sign = 1i32 << (width - 1);
        values.extend([-sign, -sign + 1, sign - 1, sign / 3, -(sign / 3)]);
    }
    for start in 0usize..8 {
        for &value in &values {
            let m = (((value << 1) ^ (value >> 31)) as u32) + 1;
            let count = 2 * (32 - m.leading_zeros()) as usize - 1;
            let mut actual = vec![0xa5; (start + count).div_ceil(8)];
            let mut expected = actual.clone();
            let mut position = start;
            write_signed_eg_reference(&mut expected, &mut position, value);
            let actual_position = {
                let mut writer = ResidualBitWriter::new(&mut actual, start);
                writer.write_signed_eg(value);
                writer.bit_position
            };
            assert_eq!(actual_position, position);
            assert_eq!(actual, expected, "start={start} value={value}");
        }
        let mut actual = vec![0xff; 1024];
        let mut expected = actual.clone();
        let mut position = start;
        let actual_position = {
            let mut writer = ResidualBitWriter::new(&mut actual, start);
            for &value in &values {
                writer.write_signed_eg(value);
                write_signed_eg_reference(&mut expected, &mut position, value);
                writer.write_bits(0x735a, 13);
                write_bits_reference(&mut expected, &mut position, 0x735a, 13);
            }
            let pad = (8 - (position & 7)) & 7;
            writer.write_bits(0, pad);
            write_bits_reference(&mut expected, &mut position, 0, pad);
            writer.bit_position
        };
        assert_eq!(actual_position, position);
        assert_eq!(actual, expected);
    }
}

#[test]
fn residual_word_reads_match_bit_loop_at_all_widths_and_boundaries() {
    let seeds = [0, 1, 0x1234_5678, 0xdead_beef, u32::MAX];
    for byte_len in [1usize, 8, 19] {
        let bit_len = byte_len * 8;
        let payloads = seeds.map(|seed| deterministic_payload(byte_len, seed));
        for count in 0..=64 {
            if count > bit_len {
                continue;
            }
            for start in 0..=bit_len - count {
                for bytes in &payloads {
                    let mut reader = ResidualBitReader::new(bytes, start, bit_len);
                    assert_eq!(
                        reader.read_bits(count).unwrap(),
                        read_bits_reference(bytes, start, count),
                        "start={start} count={count} bytes={byte_len}",
                    );
                    assert_eq!(reader.bit_position, start + count);
                }
            }
        }
    }

    // A short logical end and a short backing slice both fail without advancing;
    // zero-width reads preserve their old no-op behavior at the end boundary.
    let bytes = [0xff, 0x5a];
    let mut reader = ResidualBitReader::new(&bytes, 7, 8);
    assert!(reader.read_bits(2).is_err());
    assert_eq!(reader.bit_position, 7);
    assert_eq!(reader.read_bits(0).unwrap(), 0);
    assert_eq!(reader.bit_position, 7);
    let mut reader = ResidualBitReader::new(&bytes[..1], 7, 16);
    assert!(reader.read_bits(2).is_err());
    assert_eq!(reader.bit_position, 7);

    // A full-width value at a non-byte boundary needs a ninth byte.
    // A declared length alone cannot make that final byte available.
    for shift in 1..8 {
        let mut reader = ResidualBitReader::new(&[0xff; 8], shift, shift + 64);
        assert_eq!(
            reader.read_bits(64).unwrap_err().to_string(),
            "truncated avatar delta bitstream"
        );
        assert_eq!(reader.bit_position, shift);
    }
    let mut reader = ResidualBitReader::new(&[], usize::MAX, usize::MAX);
    assert_eq!(reader.read_bits(0).unwrap(), 0);
    assert_eq!(reader.bit_position, usize::MAX);
}

#[test]
fn channel_window_writes_match_bit_loop_and_preserve_neighbors() {
    let seeds = [0, 1, 0x1234_5678, 0xdead_beef, u32::MAX];
    for byte_len in [1usize, 8, 19] {
        let bit_len = byte_len * 8;
        let payloads = seeds.map(|seed| deterministic_payload(byte_len, seed));
        for width in 0..=32 {
            if width > bit_len {
                continue;
            }
            for bit_offset in 0..=bit_len - width {
                let channel = AvatarChannel {
                    bit_offset,
                    width,
                    kind: ChannelKind::Raw,
                };
                for (seed_index, payload) in payloads.iter().enumerate() {
                    for value in [
                        0,
                        u32::MAX,
                        0xaaaa_5555,
                        (seed_index as u32).wrapping_mul(7919),
                    ] {
                        let mut expected = payload.clone();
                        let mut actual = payload.clone();
                        replace_channel_reference(&mut expected, channel, value);
                        replace_channel(&mut actual, channel, value);
                        assert_eq!(actual, expected, "offset={bit_offset} width={width}");
                    }
                }
            }
        }
    }

    let mut payload = [0x5a];
    replace_channel(
        &mut payload,
        AvatarChannel {
            bit_offset: usize::MAX,
            width: 0,
            kind: ChannelKind::Raw,
        },
        u32::MAX,
    );
    assert_eq!(payload, [0x5a]);
}

#[test]
fn word_channel_read_matches_bit_loop_for_layouts_and_all_widths() {
    let qualities = [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ];
    let seeds = [0, 1, 0x1234_5678, 0xdead_beef, u32::MAX];

    // Exercise every channel in every protocol layout using different deterministic bytes.
    for quality in qualities {
        let layout = layout(quality);
        let payloads = seeds.map(|seed| deterministic_payload(layout.payload_bytes, seed));
        for (field_index, field) in layout.fields.iter().enumerate() {
            for (channel_index, channel) in field.iter().copied().enumerate() {
                assert!((1..=32).contains(&channel.width));
                assert!(channel.bit_offset + channel.width <= layout.payload_bytes * 8);
                for payload in &payloads {
                    assert_eq!(
                        read_channel(payload, channel),
                        bit_loop_reference(payload, channel),
                        "quality={quality:?} field={field_index} channel={channel_index} offset={} width={}",
                        channel.bit_offset,
                        channel.width,
                    );
                }
            }
        }
    }

    // Cover each supported width at every possible offset in differently sized buffers,
    // including ranges that end at the final bit and ranges crossing up to five bytes.
    for width in 1usize..=32 {
        for byte_len in [width.div_ceil(8), 8, 19] {
            let bit_len = byte_len * 8;
            if width > bit_len {
                continue;
            }
            let payloads = seeds.map(|seed| deterministic_payload(byte_len, seed));
            for bit_offset in 0..=(bit_len - width) {
                let channel = AvatarChannel {
                    bit_offset,
                    width,
                    kind: ChannelKind::Raw,
                };
                for payload in &payloads {
                    assert_eq!(
                        read_channel(payload, channel),
                        bit_loop_reference(payload, channel),
                        "offset={bit_offset} width={width} bytes={byte_len}",
                    );
                }
            }
        }
    }
}

#[test]
fn residual_read_bit_matches_checked_single_bit_semantics() {
    // Value + advance at representative positions, including byte
    // boundaries and the last bit before end_bit.
    let bytes = [0b1010_0101, 0b0111_1000];
    for start in 0..16 {
        let mut reader = ResidualBitReader::new(&bytes, start, 16);
        assert_eq!(
            reader.read_bit().unwrap(),
            read_bits_reference(&bytes, start, 1) as u32,
            "start={start}",
        );
        assert_eq!(reader.bit_position, start + 1);
    }

    // Every failure keeps the exact read_bits(1) error string and leaves
    // bit_position unadvanced.
    let failures: Vec<(&[u8], usize, usize)> = vec![
        (&bytes, 16, 16),                 // pos == end_bit
        (&bytes, 15, 15),                 // pos + 1 > end_bit
        (&bytes[..1], 8, 16),             // end_bit passes, backing byte missing
        (&bytes, 16, usize::MAX),         // end_bit huge, slice short
        (&bytes, usize::MAX, usize::MAX), // saturating_add must not overflow
    ];
    for (slice, start, end) in failures {
        let mut reader = ResidualBitReader::new(slice, start, end);
        assert_eq!(
            reader.read_bit().unwrap_err().to_string(),
            "truncated avatar delta bitstream",
            "start={start} end={end}",
        );
        assert_eq!(reader.bit_position, start);
        // Same state through the general reader fails identically.
        let mut general = ResidualBitReader::new(slice, start, end);
        let general_err = general.read_bits(1).unwrap_err().to_string();
        assert_eq!(general_err, "truncated avatar delta bitstream");
        assert_eq!(general.bit_position, start);
    }

    // read_signed_eg truncation strings are unchanged by the specialization.
    let mut reader = ResidualBitReader::new(&[0x00], 8, 8);
    assert_eq!(
        reader.read_signed_eg().unwrap_err().to_string(),
        "truncated avatar delta Exp-Golomb code",
    );
    let zeros = [0x00; 5];
    let mut reader = ResidualBitReader::new(&zeros, 0, 40);
    assert_eq!(
        reader.read_signed_eg().unwrap_err().to_string(),
        "invalid avatar delta Exp-Golomb prefix",
    );
}
