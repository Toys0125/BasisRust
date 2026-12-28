use super::*;

fn reference_read_bits(
    source: &[u8],
    base_byte_offset: usize,
    bit_pos: usize,
    bit_count: usize,
) -> u64 {
    let absolute = (base_byte_offset << 3) + bit_pos;
    let mut result = 0u64;
    for index in 0..bit_count {
        let bit = absolute + index;
        if source[bit >> 3] & (1 << (bit & 7)) != 0 {
            result |= 1u64 << index;
        }
    }
    result
}

fn reference_write_bits(
    destination: &mut [u8],
    base_byte_offset: usize,
    bit_pos: usize,
    value: u64,
    bit_count: usize,
) {
    let absolute = (base_byte_offset << 3) + bit_pos;
    for index in 0..bit_count {
        if value & (1u64 << index) != 0 {
            let bit = absolute + index;
            destination[bit >> 3] |= 1 << (bit & 7);
        }
    }
}

fn deterministic_bytes(len: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect()
}

fn reference_repack_high_to_lower(high: &[u8], target: BitQuality) -> Vec<u8> {
    let mut output = vec![0; target.payload_len()];
    output[..WRITE_POSITION].copy_from_slice(&high[..WRITE_POSITION]);
    let high_offsets = rotation_field_offsets(BitQuality::High);
    let target_offsets = rotation_field_offsets(target);
    let target_bpc = bpc_table(target);

    for slot in 0..WIRE_BONE_SLOT_COUNT {
        let src_bit = high_offsets[slot];
        let dst_bit = target_offsets[slot];
        match BONE_DOF[slot] {
            3 => {
                let src_bpc = BPC_HIGH[slot] as usize;
                let dst_bpc = target_bpc[slot] as usize;
                let raw = reference_read_bits(high, WRITE_POSITION, src_bit, 2 + 3 * src_bpc);
                let index = raw & 3;
                let src_mask = (1u64 << src_bpc) - 1;
                let qa = (raw >> 2) & src_mask;
                let qb = (raw >> (2 + src_bpc)) & src_mask;
                let qc = (raw >> (2 + 2 * src_bpc)) & src_mask;
                let packed = index
                    | (rescale_quant(qa, src_bpc, dst_bpc) << 2)
                    | (rescale_quant(qb, src_bpc, dst_bpc) << (2 + dst_bpc))
                    | (rescale_quant(qc, src_bpc, dst_bpc) << (2 + 2 * dst_bpc));
                reference_write_bits(
                    &mut output,
                    WRITE_POSITION,
                    dst_bit,
                    packed,
                    2 + 3 * dst_bpc,
                );
            }
            2 => {
                let src_hinge = HINGE_BITS[BitQuality::High.index()] as usize;
                let src_twist = TWIST_BITS[BitQuality::High.index()] as usize;
                let dst_hinge = HINGE_BITS[target.index()] as usize;
                let dst_twist = TWIST_BITS[target.index()] as usize;
                let hinge = reference_read_bits(high, WRITE_POSITION, src_bit, src_hinge);
                let twist =
                    reference_read_bits(high, WRITE_POSITION, src_bit + src_hinge, src_twist);
                let packed = rescale_quant(hinge, src_hinge, dst_hinge)
                    | (rescale_quant(twist, src_twist, dst_twist) << dst_hinge);
                reference_write_bits(
                    &mut output,
                    WRITE_POSITION,
                    dst_bit,
                    packed,
                    dst_hinge + dst_twist,
                );
            }
            _ => {
                let src_bits = SINGLE_BITS[BitQuality::High.index()] as usize;
                let dst_bits = SINGLE_BITS[target.index()] as usize;
                let value = reference_read_bits(high, WRITE_POSITION, src_bit, src_bits);
                reference_write_bits(
                    &mut output,
                    WRITE_POSITION,
                    dst_bit,
                    rescale_quant(value, src_bits, dst_bits),
                    dst_bits,
                );
            }
        }
    }

    let src_curl = CURL_BITS[BitQuality::High.index()] as usize;
    let src_splay = SPLAY_BITS[BitQuality::High.index()] as usize;
    let dst_curl = CURL_BITS[target.index()] as usize;
    let dst_splay = SPLAY_BITS[target.index()] as usize;
    for finger in 0..FINGER_CHANNEL_COUNT {
        let field = WIRE_BONE_SLOT_COUNT + finger;
        let src_bit = high_offsets[field];
        let curl = reference_read_bits(high, WRITE_POSITION, src_bit, src_curl);
        let splay = reference_read_bits(high, WRITE_POSITION, src_bit + src_curl, src_splay);
        let packed = rescale_quant(curl, src_curl, dst_curl)
            | (rescale_quant(splay, src_splay, dst_splay) << dst_curl);
        reference_write_bits(
            &mut output,
            WRITE_POSITION,
            target_offsets[field],
            packed,
            dst_curl + dst_splay,
        );
    }

    let src_tail = WRITE_POSITION + BitQuality::High.rotation_len();
    let dst_tail = WRITE_POSITION + target.rotation_len();
    output[dst_tail..dst_tail + TAIL_BYTES].copy_from_slice(&high[src_tail..src_tail + TAIL_BYTES]);
    output
}

#[test]
fn word_bit_accessors_match_reference_for_supported_widths_and_offsets() {
    let seeds = [0, 0x1234_5678, 0xdead_beef, u32::MAX];
    for len in [6, 8, 19, BitQuality::High.payload_len()] {
        let patterns = [
            vec![0; len],
            vec![u8::MAX; len],
            (0..len)
                .map(|i| if i % 2 == 0 { 0x55 } else { 0xaa })
                .collect(),
            deterministic_bytes(len, seeds[len % seeds.len()]),
        ];
        let max_bit = len * 8;
        for width in 1..=38 {
            for bit_pos in 0..=max_bit - width {
                for base_byte_offset in [0, if len > 9 { 9 } else { 0 }] {
                    if base_byte_offset * 8 + bit_pos + width > max_bit {
                        continue;
                    }
                    for source in &patterns {
                        assert_eq!(
                            read_bits(source, base_byte_offset, bit_pos, width),
                            reference_read_bits(source, base_byte_offset, bit_pos, width),
                            "read offset={bit_pos} base={base_byte_offset} width={width} len={len}",
                        );
                    }

                    let width_mask = (1u64 << width) - 1;
                    for value in [0, width_mask, u64::MAX, 0xaaaa_aaaa_aaaa_aaaa & width_mask] {
                        for initial in &patterns {
                            let mut actual = initial.clone();
                            let mut expected = initial.clone();
                            write_bits(&mut actual, base_byte_offset, bit_pos, value, width);
                            reference_write_bits(
                                &mut expected,
                                base_byte_offset,
                                bit_pos,
                                value,
                                width,
                            );
                            assert_eq!(actual, expected);
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn repack_high_to_lower_matches_bit_loop_for_extreme_and_random_payloads() {
    let len = BitQuality::High.payload_len();
    let patterns = [
        vec![0; len],
        vec![u8::MAX; len],
        (0..len)
            .map(|i| if i % 2 == 0 { 0x55 } else { 0xaa })
            .collect(),
        deterministic_bytes(len, 0x1234_5678),
        deterministic_bytes(len, 0xdead_beef),
    ];
    for target in [BitQuality::Medium, BitQuality::Low, BitQuality::VeryLow] {
        for high in &patterns {
            assert_eq!(
                repack_high_to_lower(high, target).unwrap(),
                reference_repack_high_to_lower(high, target),
                "target={target:?}",
            );
        }
    }
}

#[test]
fn word_bit_writes_match_reference_when_packed_ranges_overlap() {
    let operations = [
        (3, 0x002a_5a35_5aa5_u64, 38),
        (32, 0xdead_beef, 32),
        (61, 0x7fff_ffff, 31),
    ];
    for initial in [
        vec![0; BitQuality::High.payload_len()],
        vec![u8::MAX; BitQuality::High.payload_len()],
        deterministic_bytes(BitQuality::High.payload_len(), 0x1357_9bdf),
    ] {
        let mut actual = initial.clone();
        let mut expected = initial;
        for (offset, value, width) in operations {
            write_bits(&mut actual, 0, offset, value, width);
            reference_write_bits(&mut expected, 0, offset, value, width);
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn word_bit_accessors_fall_back_when_an_unaligned_window_exceeds_u64() {
    let source = deterministic_bytes(16, 0x2468_ace0);
    for (bit_pos, width) in [(0, 64), (1, 64), (7, 58)] {
        assert_eq!(
            read_bits(&source, 0, bit_pos, width),
            reference_read_bits(&source, 0, bit_pos, width),
        );
        let mut actual = source.clone();
        let mut expected = source.clone();
        let value = 0xdead_beef_cafe_babe;
        write_bits(&mut actual, 0, bit_pos, value, width);
        reference_write_bits(&mut expected, 0, bit_pos, value, width);
        assert_eq!(actual, expected);
    }
}

#[test]
fn zero_width_bit_accessors_preserve_end_of_buffer_behavior() {
    let source = deterministic_bytes(4, 0x1020_3040);
    assert_eq!(read_bits(&source, 0, source.len() * 8, 0), 0);
    assert_eq!(read_bits(&source, 0, source.len() * 8 - 1, 0), 0);

    let mut actual = source.clone();
    write_bits(&mut actual, 0, source.len() * 8, u64::MAX, 0);
    assert_eq!(actual, source);
    write_bits(&mut actual, 0, source.len() * 8 - 1, u64::MAX, 0);
    assert_eq!(actual, source);
}

#[test]
fn repack_input_and_output_errors_are_unchanged() {
    let high = vec![0; BitQuality::High.payload_len()];
    let mut too_small = vec![0; BitQuality::Low.payload_len() - 1];
    assert!(repack_high_to_lower(&high, BitQuality::High).is_err());
    assert!(
        repack_high_to_lower_into(&high[..high.len() - 1], BitQuality::Low, &mut too_small)
            .is_err()
    );
    let short_output_len = too_small.len() - 1;
    assert!(
        repack_high_to_lower_into(&high, BitQuality::Low, &mut too_small[..short_output_len],)
            .is_err()
    );
}

#[test]
fn quality_sizes_match_basis_v54_constants() {
    assert_eq!(BitQuality::VeryLow.payload_len(), 74);
    assert_eq!(BitQuality::Low.payload_len(), 83);
    assert_eq!(BitQuality::Medium.payload_len(), 97);
    assert_eq!(BitQuality::High.payload_len(), 159);
    assert_eq!(WRITE_POSITION, 9);
    assert_eq!(WRITE_HIPS_DELTA, 5);
    assert_eq!(TAIL_BYTES, 21);
}

#[test]
fn neutral_rotation_region_encodes_midpoints_not_zero_bits() {
    let mut payload = vec![0u8; BitQuality::High.payload_len()];
    write_neutral_rotation_region(&mut payload, BitQuality::High).unwrap();

    let offsets = rotation_field_offsets(BitQuality::High);
    let rot_base = WRITE_POSITION;

    // 3-DOF identity: drop W (index 3), with all stored XYZ components at the signed midpoint.
    let bits = BPC_HIGH[0] as usize;
    let packed = read_bits(&payload, rot_base, offsets[0], 2 + 3 * bits);
    let mask = (1u64 << bits) - 1;
    assert_eq!(packed & 3, 3);
    assert_eq!((packed >> 2) & mask, 1u64 << (bits - 1));
    assert_eq!((packed >> (2 + bits)) & mask, 1u64 << (bits - 1));
    assert_eq!((packed >> (2 + 2 * bits)) & mask, 1u64 << (bits - 1));

    // Restricted and finger fields also encode zero at their signed midpoint, never as all-zero bits.
    let hinge_bits = HINGE_BITS[BitQuality::High.index()] as usize;
    let twist_bits = TWIST_BITS[BitQuality::High.index()] as usize;
    let restricted = read_bits(&payload, rot_base, offsets[9], hinge_bits + twist_bits);
    assert_eq!(
        restricted & ((1u64 << hinge_bits) - 1),
        1u64 << (hinge_bits - 1)
    );
    assert_eq!(restricted >> hinge_bits, 1u64 << (twist_bits - 1));

    let curl_bits = CURL_BITS[BitQuality::High.index()] as usize;
    let splay_bits = SPLAY_BITS[BitQuality::High.index()] as usize;
    let finger = read_bits(
        &payload,
        rot_base,
        offsets[WIRE_BONE_SLOT_COUNT],
        curl_bits + splay_bits,
    );
    assert_eq!(finger & ((1u64 << curl_bits) - 1), 1u64 << (curl_bits - 1));
    assert_eq!(finger >> curl_bits, 1u64 << (splay_bits - 1));
}

#[test]
fn v54_repack_sizes_and_shared_fields_match_current_layout() {
    let mut high = (0..BitQuality::High.payload_len())
        .map(|i| i as u8)
        .collect::<Vec<_>>();
    // Keep rotation bytes deterministic but valid as arbitrary bit fields; the repacker is a
    // pure quantized-field transform and does not require semantic quaternion validity.
    for target in [BitQuality::Medium, BitQuality::Low, BitQuality::VeryLow] {
        let repacked = repack_high_to_lower(&high, target).unwrap();
        assert_eq!(repacked.len(), target.payload_len());
        assert_eq!(&repacked[..WRITE_POSITION], &high[..WRITE_POSITION]);
        let high_tail = WRITE_POSITION + BitQuality::High.rotation_len();
        let lower_tail = WRITE_POSITION + target.rotation_len();
        assert_eq!(
            &repacked[lower_tail..lower_tail + TAIL_BYTES],
            &high[high_tail..high_tail + TAIL_BYTES]
        );
    }
    high.fill(0xff);
    assert!(repack_high_to_lower(&high, BitQuality::High).is_err());
}

#[test]
fn quality_indices_only_accept_the_four_wire_values() {
    for (index, quality) in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(BitQuality::from_index(index as u8), Some(quality));
        assert_eq!(quality.index(), index);
    }
    for index in 4..=u8::MAX {
        assert_eq!(BitQuality::from_index(index), None);
    }
}

#[test]
fn int24_position_decodes_millimeters() {
    let expected = [0xe8, 0x03, 0x00, 0x18, 0xfc, 0xff, 0x00, 0x00, 0x00];
    let mut payload = [0x5a; WRITE_POSITION + 4];
    write_position(&mut payload, [1.0, -1.0, 0.0]).unwrap();
    assert_eq!(&payload[..WRITE_POSITION], &expected);
    assert_eq!(&payload[WRITE_POSITION..], &[0x5a; 4]);
    assert_eq!(read_position(&payload), Some([1.0, -1.0, 0.0]));

    for len in 0..WRITE_POSITION {
        let mut short = [0xa5; WRITE_POSITION];
        assert!(write_position(&mut short[..len], [2.0; 3]).is_err());
        assert_eq!(short, [0xa5; WRITE_POSITION]);
        assert_eq!(read_position(&short[..len]), None);
    }
}

#[test]
fn int24_position_preserves_client_rounding_and_symmetric_saturation() {
    let mut payload = [0; WRITE_POSITION];
    write_position(&mut payload, [0.0005, -0.0005, 0.0004]).unwrap();
    assert_eq!(payload, [1, 0, 0, 0xff, 0xff, 0xff, 0, 0, 0]);
    for magnitude in [8_389.0, f32::MAX, f32::INFINITY] {
        write_position(&mut payload, [magnitude, -magnitude, f32::NAN]).unwrap();
        assert_eq!(payload, [0xff, 0xff, 0x7f, 1, 0, 0x80, 0, 0, 0]);
    }
}
