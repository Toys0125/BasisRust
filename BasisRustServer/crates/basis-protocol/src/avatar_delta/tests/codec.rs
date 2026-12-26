use super::*;
use crate::avatar::read_position;

#[test]
fn public_decoder_matches_bit_loop_reference_for_all_qualities_and_truncations() {
    let seeds = [1, 0x1234_5678, 0xdead_beef];
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        for seed in seeds {
            let baseline = deterministic_payload(quality.payload_len(), seed);
            let mut current = baseline.clone();
            for (index, byte) in current.iter_mut().enumerate() {
                if (index.wrapping_mul(31).wrapping_add(seed as usize)) % 7 == 0 {
                    *byte ^= (seed.rotate_left((index & 31) as u32) as u8) | 1;
                }
            }
            let delta = build_delta(&baseline, &current, quality).unwrap();
            let mut with_trailing = delta.clone();
            with_trailing.extend_from_slice(&[0xa5, 0x5a, 0xc3]);
            assert_eq!(
                apply_delta(&baseline, &with_trailing, quality).unwrap(),
                apply_delta_reference(&baseline, &with_trailing, quality).unwrap(),
                "quality={quality:?} seed={seed:#x}",
            );

            // Every truncated prefix must preserve the same public failure result.
            for end in 0..delta.len() {
                let optimized = apply_delta(&baseline, &delta[..end], quality)
                    .unwrap_err()
                    .to_string();
                let reference = apply_delta_reference(&baseline, &delta[..end], quality)
                    .unwrap_err()
                    .to_string();
                assert_eq!(
                    optimized, reference,
                    "quality={quality:?} seed={seed:#x} end={end}"
                );
            }
        }
    }
}

#[test]
fn layouts_partition_current_payloads() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let layout = layout(quality);
        assert_eq!(layout.fields.len(), FIELD_COUNT);
        assert_eq!(layout.payload_bytes, quality.payload_len());
    }
}

#[test]
fn build_delta_rejects_truncated_payloads_before_channel_reads() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let payload = deterministic_payload(quality.payload_len(), 0x1234_5678);
        assert!(build_delta(&payload[..payload.len() - 1], &payload, quality).is_err());
        assert!(build_delta(&payload, &payload[..payload.len() - 1], quality).is_err());
    }
}

#[test]
fn simple_position_residual_delta_applies_exactly() {
    let baseline = vec![0u8; BitQuality::High.payload_len()];
    // Dirty field 0, residual mode. X moves +1 quantized step, Y/Z stay zero.
    // Bits after the 5-byte mask: mode=0, se(+1)=0,1,1, se(0)=1, se(0)=1.
    let delta = [1, 0, 0, 0, 0, 0x3c];
    let (full, consumed) = apply_delta(&baseline, &delta, BitQuality::High).unwrap();
    assert_eq!(consumed, delta.len());
    assert_eq!(read_position(&full), Some([0.001, 0.0, 0.0]));
}

#[test]
fn build_and_apply_round_trip_all_qualities() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let baseline = (0..quality.payload_len())
            .map(|i| (i.wrapping_mul(37) & 0xff) as u8)
            .collect::<Vec<_>>();
        let mut current = baseline.clone();
        for index in (0..current.len()).step_by(7) {
            current[index] ^= 0x5a;
        }
        let delta = build_delta(&baseline, &current, quality).unwrap();
        let (rebuilt, consumed) = apply_delta(&baseline, &delta, quality).unwrap();
        assert_eq!(consumed, delta.len());
        assert_eq!(rebuilt, current);
    }
}

#[test]
fn malformed_delta_is_rejected() {
    let baseline = vec![0u8; BitQuality::High.payload_len()];
    assert!(apply_delta(&baseline, &[1, 0, 0, 0, 0], BitQuality::High).is_err());
}

#[test]
fn wrap_signed_matches_fixed_width_ring() {
    assert_eq!(wrap_signed(255, 8), -1);
    assert_eq!(wrap_signed(-255, 8), 1);
    assert_eq!(wrap_signed(12, 8), 12);
}

#[test]
fn build_delta_clean_prefix_returns_exact_zero_mask_all_qualities() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let payload = deterministic_payload(quality.payload_len(), 0x1234_5678);
        assert_eq!(
            build_delta(&payload, &payload, quality).unwrap(),
            vec![0u8; DIRTY_MASK_BYTES]
        );
        // Distinct but byte-equal allocations take the same path.
        let current = payload.clone();
        assert_eq!(
            build_delta(&payload, &current, quality).unwrap(),
            vec![0u8; DIRTY_MASK_BYTES]
        );
        // All-zero payloads are clean at every quality.
        let zeros = vec![0u8; quality.payload_len()];
        assert_eq!(
            build_delta(&zeros, &zeros, quality).unwrap(),
            vec![0u8; DIRTY_MASK_BYTES]
        );
    }
}

#[test]
fn build_delta_clean_ignores_extra_tails() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let prefix_len = quality.payload_len();
        let mut baseline = deterministic_payload(prefix_len + 4, 0x51ab_3c10);
        let mut current = baseline.clone();
        // Mutations past the fixed prefix stay an exact clean mask.
        current[prefix_len] ^= 0xff;
        current[prefix_len + 3] = current[prefix_len + 3].wrapping_add(1);
        assert_eq!(
            build_delta(&baseline, &current, quality).unwrap(),
            vec![0u8; DIRTY_MASK_BYTES]
        );
        // Tails on the baseline side are ignored the same way.
        baseline[prefix_len + 1] ^= 0x01;
        assert_eq!(
            build_delta(&baseline, &current, quality).unwrap(),
            vec![0u8; DIRTY_MASK_BYTES]
        );
    }
}

#[test]
fn build_delta_clean_apply_reconstructs_prefix_and_consumes_mask_only() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let prefix_len = quality.payload_len();
        let baseline = deterministic_payload(prefix_len, 0xdead_beef);
        let current = baseline.clone();
        let delta = build_delta(&baseline, &current, quality).unwrap();
        assert_eq!(delta.len(), DIRTY_MASK_BYTES);
        // Trailing AdditionalAvatarData after the mask-only body is left
        // to the caller.
        let mut with_trailing = delta.clone();
        with_trailing.extend_from_slice(&[0xa5, 0x5a, 0xc3]);
        let (rebuilt, consumed) = apply_delta(&baseline, &with_trailing, quality).unwrap();
        assert_eq!(consumed, DIRTY_MASK_BYTES);
        assert_eq!(rebuilt, baseline);

        let mut output = vec![0x5a; prefix_len + 3];
        let consumed = apply_delta_into(&baseline, &with_trailing, quality, &mut output).unwrap();
        assert_eq!(consumed, DIRTY_MASK_BYTES);
        assert_eq!(&output[..prefix_len], &baseline);
        assert_eq!(&output[prefix_len..], &[0x5a; 3]);
        assert!(
            apply_delta_into(&baseline, &delta, quality, &mut output[..prefix_len - 1]).is_err()
        );
        assert!(
            apply_delta_into(&baseline[..prefix_len - 1], &delta, quality, &mut output).is_err()
        );
        assert!(apply_delta_into(
            &baseline,
            &delta[..DIRTY_MASK_BYTES - 1],
            quality,
            &mut output
        )
        .is_err());
    }
}

#[test]
fn build_delta_dirty_prefix_with_unequal_tails_falls_through() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let prefix_len = quality.payload_len();
        let baseline = deterministic_payload(prefix_len + 2, 0x1234_5678);
        let mut current = baseline.clone();
        current[0] ^= 0x01;
        current[prefix_len] ^= 0xff;
        current[prefix_len + 1] = current[prefix_len + 1].wrapping_add(7);
        let delta = build_delta(&baseline, &current, quality).unwrap();
        assert_ne!(delta, vec![0u8; DIRTY_MASK_BYTES]);
        let (rebuilt, consumed) = apply_delta(&baseline, &delta, quality).unwrap();
        assert_eq!(consumed, delta.len());
        assert_eq!(rebuilt, current[..prefix_len].to_vec());
    }
}

#[test]
fn build_delta_length_errors_keep_message_and_order() {
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let full = deterministic_payload(quality.payload_len(), 0x1234_5678);
        let short = &full[..full.len() - 1];
        assert_eq!(
            build_delta(short, &full, quality).unwrap_err().to_string(),
            "avatar delta baseline too small"
        );
        assert_eq!(
            build_delta(&full, short, quality).unwrap_err().to_string(),
            "avatar delta current payload too small"
        );
        // Both truncated: the baseline guard still fires first.
        assert_eq!(
            build_delta(short, short, quality).unwrap_err().to_string(),
            "avatar delta baseline too small"
        );
        // Empty inputs hit the baseline guard first at every quality.
        assert_eq!(
            build_delta(&[], &[], quality).unwrap_err().to_string(),
            "avatar delta baseline too small"
        );
    }
}

#[test]
fn build_delta_single_bit_flips_cover_every_prefix_bit() {
    // Differential for the fast path's premise: every fixed-prefix bit is
    // semantically covered, so any byte-unequal prefix falls through to a
    // dirty encoding that still round-trips. A bit that produced a clean
    // mask here would be padding/dead; the fall-through keeps even that
    // case as correct as the original path, and this test pins the
    // current full-coverage layout.
    for quality in [
        BitQuality::VeryLow,
        BitQuality::Low,
        BitQuality::Medium,
        BitQuality::High,
    ] {
        let prefix_len = quality.payload_len();
        let baseline = deterministic_payload(prefix_len, 0x9e37_79b9);
        for bit in 0..prefix_len * 8 {
            let mut current = baseline.clone();
            current[bit >> 3] ^= 1u8 << (bit & 7);
            let delta = build_delta(&baseline, &current, quality).unwrap();
            assert_ne!(
                delta,
                vec![0u8; DIRTY_MASK_BYTES],
                "quality={quality:?} bit={bit}"
            );
            let (rebuilt, consumed) = apply_delta(&baseline, &delta, quality).unwrap();
            assert_eq!(consumed, delta.len());
            assert_eq!(rebuilt, current);
        }
    }
}
