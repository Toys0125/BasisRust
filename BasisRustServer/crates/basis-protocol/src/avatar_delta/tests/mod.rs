use super::*;

mod benchmarks;
mod bits;
mod codec;

fn bit_loop_reference(payload: &[u8], channel: AvatarChannel) -> u32 {
    let mut value = 0u32;
    for bit_index in 0..channel.width {
        let bit = channel.bit_offset + bit_index;
        if ((payload[bit >> 3] >> (bit & 7)) & 1) != 0 {
            value |= 1u32 << bit_index;
        }
    }
    value
}

fn read_bits_reference(bytes: &[u8], start: usize, count: usize) -> u64 {
    let mut value = 0u64;
    for index in 0..count {
        let bit = start + index;
        if ((bytes[bit >> 3] >> (bit & 7)) & 1) != 0 {
            value |= 1u64 << index;
        }
    }
    value
}

fn write_bits_reference(bytes: &mut [u8], position: &mut usize, value: u64, count: usize) {
    for index in 0..count {
        let bit = *position + index;
        let mask = 1u8 << (bit & 7);
        if ((value >> index) & 1) != 0 {
            bytes[bit >> 3] |= mask;
        } else {
            bytes[bit >> 3] &= !mask;
        }
    }
    *position += count;
}

fn write_signed_eg_reference(bytes: &mut [u8], position: &mut usize, value: i32) {
    let zz = ((value << 1) ^ (value >> 31)) as u32;
    let m = zz + 1;
    let num_bits = (32 - m.leading_zeros()) as usize;
    if num_bits > 1 {
        write_bits_reference(bytes, position, 0, num_bits - 1);
    }
    write_bits_reference(bytes, position, 1, 1);
    for bit in (0..num_bits.saturating_sub(1)).rev() {
        write_bits_reference(bytes, position, u64::from((m >> bit) & 1), 1);
    }
}

fn replace_channel_reference(payload: &mut [u8], channel: AvatarChannel, value: u32) {
    for index in 0..channel.width {
        let bit = channel.bit_offset + index;
        let mask = 1u8 << (bit & 7);
        if ((value >> index) & 1) != 0 {
            payload[bit >> 3] |= mask;
        } else {
            payload[bit >> 3] &= !mask;
        }
    }
}

fn read_bits_reference_checked(
    bytes: &[u8],
    bit_position: &mut usize,
    end_bit: usize,
    count: usize,
) -> Result<u64> {
    if bit_position.saturating_add(count) > end_bit {
        bail!("truncated avatar delta bitstream");
    }
    let value = read_bits_reference(bytes, *bit_position, count);
    *bit_position += count;
    Ok(value)
}

fn read_signed_eg_reference(bytes: &[u8], bit_position: &mut usize, end_bit: usize) -> Result<i32> {
    let mut zeros = 0usize;
    loop {
        if *bit_position >= end_bit {
            bail!("truncated avatar delta Exp-Golomb code");
        }
        if read_bits_reference_checked(bytes, bit_position, end_bit, 1)? != 0 {
            break;
        }
        zeros += 1;
        if zeros > 32 {
            bail!("invalid avatar delta Exp-Golomb prefix");
        }
    }
    let mut m = 1u32;
    for _ in 0..zeros {
        m = (m << 1) | read_bits_reference_checked(bytes, bit_position, end_bit, 1)? as u32;
    }
    let zz = m.wrapping_sub(1);
    Ok(((zz >> 1) as i32) ^ -((zz & 1) as i32))
}

fn apply_delta_reference(
    baseline: &[u8],
    delta_and_trailing: &[u8],
    quality: BitQuality,
) -> Result<(Vec<u8>, usize)> {
    let layout = layout(quality);
    ensure!(
        baseline.len() >= layout.payload_bytes,
        "avatar delta baseline too small"
    );
    ensure!(
        delta_and_trailing.len() >= DIRTY_MASK_BYTES,
        "avatar delta missing dirty mask"
    );
    let mask = &delta_and_trailing[..DIRTY_MASK_BYTES];
    let mut output = baseline[..layout.payload_bytes].to_vec();
    let body_start_bit = DIRTY_MASK_BYTES * 8;
    let end_bit = delta_and_trailing.len() * 8;
    let mut bit_position = body_start_bit;
    for field in 0..FIELD_COUNT {
        if mask[field >> 3] & (1 << (field & 7)) == 0 {
            continue;
        }
        let raw_mode =
            read_bits_reference_checked(delta_and_trailing, &mut bit_position, end_bit, 1)? != 0;
        for channel in &layout.fields[field] {
            let value = if raw_mode || channel.kind == ChannelKind::Raw {
                read_bits_reference_checked(
                    delta_and_trailing,
                    &mut bit_position,
                    end_bit,
                    channel.width,
                )? as u32
            } else {
                let diff =
                    read_signed_eg_reference(delta_and_trailing, &mut bit_position, end_bit)?;
                let base = bit_loop_reference(baseline, *channel) as i32;
                ((base.wrapping_add(diff)) as u32) & channel.mask()
            };
            replace_channel_reference(&mut output, *channel, value);
        }
    }
    let consumed_bits = bit_position - body_start_bit;
    let body_len = DIRTY_MASK_BYTES + ((consumed_bits + 7) >> 3);
    ensure!(
        body_len <= delta_and_trailing.len(),
        "avatar delta body overrun"
    );
    Ok((output, body_len))
}

fn deterministic_payload(len: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect()
}
