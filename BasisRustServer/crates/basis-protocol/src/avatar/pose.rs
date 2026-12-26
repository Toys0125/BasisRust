use anyhow::Result;

use crate::wire::u8_enum;

u8_enum! {
    BitQuality {
        VeryLow = 0,
        Low = 1,
        Medium = 2,
        High = 3,
    }
}

impl BitQuality {
    /// Decode the quality index sent with an avatar payload.
    #[inline]
    pub fn from_index(index: u8) -> Option<Self> {
        Self::try_from(index).ok()
    }

    pub(crate) const fn index(self) -> usize {
        self as usize
    }

    pub fn payload_len(self) -> usize {
        match self {
            Self::VeryLow => 74,
            Self::Low => 83,
            Self::Medium => 97,
            Self::High => 159,
        }
    }

    pub fn rotation_len(self) -> usize {
        match self {
            Self::VeryLow => 44,
            Self::Low => 53,
            Self::Medium => 67,
            Self::High => 94,
        }
    }
}

pub const FLOAT_SIZE: usize = 4;
pub const USHORT_SIZE: usize = 2;
pub const VECTOR3_SIZE: usize = 12;

pub const WRITE_POSITION: usize = 9;
pub const WRITE_SCALE: usize = 2;
pub const WRITE_ROTATION: usize = 7;
pub const WRITE_HIPS_DELTA: usize = 5;
pub const WRITE_HIPS_ROTATION: usize = 7;
pub const TAIL_BYTES: usize = WRITE_SCALE + WRITE_ROTATION + WRITE_HIPS_DELTA + WRITE_HIPS_ROTATION;
pub const WIRE_BONE_SLOT_COUNT: usize = 21;
pub const FINGER_CHANNEL_COUNT: usize = 10;
pub const ROTATION_FIELD_COUNT: usize = WIRE_BONE_SLOT_COUNT + FINGER_CHANNEL_COUNT;
pub const END_EFFECTOR_BLOCK_BYTES: usize = 35;

pub(crate) const BONE_DOF: [u8; WIRE_BONE_SLOT_COUNT] = [
    3, 3, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1,
];

const BPC_HIGH: [u8; WIRE_BONE_SLOT_COUNT] = [
    12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 12, 5, 5,
];
const BPC_MEDIUM: [u8; WIRE_BONE_SLOT_COUNT] = [
    8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8, 6, 6, 3, 3,
];
const BPC_LOW: [u8; WIRE_BONE_SLOT_COUNT] = [
    6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 6, 5, 5, 3, 3,
];
const BPC_VERY_LOW: [u8; WIRE_BONE_SLOT_COUNT] = [
    5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 4, 4, 2, 2,
];

pub(crate) const HINGE_BITS: [u8; 4] = [6, 7, 9, 13];
pub(crate) const TWIST_BITS: [u8; 4] = [5, 6, 8, 12];
pub(crate) const SINGLE_BITS: [u8; 4] = [4, 4, 5, 7];
pub(crate) const CURL_BITS: [u8; 4] = [5, 6, 7, 8];
pub(crate) const SPLAY_BITS: [u8; 4] = [3, 4, 5, 6];

pub fn write_neutral_rotation_region(payload: &mut [u8], quality: BitQuality) -> Result<()> {
    anyhow::ensure!(
        payload.len() >= quality.payload_len(),
        "avatar payload too small for {:?}",
        quality
    );

    let offsets = rotation_field_offsets(quality);
    let bpc = bpc_table(quality);
    let rot_base = WRITE_POSITION;
    payload[rot_base..rot_base + quality.rotation_len()].fill(0);

    for slot in 0..WIRE_BONE_SLOT_COUNT {
        let bit = offsets[slot];
        let packed = match BONE_DOF[slot] {
            3 => {
                let bits = bpc[slot] as usize;
                let midpoint = 1u64 << (bits - 1);
                3u64 | (midpoint << 2) | (midpoint << (2 + bits)) | (midpoint << (2 + 2 * bits))
            }
            2 => {
                let hinge_bits = HINGE_BITS[quality.index()] as usize;
                let twist_bits = TWIST_BITS[quality.index()] as usize;
                let hinge_mid = 1u64 << (hinge_bits - 1);
                let twist_mid = 1u64 << (twist_bits - 1);
                hinge_mid | (twist_mid << hinge_bits)
            }
            _ => {
                let bits = SINGLE_BITS[quality.index()] as usize;
                1u64 << (bits - 1)
            }
        };
        write_bits(
            payload,
            rot_base,
            bit,
            packed,
            bone_field_width(quality, slot),
        );
    }

    let curl_bits = CURL_BITS[quality.index()] as usize;
    let splay_bits = SPLAY_BITS[quality.index()] as usize;
    let curl_mid = 1u64 << (curl_bits - 1);
    let splay_mid = 1u64 << (splay_bits - 1);
    let finger_packed = curl_mid | (splay_mid << curl_bits);
    let finger_width = curl_bits + splay_bits;
    for finger in 0..FINGER_CHANNEL_COUNT {
        write_bits(
            payload,
            rot_base,
            offsets[WIRE_BONE_SLOT_COUNT + finger],
            finger_packed,
            finger_width,
        );
    }

    Ok(())
}

/// Write the three little-endian signed 24-bit millimetre coordinates at
/// the start of a pose, leaving the rest of the payload unchanged.
#[inline]
pub fn write_position(payload: &mut [u8], position: [f32; 3]) -> Result<()> {
    anyhow::ensure!(
        payload.len() >= WRITE_POSITION,
        "avatar position buffer too small"
    );
    // The client uses symmetric limits. Rust's float-to-integer cast maps
    // NaN to zero and saturates on overflow before the narrower clamp.
    const LIMIT: i32 = (1 << 23) - 1;
    for (axis, meters) in payload[..WRITE_POSITION].chunks_exact_mut(3).zip(position) {
        let mm = ((meters * 1000.0).round() as i32).clamp(-LIMIT, LIMIT);
        axis.copy_from_slice(&mm.to_le_bytes()[..3]);
    }
    Ok(())
}

pub fn read_position(payload: &[u8]) -> Option<[f32; 3]> {
    if payload.len() < WRITE_POSITION {
        return None;
    }
    fn axis(src: &[u8]) -> f32 {
        let raw = (src[0] as i32) | ((src[1] as i32) << 8) | ((src[2] as i32) << 16);
        let signed = (raw << 8) >> 8;
        signed as f32 * 0.001
    }
    Some([
        axis(&payload[0..3]),
        axis(&payload[3..6]),
        axis(&payload[6..9]),
    ])
}

pub fn repack_high_to_lower(high_payload: &[u8], target: BitQuality) -> Result<Vec<u8>> {
    let mut out = vec![0u8; target.payload_len()];
    repack_high_to_lower_into(high_payload, target, &mut out)?;
    Ok(out)
}

pub fn repack_high_to_lower_into(
    high_payload: &[u8],
    target: BitQuality,
    out: &mut [u8],
) -> Result<()> {
    anyhow::ensure!(target != BitQuality::High, "target must be lower than High");
    anyhow::ensure!(
        high_payload.len() >= BitQuality::High.payload_len(),
        "high payload too small"
    );
    anyhow::ensure!(
        out.len() >= target.payload_len(),
        "target output buffer too small"
    );

    let out = &mut out[..target.payload_len()];
    out.fill(0);
    out[..WRITE_POSITION].copy_from_slice(&high_payload[..WRITE_POSITION]);

    let high_offsets = rotation_field_offsets(BitQuality::High);
    let target_offsets = rotation_field_offsets(target);
    let target_bpc = bpc_table(target);
    let high_rot_base = WRITE_POSITION;
    let target_rot_base = WRITE_POSITION;

    for slot in 0..WIRE_BONE_SLOT_COUNT {
        let src_bit = high_offsets[slot];
        let dst_bit = target_offsets[slot];
        match BONE_DOF[slot] {
            3 => {
                let src_bpc = BPC_HIGH[slot] as usize;
                let dst_bpc = target_bpc[slot] as usize;
                let raw = read_bits(high_payload, high_rot_base, src_bit, 2 + 3 * src_bpc);
                let idx = raw & 3;
                let src_mask = (1u64 << src_bpc) - 1;
                let qa = (raw >> 2) & src_mask;
                let qb = (raw >> (2 + src_bpc)) & src_mask;
                let qc = (raw >> (2 + 2 * src_bpc)) & src_mask;
                let packed = idx
                    | (rescale_quant(qa, src_bpc, dst_bpc) << 2)
                    | (rescale_quant(qb, src_bpc, dst_bpc) << (2 + dst_bpc))
                    | (rescale_quant(qc, src_bpc, dst_bpc) << (2 + 2 * dst_bpc));
                write_bits(out, target_rot_base, dst_bit, packed, 2 + 3 * dst_bpc);
            }
            2 => {
                let src_hinge = HINGE_BITS[BitQuality::High.index()] as usize;
                let src_twist = TWIST_BITS[BitQuality::High.index()] as usize;
                let dst_hinge = HINGE_BITS[target.index()] as usize;
                let dst_twist = TWIST_BITS[target.index()] as usize;
                let hinge = read_bits(high_payload, high_rot_base, src_bit, src_hinge);
                let twist = read_bits(high_payload, high_rot_base, src_bit + src_hinge, src_twist);
                let packed = rescale_quant(hinge, src_hinge, dst_hinge)
                    | (rescale_quant(twist, src_twist, dst_twist) << dst_hinge);
                write_bits(out, target_rot_base, dst_bit, packed, dst_hinge + dst_twist);
            }
            _ => {
                let src_bits = SINGLE_BITS[BitQuality::High.index()] as usize;
                let dst_bits = SINGLE_BITS[target.index()] as usize;
                let value = read_bits(high_payload, high_rot_base, src_bit, src_bits);
                write_bits(
                    out,
                    target_rot_base,
                    dst_bit,
                    rescale_quant(value, src_bits, dst_bits),
                    dst_bits,
                );
            }
        }
    }

    let src_curl_bits = CURL_BITS[BitQuality::High.index()] as usize;
    let src_splay_bits = SPLAY_BITS[BitQuality::High.index()] as usize;
    let dst_curl_bits = CURL_BITS[target.index()] as usize;
    let dst_splay_bits = SPLAY_BITS[target.index()] as usize;
    for finger in 0..FINGER_CHANNEL_COUNT {
        let field = WIRE_BONE_SLOT_COUNT + finger;
        let src_bit = high_offsets[field];
        let curl = read_bits(high_payload, high_rot_base, src_bit, src_curl_bits);
        let splay = read_bits(
            high_payload,
            high_rot_base,
            src_bit + src_curl_bits,
            src_splay_bits,
        );
        let packed = rescale_quant(curl, src_curl_bits, dst_curl_bits)
            | (rescale_quant(splay, src_splay_bits, dst_splay_bits) << dst_curl_bits);
        write_bits(
            out,
            target_rot_base,
            target_offsets[field],
            packed,
            dst_curl_bits + dst_splay_bits,
        );
    }

    let src_tail = WRITE_POSITION + BitQuality::High.rotation_len();
    let dst_tail = WRITE_POSITION + target.rotation_len();
    out[dst_tail..dst_tail + TAIL_BYTES]
        .copy_from_slice(&high_payload[src_tail..src_tail + TAIL_BYTES]);
    Ok(())
}

pub(crate) fn bpc_table(quality: BitQuality) -> &'static [u8; WIRE_BONE_SLOT_COUNT] {
    match quality {
        BitQuality::VeryLow => &BPC_VERY_LOW,
        BitQuality::Low => &BPC_LOW,
        BitQuality::Medium => &BPC_MEDIUM,
        BitQuality::High => &BPC_HIGH,
    }
}

fn bone_field_width(quality: BitQuality, slot: usize) -> usize {
    match BONE_DOF[slot] {
        3 => 2 + 3 * bpc_table(quality)[slot] as usize,
        2 => HINGE_BITS[quality.index()] as usize + TWIST_BITS[quality.index()] as usize,
        _ => SINGLE_BITS[quality.index()] as usize,
    }
}

pub(crate) fn rotation_field_offsets(quality: BitQuality) -> [usize; ROTATION_FIELD_COUNT] {
    let mut offsets = [0usize; ROTATION_FIELD_COUNT];
    let mut bit = 0usize;
    for (slot, offset) in offsets.iter_mut().enumerate().take(WIRE_BONE_SLOT_COUNT) {
        *offset = bit;
        bit += bone_field_width(quality, slot);
    }
    let finger_width = CURL_BITS[quality.index()] as usize + SPLAY_BITS[quality.index()] as usize;
    for finger in 0..FINGER_CHANNEL_COUNT {
        offsets[WIRE_BONE_SLOT_COUNT + finger] = bit;
        bit += finger_width;
    }
    debug_assert_eq!((bit + 7) >> 3, quality.rotation_len());
    offsets
}

fn rescale_quant(value: u64, src_bits: usize, dst_bits: usize) -> u64 {
    if src_bits == dst_bits {
        return value;
    }
    if dst_bits == 0 {
        return 0;
    }
    let max_src = (1u64 << src_bits) - 1;
    let max_dst = (1u64 << dst_bits) - 1;
    (value * max_dst + (max_src >> 1)) / max_src
}

fn read_bits(src: &[u8], base_byte_offset: usize, bit_pos: usize, bit_count: usize) -> u64 {
    let absolute = (base_byte_offset << 3) + bit_pos;
    let first_byte = absolute >> 3;
    let bit_shift = absolute & 7;
    if bit_count <= 64 - bit_shift {
        let byte_count = (bit_shift + bit_count + 7) >> 3;
        if let Some(end) = first_byte.checked_add(byte_count) {
            if let Some(bytes) = src.get(first_byte..end) {
                let mut window = 0u64;
                for (index, byte) in bytes.iter().copied().enumerate() {
                    window |= u64::from(byte) << (index * 8);
                }
                let mask = if bit_count == 64 {
                    u64::MAX
                } else {
                    (1u64 << bit_count) - 1
                };
                return (window >> bit_shift) & mask;
            }
        }
    }

    // Keep the former path for future callers whose range cannot fit in the
    // bounded u64 window, and preserve its indexing behavior for invalid ranges.
    let mut result = 0u64;
    for i in 0..bit_count {
        let bit = absolute + i;
        if (src[bit >> 3] >> (bit & 7)) & 1 != 0 {
            result |= 1u64 << i;
        }
    }
    result
}

fn write_bits(
    dst: &mut [u8],
    base_byte_offset: usize,
    bit_pos: usize,
    value: u64,
    bit_count: usize,
) {
    let absolute = (base_byte_offset << 3) + bit_pos;
    let first_byte = absolute >> 3;
    let bit_shift = absolute & 7;
    if bit_count <= 64 - bit_shift {
        let byte_count = (bit_shift + bit_count + 7) >> 3;
        if let Some(end) = first_byte.checked_add(byte_count) {
            if let Some(bytes) = dst.get_mut(first_byte..end) {
                let mut window = 0u64;
                for (index, byte) in bytes.iter().copied().enumerate() {
                    window |= u64::from(byte) << (index * 8);
                }
                let mask = if bit_count == 64 {
                    u64::MAX
                } else {
                    (1u64 << bit_count) - 1
                };
                window |= (value & mask) << bit_shift;
                for (index, byte) in bytes.iter_mut().enumerate() {
                    *byte = (window >> (index * 8)) as u8;
                }
                return;
            }
        }
    }

    // This is also the conservative fallback for widths that exceed one u64 window.
    for i in 0..bit_count {
        if (value >> i) & 1 != 0 {
            let bit = absolute + i;
            dst[bit >> 3] |= 1 << (bit & 7);
        }
    }
}

#[cfg(test)]
mod tests;
