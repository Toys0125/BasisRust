//! Little-endian bit windows. Pose packing ORs into a cleared region while
//! delta reconstruction replaces fields in a copy of the baseline.

#[inline(always)]
fn low_mask(width: usize) -> u64 {
    if width == 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    }
}

/// Load the word starting at the field's first byte and align its low bit.
/// Callers mask off neighboring fields. Fetch only the required
/// bytes at the payload tail so the final channel never reads past the slice.
#[inline(always)]
pub(crate) fn read_window(src: &[u8], offset: usize, width: usize) -> Option<u64> {
    let first = offset >> 3;
    let shift = offset & 7;
    if let Some(bytes) = src.get(first..first + 8) {
        let word = u64::from_le_bytes(bytes.try_into().expect("eight-byte window"));
        return Some(word >> shift);
    }
    let count = (shift + width).div_ceil(8);
    let mut word = 0u64;
    for (index, &byte) in src.get(first..first + count)?.iter().enumerate() {
        word |= u64::from(byte) << (index * 8);
    }
    Some(word >> shift)
}

/// Reads can span a ninth byte for a full-width, unaligned value.
#[inline(always)]
pub(crate) fn read(src: &[u8], offset: usize, width: usize) -> Option<u64> {
    debug_assert!(width <= 64);
    if width == 0 {
        return Some(0);
    }
    let mut value = read_window(src, offset, width)?;
    let shift = offset & 7;
    if shift + width > 64 {
        value |= u64::from(*src.get((offset >> 3) + 8)?) << (64 - shift);
    }
    Some(value & low_mask(width))
}

#[inline(always)]
pub(crate) fn or_bits(dst: &mut [u8], offset: usize, value: u64, width: usize) {
    write::<false>(dst, offset, value, width);
}

#[inline(always)]
pub(crate) fn replace(dst: &mut [u8], offset: usize, value: u64, width: usize) {
    write::<true>(dst, offset, value, width);
}

// Fixed-size poses and the pre-sized residual stream guarantee the write fits.
#[inline(always)]
fn write<const REPLACE: bool>(dst: &mut [u8], offset: usize, value: u64, width: usize) {
    debug_assert!(width <= 64);
    if width == 0 {
        return;
    }
    let shift = offset & 7;
    let bytes = &mut dst[offset >> 3..];
    if shift + width <= 64 {
        if let Some(word) = bytes.first_chunk_mut::<8>() {
            let mask = low_mask(width) << shift;
            let mut window = u64::from_le_bytes(*word);
            if REPLACE {
                window &= !mask;
            }
            *word = (window | ((value << shift) & mask)).to_le_bytes();
            return;
        }
    }

    // Near the end of the buffer (or across a ninth byte), touch only the
    // bytes spanned by the field, preserving both surrounding partial bytes.
    let mut shift = shift;
    let mut remaining = width;
    let mut value = value;
    for byte in &mut bytes[..(shift + width).div_ceil(8)] {
        let n = remaining.min(8 - shift);
        let mask = ((1u16 << n) - 1) as u8;
        if REPLACE {
            *byte &= !(mask << shift);
        }
        *byte |= ((value as u8) & mask) << shift;
        value >>= n;
        remaining -= n;
        shift = 0;
    }
}
