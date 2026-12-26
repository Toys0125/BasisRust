//! Allocation-free LiteNetLib wrapper validation and traversal.
//!
//! Both iterators take a complete datagram (including its property byte) and
//! validate every entry before returning. A malformed tail therefore cannot
//! cause partial application of earlier messages.

use crate::wire::{parse_packet, PacketProperty, LITENETLIB_CHANNELED_HEADER_SIZE};

/// Compact-merge framing flags. The tag byte carries LONG_LENGTH (u16 length
/// follows) or a single u8 length, RAW_PACKET (the entry is a complete
/// LiteNetLib packet replayed verbatim) or an Unreliable payload whose 2-byte
/// header is stripped, plus a 6-bit channel for non-raw entries.
pub const COMPACT_LONG_LENGTH_FLAG: u8 = 0x80;
pub const COMPACT_RAW_PACKET_FLAG: u8 = 0x40;
pub const COMPACT_CHANNEL_MASK: u8 = 0x3f;

/// Classify a fully built Channeled/Ack packet as a raw compact entry.
/// Both decoders require raw payloads to be at least 4 bytes (the LiteNetLib
/// channeled header) with a long-form length if and only if the packet
/// exceeds 255 bytes.
#[inline]
pub(crate) fn compact_raw_entry(packet: &[u8]) -> Option<&[u8]> {
    if packet.len() < LITENETLIB_CHANNELED_HEADER_SIZE || packet.len() > u16::MAX as usize {
        return None;
    }
    match PacketProperty::from_byte(packet[0]) {
        Some(PacketProperty::Channeled) | Some(PacketProperty::Ack) => Some(packet),
        _ => None,
    }
}

/// Validated classic Merged entries, each including its LiteNetLib header.
#[derive(Debug, Clone)]
pub struct MergedIter<'a> {
    entries: &'a [u8],
    has_nested: bool,
}

impl MergedIter<'_> {
    /// Nested wrappers are never yielded. Consumers that reject the entire
    /// datagram on nesting can check this before consuming any flat entries.
    #[inline]
    pub fn has_nested(&self) -> bool {
        self.has_nested
    }
}

/// Read one length-prefixed entry from the bytes after a Merged wrapper.
/// The cursor advances only for a complete entry, even if a later entry is
/// truncated. The caller checks the inner header, empty packets and nesting.
/// Use [iter_merged] to validate the whole datagram before dispatching.
#[inline]
pub fn next_merged_entry<'a>(entries: &mut &'a [u8]) -> Option<&'a [u8]> {
    let [lo, hi, rest @ ..] = *entries else {
        return None;
    };
    let size = usize::from(u16::from_le_bytes([*lo, *hi]));
    let (packet, rest) = rest.split_at_checked(size)?;
    *entries = rest;
    Some(packet)
}

#[inline]
fn nested(packet: &[u8]) -> bool {
    matches!(
        PacketProperty::from_byte(packet[0]),
        Some(PacketProperty::Merged | PacketProperty::CompactMerged)
    )
}

impl<'a> Iterator for MergedIter<'a> {
    type Item = &'a [u8];

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let packet = next_merged_entry(&mut self.entries)?;
            if !self.has_nested || !nested(packet) {
                return Some(packet);
            }
        }
    }
}

/// Return flat, borrowed packets in wire order. A nested-only wrapper, empty
/// entry or invalid inner header makes the entire datagram unusable.
#[inline]
pub fn iter_merged(bytes: &[u8]) -> Option<MergedIter<'_>> {
    let (&header, entries) = bytes.split_first()?;
    if PacketProperty::from_byte(header)? != PacketProperty::Merged {
        return None;
    }
    let mut rest = entries;
    let mut has_nested = false;
    let mut has_flat = false;
    while !rest.is_empty() {
        let packet = next_merged_entry(&mut rest)?;
        let parsed = parse_packet(packet)?;
        if matches!(
            parsed.property,
            PacketProperty::Merged | PacketProperty::CompactMerged
        ) {
            has_nested = true;
        } else {
            has_flat = true;
        }
    }
    has_flat.then_some(MergedIter {
        entries,
        has_nested,
    })
}

/// CompactMerged stores either a complete ACK/Channeled packet or an
/// unreliable channel and payload without the original two-byte header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompactEntry<'a> {
    Raw(&'a [u8]),
    Unreliable(u8, &'a [u8]),
}

/// Read one entry from the bytes after a CompactMerged wrapper. A malformed
/// or truncated entry returns `None` without advancing the cursor. This lets
/// a receiver acknowledge a valid prefix before encountering a bad suffix.
/// Use [iter_compact_merged] to validate the whole datagram before dispatching.
#[inline]
pub fn next_compact_entry<'a>(entries: &mut &'a [u8]) -> Option<CompactEntry<'a>> {
    let (&tag, tail) = entries.split_first()?;
    let (len, rest) = if tag & COMPACT_LONG_LENGTH_FLAG != 0 {
        let (length, rest) = tail.split_at_checked(2)?;
        let len = usize::from(u16::from_le_bytes([length[0], length[1]]));
        if len <= u8::MAX as usize {
            return None;
        }
        (len, rest)
    } else {
        let (&len, rest) = tail.split_first()?;
        (usize::from(len), rest)
    };
    let (payload, rest) = rest.split_at_checked(len)?;
    let channel = tag & COMPACT_CHANNEL_MASK;
    let entry = if tag & COMPACT_RAW_PACKET_FLAG != 0 {
        if channel != 0 || compact_raw_entry(payload).is_none() {
            return None;
        }
        CompactEntry::Raw(payload)
    } else {
        CompactEntry::Unreliable(channel, payload)
    };
    *entries = rest;
    Some(entry)
}

#[derive(Debug, Clone)]
pub struct CompactMergedIter<'a> {
    entries: &'a [u8],
}

impl<'a> Iterator for CompactMergedIter<'a> {
    type Item = CompactEntry<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        next_compact_entry(&mut self.entries)
    }
}

/// Validate canonical lengths and raw packet tags, then borrow each entry.
#[inline]
pub fn iter_compact_merged(bytes: &[u8]) -> Option<CompactMergedIter<'_>> {
    let (&header, entries) = bytes.split_first()?;
    if PacketProperty::from_byte(header)? != PacketProperty::CompactMerged || entries.is_empty() {
        return None;
    }
    let mut rest = entries;
    while !rest.is_empty() {
        next_compact_entry(&mut rest)?;
    }
    Some(CompactMergedIter { entries })
}

mod pack;
#[cfg(test)]
pub(crate) use pack::{build_compact_merged_datagrams, build_merged_datagrams};
pub(crate) use pack::{
    build_send_datagrams, clear_current_thread_scratch, emit_unreliable, Packer,
};
