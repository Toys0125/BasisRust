//! One MTU boundary and singleton policy for owned batches, borrowed
//! unreliable payloads and staged reliable packets. Only the sink differs.
use super::{
    compact_raw_entry, COMPACT_CHANNEL_MASK, COMPACT_LONG_LENGTH_FLAG, COMPACT_RAW_PACKET_FLAG,
};
use crate::{PacketProperty, Result, UnreliablePacket, LITENETLIB_INITIAL_MTU};
use std::{cell::RefCell, convert::Infallible, mem};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    Classic,
    // The legacy synchronous path keeps the wrapper even for one entry.
    ClassicWrapped,
    Compact,
}

#[derive(Clone, Copy)]
enum Frame<'a> {
    Packet(&'a [u8]),
    Unreliable {
        channel: u8,
        payload: &'a [u8],
        patch: Option<(usize, u8)>,
    },
}

impl<'a> Frame<'a> {
    #[inline]
    fn compact_packet(packet: &'a [u8]) -> Option<Self> {
        match packet {
            [header, channel, payload @ ..]
                if PacketProperty::from_byte(*header) == Some(PacketProperty::Unreliable)
                    && channel & !COMPACT_CHANNEL_MASK == 0 =>
            {
                Some(Self::Unreliable {
                    channel: *channel,
                    payload,
                    patch: None,
                })
            }
            _ => compact_raw_entry(packet).map(Self::Packet),
        }
    }

    #[inline]
    fn from_unreliable(packet: &'a impl UnreliablePacket) -> Self {
        Self::Unreliable {
            channel: packet.channel(),
            payload: packet.payload(),
            patch: packet.interval_patch(),
        }
    }

    /// The compact tag is also the payload's channel unless this is a raw packet.
    #[inline]
    fn tag_and_len(self, compact: bool) -> (u8, usize) {
        match self {
            Self::Packet(packet) => (COMPACT_RAW_PACKET_FLAG, packet.len()),
            Self::Unreliable {
                channel, payload, ..
            } => (channel, payload.len() + if compact { 0 } else { 2 }),
        }
    }

    #[inline]
    fn write(self, bytes: &mut Vec<u8>, connection_bits: u8, compact: bool) {
        match self {
            Self::Packet(packet) => bytes.extend_from_slice(packet),
            Self::Unreliable {
                channel,
                payload,
                patch,
            } => {
                if !compact {
                    bytes.extend_from_slice(&[
                        PacketProperty::Unreliable as u8 | connection_bits,
                        channel,
                    ]);
                }
                let start = bytes.len();
                bytes.extend_from_slice(payload);
                if let Some((offset, value)) = patch {
                    if offset < payload.len() {
                        bytes[start + offset] = value;
                    }
                }
            }
        }
    }
}

/// The offset discards a lone entry's wrapper without shifting its payload.
pub(crate) struct Packed<'a> {
    bytes: &'a mut Vec<u8>,
    offset: usize,
    pub(crate) oldest_generation: u64,
}

impl Packed<'_> {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.bytes[self.offset..]
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        if self.offset == 0 {
            mem::take(self.bytes)
        } else {
            self.as_slice().to_vec()
        }
    }
}

pub(crate) struct Packer {
    format: Format,
    connection_bits: u8,
    mtu: usize,
    current: Vec<u8>,
    count: usize,
    oldest_generation: u64,
}

impl Packer {
    pub(crate) const fn new() -> Self {
        Self {
            format: Format::Classic,
            connection_bits: 0,
            mtu: LITENETLIB_INITIAL_MTU,
            current: Vec::new(),
            count: 0,
            oldest_generation: u64::MAX,
        }
    }

    pub(crate) fn reset_classic(&mut self, connection_number: u8, mtu: usize) {
        self.reset(Format::Classic, connection_number, mtu);
    }

    fn reset(&mut self, format: Format, connection_number: u8, mtu: usize) {
        self.format = format;
        self.connection_bits = connection_number << 5;
        self.mtu = mtu;
        self.count = 0;
        self.oldest_generation = u64::MAX;
        self.current.clear();
    }

    /// Owned batches and the reliable dispatcher stage synchronously.
    pub(crate) fn push_packet(
        &mut self,
        packet: &[u8],
        generation: u64,
        mut stage: impl FnMut(Packed<'_>),
    ) {
        let frame = if self.format == Format::Compact {
            Frame::compact_packet(packet).expect("batch checked compact eligibility")
        } else {
            Frame::Packet(packet)
        };
        let Ok(()) = self.push(frame, generation, |datagram| {
            stage(datagram);
            Ok::<_, Infallible>(())
        });
    }

    #[inline]
    fn push<E>(
        &mut self,
        frame: Frame<'_>,
        generation: u64,
        mut emit: impl FnMut(Packed<'_>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        let compact = self.format == Format::Compact;
        let (tag, len) = frame.tag_and_len(compact);
        let long = compact && len > u8::MAX as usize;
        let framed_len = 2 + usize::from(long) + len;
        let bare = len > u16::MAX as usize
            || 1 + framed_len > self.mtu
            || (compact
                && matches!(frame, Frame::Unreliable { channel, .. } if channel > COMPACT_CHANNEL_MASK));
        if self.count > 0 && (bare || self.current.len() + framed_len > self.mtu) {
            emit(self.finish().expect("nonempty datagram"))?;
        }
        if self.count == 0 {
            self.current.clear();
            if bare {
                frame.write(&mut self.current, self.connection_bits, false);
                return emit(Packed {
                    bytes: &mut self.current,
                    offset: 0,
                    oldest_generation: generation,
                });
            }
            self.current.reserve(self.mtu);
            let property = if compact {
                PacketProperty::CompactMerged
            } else {
                PacketProperty::Merged
            };
            self.current.push(property as u8 | self.connection_bits);
        }
        if !compact {
            self.current.extend_from_slice(&(len as u16).to_le_bytes());
        } else if long {
            self.current.push(tag | COMPACT_LONG_LENGTH_FLAG);
            self.current.extend_from_slice(&(len as u16).to_le_bytes());
        } else {
            self.current.extend_from_slice(&[tag, len as u8]);
        }
        frame.write(&mut self.current, self.connection_bits, compact);
        self.oldest_generation = self.oldest_generation.min(generation);
        self.count += 1;
        Ok(())
    }

    #[inline]
    pub(crate) fn finish(&mut self) -> Option<Packed<'_>> {
        let offset = match (mem::take(&mut self.count), self.format) {
            (0, _) => return None,
            (1, Format::Classic) => 3,
            (1, Format::Compact) => {
                let tag = self.current[1];
                let payload_start = 3 + usize::from(tag & COMPACT_LONG_LENGTH_FLAG != 0);
                if tag & COMPACT_RAW_PACKET_FLAG != 0 {
                    payload_start
                } else {
                    // The stripped two-byte header fits just before the payload.
                    self.current[payload_start - 2] =
                        PacketProperty::Unreliable as u8 | self.connection_bits;
                    self.current[payload_start - 1] = tag & COMPACT_CHANNEL_MASK;
                    payload_start - 2
                }
            }
            _ => 0,
        };
        Some(Packed {
            bytes: &mut self.current,
            offset,
            oldest_generation: mem::replace(&mut self.oldest_generation, u64::MAX),
        })
    }
}

thread_local! {
    static UNRELIABLE_SEND_SCRATCH: RefCell<(Packer, Vec<u8>)> =
        const { RefCell::new((Packer::new(), Vec::new())) };
}

pub(crate) fn clear_current_thread_scratch() {
    UNRELIABLE_SEND_SCRATCH.with(|cell| {
        if let Ok(mut scratch) = cell.try_borrow_mut() {
            *scratch = (Packer::new(), Vec::new());
        }
    });
}

fn with_unreliable_send_scratch<R>(f: impl FnOnce(&mut Packer, &mut Vec<u8>) -> R) -> R {
    const MAX_RETAINED_SCRATCH_CAP: usize = 16 * 1024;
    UNRELIABLE_SEND_SCRATCH.with(|cell| {
        let Ok(mut guard) = cell.try_borrow_mut() else {
            return f(&mut Packer::new(), &mut Vec::new());
        };
        let (packer, single) = &mut *guard;
        let result = f(packer, single);
        if packer.current.capacity() > MAX_RETAINED_SCRATCH_CAP {
            packer.current = Vec::new();
        }
        if single.capacity() > MAX_RETAINED_SCRATCH_CAP {
            *single = Vec::new();
        }
        result
    })
}

pub(crate) fn emit_unreliable<T: UnreliablePacket>(
    connection_number: u8,
    mtu: usize,
    compact: bool,
    packets: &[T],
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    with_unreliable_send_scratch(|packer, single| {
        if compact && packets.len() == 1 {
            single.clear();
            Frame::from_unreliable(&packets[0]).write(single, connection_number << 5, false);
            return emit(single);
        }
        let format = if compact {
            Format::Compact
        } else {
            Format::ClassicWrapped
        };
        packer.reset(format, connection_number, mtu);
        for packet in packets {
            packer.push(Frame::from_unreliable(packet), u64::MAX, |datagram| {
                emit(datagram.as_slice())
            })?;
        }
        if let Some(datagram) = packer.finish() {
            emit(datagram.as_slice())?;
        }
        Ok(())
    })
}

pub(crate) fn build_send_datagrams(
    connection_number: u8,
    mtu: usize,
    compact: bool,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    if packets.len() <= 1 {
        return packets;
    }
    let format = if compact
        && packets
            .iter()
            .all(|packet| Frame::compact_packet(packet).is_some())
    {
        Format::Compact
    } else {
        Format::Classic
    };
    let mut datagrams = Vec::new();
    let mut packer = Packer::new();
    packer.reset(format, connection_number, mtu);
    for packet in packets {
        packer.push_packet(&packet, u64::MAX, |datagram| {
            datagrams.push(datagram.into_bytes())
        });
    }
    if let Some(datagram) = packer.finish() {
        datagrams.push(datagram.into_bytes());
    }
    datagrams
}

#[cfg(test)]
pub(crate) fn build_merged_datagrams(
    connection_number: u8,
    mtu: usize,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    build_send_datagrams(connection_number, mtu, false, packets)
}

#[cfg(test)]
pub(crate) fn build_compact_merged_datagrams(
    connection_number: u8,
    mtu: usize,
    packets: Vec<Vec<u8>>,
) -> Vec<Vec<u8>> {
    build_send_datagrams(connection_number, mtu, true, packets)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reclaim_releases_both_scratch_buffers_between_batches() {
        with_unreliable_send_scratch(|packer, single| {
            packer.current.reserve(1024);
            single.reserve(1024);
            // A nested callback cannot invalidate the in-use buffers.
            crate::clear_current_thread_send_scratch();
            assert!(single.capacity() >= 1024);
        });
        crate::clear_current_thread_send_scratch();
        with_unreliable_send_scratch(|packer, single| {
            assert_eq!(packer.current.capacity(), 0);
            assert_eq!(single.capacity(), 0);
        });
    }
}
