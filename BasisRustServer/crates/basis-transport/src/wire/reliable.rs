//! Shared client fragmentation and LiteNetLib reliable channel headers.
use super::{
    PacketProperty, LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_FRAGMENTED_HEADER_SIZE,
    LITENETLIB_INITIAL_MTU, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use basis_protocol::io::NetWriter;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ReliableFragment {
    pub(crate) id: u16,
    pub(crate) part: u16,
    pub(crate) total: u16,
}

/// One borrowed part of a reliable message. Each part needs its own channel sequence.
#[derive(Debug, Clone, Copy)]
pub struct ReliablePart<'a> {
    pub(crate) payload: &'a [u8],
    pub(crate) fragment: Option<ReliableFragment>,
}

impl ReliablePart<'_> {
    /// Encode a channeled datagram using the decoded connection number and
    /// the wire channel ID (including delivery method).
    #[inline]
    pub fn encode(self, connection_number: u8, channel_id: u8, sequence: u16) -> Vec<u8> {
        let header_size = if self.fragment.is_some() {
            LITENETLIB_FRAGMENTED_HEADER_SIZE
        } else {
            LITENETLIB_CHANNELED_HEADER_SIZE
        };
        let mut writer = NetWriter::with_capacity(self.payload.len() + header_size);
        let mut header = PacketProperty::Channeled as u8 | (connection_number << 5);
        if self.fragment.is_some() {
            header |= 0x80;
        }
        writer.put_u8(header);
        writer.put_u16(sequence);
        writer.put_u8(channel_id);
        if let Some(fragment) = self.fragment {
            writer.put_u16(fragment.id);
            writer.put_u16(fragment.part);
            writer.put_u16(fragment.total);
        }
        writer.put_bytes(self.payload);
        writer.into_vec()
    }
}

/// Split a client message at the initial LiteNetLib MTU without copying its data.
/// A message fitting the four-byte header stays whole, including an empty payload.
/// Call `next_fragment_id` once only for a fragmented message. Returns `None`
/// before allocating an ID if the part count cannot fit in the wire header.
#[inline]
pub fn reliable_ordered_parts(
    payload: &[u8],
    next_fragment_id: impl FnOnce() -> u16,
) -> Option<impl ExactSizeIterator<Item = ReliablePart<'_>>> {
    let fragmented = payload.len() > LITENETLIB_INITIAL_MTU - LITENETLIB_CHANNELED_HEADER_SIZE;
    let total = if fragmented {
        u16::try_from(payload.len().div_ceil(RELIABLE_FRAGMENT_PAYLOAD_SIZE)).ok()?
    } else {
        1
    };
    let id = fragmented.then(next_fragment_id);
    Some((0..total).map(move |part| {
        let (payload, fragment) = match id {
            None => (payload, None),
            Some(id) => {
                let start = usize::from(part) * RELIABLE_FRAGMENT_PAYLOAD_SIZE;
                let end = (start + RELIABLE_FRAGMENT_PAYLOAD_SIZE).min(payload.len());
                (
                    &payload[start..end],
                    Some(ReliableFragment { id, part, total }),
                )
            }
        };
        ReliablePart { payload, fragment }
    }))
}
