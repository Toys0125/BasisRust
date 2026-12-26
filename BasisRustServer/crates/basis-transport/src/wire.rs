//! Borrowed LiteNetLib packet views and fixed-size control packets.
//! Sequence numbers, sizes and timestamps use little-endian wire order.
//! A connection number is the decoded two-bit value (0 through 3).

mod reliable;
pub(crate) use reliable::ReliableFragment;
pub use reliable::{reliable_ordered_parts, ReliablePart};

pub const DEFAULT_WINDOW_SIZE: usize = 128;
pub const MAX_SEQUENCE: u16 = 32768;
pub const SOCKET_BUFFER_SIZE: usize = 32 * 1024 * 1024;
pub const SOCKET_TTL: u32 = 255;
pub const LITENETLIB_INITIAL_MTU: usize = 1024;
// The LiteNetLib client accepts this ladder. Grow only after it echoes our exact probe.
pub const LITENETLIB_MTU_STEPS: [usize; 6] = [1024, 1164, 1392, 1404, 1424, 1432];
pub const LITENETLIB_MAX_MTU: usize = LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1];
pub const LITENETLIB_UNRELIABLE_HEADER_SIZE: usize = 2;
pub const LITENETLIB_CHANNELED_HEADER_SIZE: usize = 4;
pub const LITENETLIB_FRAGMENT_HEADER_SIZE: usize = 6;
pub const LITENETLIB_FRAGMENTED_HEADER_SIZE: usize =
    LITENETLIB_CHANNELED_HEADER_SIZE + LITENETLIB_FRAGMENT_HEADER_SIZE;
/// Maximum fragment count accepted by both the server and client reassemblers.
pub const MAX_RELIABLE_FRAGMENT_PARTS: usize = 128;
pub const RELIABLE_FRAGMENT_PAYLOAD_SIZE: usize =
    LITENETLIB_INITIAL_MTU - LITENETLIB_FRAGMENTED_HEADER_SIZE;

/// LiteNetLib includes a trailing padding byte after the absolute sequence bits.
pub const ACK_BITMAP_SIZE: usize = (DEFAULT_WINDOW_SIZE - 1) / 8 + 2;
pub const ACK_PACKET_SIZE: usize = LITENETLIB_CHANNELED_HEADER_SIZE + ACK_BITMAP_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketProperty {
    Unreliable = 0,
    Channeled = 1,
    Ack = 2,
    Ping = 3,
    Pong = 4,
    ConnectRequest = 5,
    ConnectAccept = 6,
    Disconnect = 7,
    UnconnectedMessage = 8,
    MtuCheck = 9,
    MtuOk = 10,
    Broadcast = 11,
    Merged = 12,
    ShutdownOk = 13,
    PeerNotFound = 14,
    InvalidProtocol = 15,
    NatMessage = 16,
    Empty = 17,
    CompactMerged = 18,
}

impl PacketProperty {
    /// Lookup table for the 5-bit property field. Values above `CompactMerged` stay `None`.
    /// The original match also compiled without an indirect jump in the Rust 1.99.0 probe;
    /// compare optimized callers and measurements before assuming this table is faster.
    const FROM_BYTE_TABLE: [Option<Self>; 32] = {
        let mut table = [None; 32];
        table[Self::Unreliable as u8 as usize] = Some(Self::Unreliable);
        table[Self::Channeled as u8 as usize] = Some(Self::Channeled);
        table[Self::Ack as u8 as usize] = Some(Self::Ack);
        table[Self::Ping as u8 as usize] = Some(Self::Ping);
        table[Self::Pong as u8 as usize] = Some(Self::Pong);
        table[Self::ConnectRequest as u8 as usize] = Some(Self::ConnectRequest);
        table[Self::ConnectAccept as u8 as usize] = Some(Self::ConnectAccept);
        table[Self::Disconnect as u8 as usize] = Some(Self::Disconnect);
        table[Self::UnconnectedMessage as u8 as usize] = Some(Self::UnconnectedMessage);
        table[Self::MtuCheck as u8 as usize] = Some(Self::MtuCheck);
        table[Self::MtuOk as u8 as usize] = Some(Self::MtuOk);
        table[Self::Broadcast as u8 as usize] = Some(Self::Broadcast);
        table[Self::Merged as u8 as usize] = Some(Self::Merged);
        table[Self::ShutdownOk as u8 as usize] = Some(Self::ShutdownOk);
        table[Self::PeerNotFound as u8 as usize] = Some(Self::PeerNotFound);
        table[Self::InvalidProtocol as u8 as usize] = Some(Self::InvalidProtocol);
        table[Self::NatMessage as u8 as usize] = Some(Self::NatMessage);
        table[Self::Empty as u8 as usize] = Some(Self::Empty);
        table[Self::CompactMerged as u8 as usize] = Some(Self::CompactMerged);
        table
    };

    #[inline]
    pub fn from_byte(value: u8) -> Option<Self> {
        Self::FROM_BYTE_TABLE[(value & 0x1f) as usize]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DeliveryMethod {
    ReliableUnordered = 0,
    Sequenced = 1,
    ReliableOrdered = 2,
    ReliableSequenced = 3,
    Unreliable = 4,
}

impl DeliveryMethod {
    #[inline]
    pub fn from_channel_id(channel_id: u8) -> Self {
        match channel_id % 4 {
            0 => Self::ReliableUnordered,
            1 => Self::Sequenced,
            2 => Self::ReliableOrdered,
            _ => Self::ReliableSequenced,
        }
    }

    #[inline]
    pub fn channel_id(channel: u8, delivery: Self) -> u8 {
        channel * 4
            + match delivery {
                Self::ReliableUnordered => 0,
                Self::Sequenced => 1,
                Self::ReliableOrdered => 2,
                Self::ReliableSequenced => 3,
                Self::Unreliable => 1,
            }
    }
}

/// Compare LiteNetLib sequence numbers across the wrapping sequence space.
#[inline]
pub fn relative_sequence(seq: u16, expected: u16) -> i32 {
    let seq = seq as i32;
    let expected = expected as i32;
    let diff = seq - expected;
    if diff <= -((MAX_SEQUENCE / 2) as i32) {
        diff + MAX_SEQUENCE as i32
    } else if diff >= (MAX_SEQUENCE / 2) as i32 {
        diff - MAX_SEQUENCE as i32
    } else {
        diff
    }
}

/// LiteNetLib connection and pong timestamps use .NET UTC ticks.
#[inline]
pub fn dotnet_utc_ticks() -> i64 {
    const TICKS_AT_UNIX_EPOCH: i64 = 621_355_968_000_000_000;
    let unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    TICKS_AT_UNIX_EPOCH + unix.as_secs() as i64 * 10_000_000 + (unix.subsec_nanos() / 100) as i64
}

/// Number of new sequences available before the send window spans 128 values.
/// For example, an ACK for sequence 1 cannot make room for sequence 128 while
/// sequence 0 is still outstanding.
#[inline]
pub fn reliable_window_capacity(next_sequence: u16, oldest_unacked: Option<u16>) -> usize {
    let window_start = oldest_unacked.unwrap_or(next_sequence);
    let span = relative_sequence(next_sequence, window_start);
    if !(0..=DEFAULT_WINDOW_SIZE as i32).contains(&span) {
        return 0;
    }
    DEFAULT_WINDOW_SIZE - span as usize
}

/// A minimum-length header view. The payload still contains any fragment header.
/// Use [parse_ack_header] for the stricter ACK length and sequence checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedPacket<'a> {
    pub property: PacketProperty,
    pub connection_number: u8,
    pub sequence: Option<u16>,
    pub channel_id: Option<u8>,
    pub payload: &'a [u8],
}

#[inline]
pub fn parse_packet(bytes: &[u8]) -> Option<ParsedPacket<'_>> {
    let header = *bytes.first()?;
    let property = PacketProperty::from_byte(header)?;
    let header_size = match property {
        PacketProperty::Unreliable => LITENETLIB_UNRELIABLE_HEADER_SIZE,
        PacketProperty::Channeled | PacketProperty::Ack => LITENETLIB_CHANNELED_HEADER_SIZE,
        PacketProperty::Ping => 3,
        PacketProperty::Pong => 11,
        PacketProperty::ConnectRequest => 18,
        PacketProperty::ConnectAccept => 15,
        PacketProperty::Disconnect => 9,
        _ => 1,
    };
    let payload = bytes.get(header_size..)?;
    let sequence = match property {
        PacketProperty::Channeled
        | PacketProperty::Ack
        | PacketProperty::Ping
        | PacketProperty::Pong => Some(u16::from_le_bytes([bytes[1], bytes[2]])),
        _ => None,
    };
    let channel_id = match property {
        PacketProperty::Channeled | PacketProperty::Ack => Some(bytes[3]),
        _ => None,
    };
    Some(ParsedPacket {
        property,
        connection_number: (header >> 5) & 3,
        sequence,
        channel_id,
        payload,
    })
}

#[inline]
fn ack_header(
    connection_number: u8,
    channel_id: u8,
    sequence: u16,
) -> [u8; LITENETLIB_CHANNELED_HEADER_SIZE] {
    let [lo, hi] = sequence.to_le_bytes();
    [
        PacketProperty::Ack as u8 | (connection_number << 5),
        lo,
        hi,
        channel_id,
    ]
}

/// Build the header-only ACK for the newest ReliableSequenced value.
#[inline]
pub fn build_reliable_sequenced_ack(
    connection_number: u8,
    channel_id: u8,
    sequence: u16,
) -> [u8; LITENETLIB_CHANNELED_HEADER_SIZE] {
    ack_header(connection_number, channel_id, sequence)
}

/// Build a ReliableOrdered or ReliableUnordered ACK. The absolute sequence
/// bitmap includes LiteNetLib's trailing padding byte.
#[inline]
pub fn build_ack_packet(
    connection_number: u8,
    channel_id: u8,
    window_start: u16,
    bits: &[u8; ACK_BITMAP_SIZE],
) -> [u8; ACK_PACKET_SIZE] {
    let mut packet = [0; ACK_PACKET_SIZE];
    packet[..LITENETLIB_CHANNELED_HEADER_SIZE].copy_from_slice(&ack_header(
        connection_number,
        channel_id,
        window_start,
    ));
    packet[LITENETLIB_CHANNELED_HEADER_SIZE..].copy_from_slice(bits);
    packet
}

/// A complete ACK. ReliableSequenced uses a four-byte header with no bitmap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AckHeader<'a> {
    pub connection_number: u8,
    pub channel_id: u8,
    pub window_start: u16,
    pub bits: &'a [u8],
}

#[inline]
pub fn parse_ack_header(bytes: &[u8]) -> Option<AckHeader<'_>> {
    let [header, lo, hi, channel_id, bits @ ..] = bytes else {
        return None;
    };
    if PacketProperty::from_byte(*header) != Some(PacketProperty::Ack) {
        return None;
    }
    let window_start = u16::from_le_bytes([*lo, *hi]);
    let sequenced =
        DeliveryMethod::from_channel_id(*channel_id) == DeliveryMethod::ReliableSequenced;
    if window_start >= MAX_SEQUENCE || bits.len() != if sequenced { 0 } else { ACK_BITMAP_SIZE } {
        return None;
    }
    Some(AckHeader {
        connection_number: (header >> 5) & 3,
        channel_id: *channel_id,
        window_start,
        bits,
    })
}

/// Apply a bitmap only to in-flight sequences on its own channel.
/// The ACK window must contain the oldest unacknowledged sequence.
///
/// `seq % DEFAULT_WINDOW_SIZE` selects a bit only after the sequence has
/// passed both window bounds. Check the connection and channel before using
/// a received bitmap with a send queue.
///
/// ```
/// use basis_transport::wire::{
///     build_ack_packet, parse_ack_header, AckBitmapFilter, DeliveryMethod, ACK_BITMAP_SIZE,
/// };
///
/// let channel = DeliveryMethod::channel_id(2, DeliveryMethod::ReliableOrdered);
/// let mut bits = [0; ACK_BITMAP_SIZE];
/// bits[0] = 1 << 3;
/// let packet = build_ack_packet(1, channel, 3, &bits);
/// let ack = parse_ack_header(&packet).unwrap();
/// assert_eq!((ack.connection_number, ack.channel_id), (1, channel));
/// let filter = AckBitmapFilter::new(3, ack.window_start, ack.bits).unwrap();
/// assert!(filter.acknowledges(3));
/// assert!(!filter.acknowledges(131));
/// ```
#[derive(Debug, Clone, Copy)]
pub struct AckBitmapFilter<'a> {
    window_start: u16,
    bits: &'a [u8; ACK_BITMAP_SIZE],
}

impl<'a> AckBitmapFilter<'a> {
    #[inline]
    pub fn new(oldest_unacked: u16, window_start: u16, bits: &'a [u8]) -> Option<Self> {
        if oldest_unacked >= MAX_SEQUENCE
            || window_start >= MAX_SEQUENCE
            || !(0..DEFAULT_WINDOW_SIZE as i32)
                .contains(&relative_sequence(oldest_unacked, window_start))
        {
            return None;
        }
        Some(Self {
            window_start,
            bits: bits.try_into().ok()?,
        })
    }

    /// Bits are absolute. Check both window edges before taking the modulo
    /// so an old bitmap cannot release a newer sequence with the same bit.
    #[inline]
    pub fn acknowledges(&self, sequence: u16) -> bool {
        sequence < MAX_SEQUENCE
            && (0..DEFAULT_WINDOW_SIZE as i32)
                .contains(&relative_sequence(sequence, self.window_start))
            && ack_bit(self.bits, sequence as usize % DEFAULT_WINDOW_SIZE)
    }
}

#[inline]
pub(crate) fn ack_bit(ack_bits: &[u8], bit: usize) -> bool {
    ack_bits
        .get(bit / 8)
        .map(|byte| (byte & (1 << (bit % 8))) != 0)
        .unwrap_or(false)
}

#[inline]
pub fn build_ping_packet(connection_number: u8, sequence: u16) -> [u8; 3] {
    let [lo, hi] = sequence.to_le_bytes();
    [
        PacketProperty::Ping as u8 | (connection_number << 5),
        lo,
        hi,
    ]
}

#[inline]
pub fn build_pong_packet(connection_number: u8, sequence: u16) -> [u8; 11] {
    let mut packet = [0; 11];
    packet[0] = PacketProperty::Pong as u8 | (connection_number << 5);
    packet[1..3].copy_from_slice(&sequence.to_le_bytes());
    packet[3..].copy_from_slice(&dotnet_utc_ticks().to_le_bytes());
    packet
}

/// Check the echoed length, zero padding, property and connection. A client
/// can echo any valid size in range. The server additionally enforces its ladder.
#[inline]
pub fn validate_mtu_probe(packet: &[u8], connection_number: u8) -> bool {
    valid_mtu_packet(packet, connection_number, PacketProperty::MtuCheck)
}

#[inline]
pub(crate) fn valid_mtu_packet(
    packet: &[u8],
    connection_number: u8,
    property: PacketProperty,
) -> bool {
    let size = packet.len();
    (LITENETLIB_INITIAL_MTU..=LITENETLIB_MAX_MTU).contains(&size)
        && connection_number < 4
        && packet[0] == property as u8 | (connection_number << 5)
        && packet[1..5] == (size as i32).to_le_bytes()
        && packet[size - 4..] == packet[1..5]
        && packet[13..size - 4].iter().all(|&byte| byte == 0)
}

/// Turn a valid probe into its reply in place, preserving the token.
/// Returns None without touching the buffer for a malformed or stale probe.
#[inline]
pub fn mtu_probe_reply(packet: &mut [u8], connection_number: u8) -> Option<&[u8]> {
    if !validate_mtu_probe(packet, connection_number) {
        return None;
    }
    packet[0] = PacketProperty::MtuOk as u8 | (connection_number << 5);
    Some(packet)
}
