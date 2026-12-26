//! Absolute ACK bitmaps, sequenced ACKs and send-window retirement.
use crate::peer::PeerState;
use crate::stats::TransportStats;
#[cfg(test)]
use crate::wire::parse_ack_header;
use crate::wire::{
    relative_sequence, AckBitmapFilter, AckHeader, PacketProperty, ACK_BITMAP_SIZE,
    DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE, MAX_SEQUENCE,
};
use std::sync::atomic::Ordering;

#[derive(Debug, Clone)]
pub(crate) struct AckState {
    pub(crate) window_start: u16,
    pub(crate) bits: Vec<u8>,
    /// Set by `queue_ack` whenever a new bit is set or the window advances, and cleared by
    /// the dispatch loop once the packet has been built. Previously every pass drained and
    /// reallocated the whole window for every channel of every peer, even when nothing had
    /// been received since the previous pass.
    pub(crate) dirty: bool,
}

#[cfg(test)]
pub(crate) fn process_ack(peer: &PeerState, bytes: &[u8], stats: Option<&TransportStats>) {
    if let Some(ack) = parse_ack_header(bytes) {
        apply_ack(peer, ack, stats);
    }
}

/// Apply an incoming ACK window.
///
/// Any in-flight packet the ACK covers is released, wherever it sits in the channel's deque.
/// That leniency is load-bearing, not laziness: ACKs are individual UDP datagrams, so one can
/// be lost. If this only released a prefix, a single dropped ACK would leave the oldest packet
/// unacknowledged forever, every later ACK would compare negative against it, and the send
/// window would deadlock permanently. The window is at most `DEFAULT_WINDOW_SIZE` deep, so
/// scanning it is cheap -- and it is per channel, unlike the previous whole-peer scan.
pub(crate) fn apply_ack(peer: &PeerState, ack: AckHeader<'_>, stats: Option<&TransportStats>) {
    let AckHeader {
        channel_id,
        window_start: ack_window_start,
        bits: ack_bits,
        ..
    } = ack;
    if ack_bits.is_empty() {
        let mut pending = peer.send.pending_reliable.lock();
        let Some(queue) = pending.get_mut(&channel_id) else {
            return cold_rejected_ack();
        };
        let Some(ack_index) = queue
            .iter()
            .position(|item| item.sequence == ack_window_start)
        else {
            return cold_rejected_ack();
        };
        for _ in 0..=ack_index {
            queue.pop_front();
        }
        let released = ack_index + 1;
        if queue.is_empty() {
            pending.remove(&channel_id);
        }
        drop(pending);
        peer.send
            .pending_total
            .fetch_sub(released, Ordering::Relaxed);
        if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
            stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
            stats
                .reliable_acks_released
                .fetch_add(released as u64, Ordering::Relaxed);
        }
        return;
    }
    let mut pending = peer.send.pending_reliable.lock();
    let Some(queue) = pending.get_mut(&channel_id) else {
        drop(pending);
        cold_ack_unknown_channel(stats);
        return;
    };
    let oldest = queue.front().map_or(0, |item| item.sequence);
    let Some(filter) = AckBitmapFilter::new(oldest, ack_window_start, ack_bits) else {
        return cold_rejected_ack();
    };
    let before = queue.len();
    queue.retain(|item| !filter.acknowledges(item.sequence));
    let released = before - queue.len();
    if queue.is_empty() {
        pending.remove(&channel_id);
    }
    drop(pending);
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
        stats
            .reliable_acks_released
            .fetch_add(released as u64, Ordering::Relaxed);
    }
    if released > 0 {
        peer.send
            .pending_total
            .fetch_sub(released, Ordering::Relaxed);
    }
}

/// Malformed, forged, or stale ACK datagrams are rare next to valid ACK traffic; the
/// rejection stays out of the per-ACK path.
#[cold]
fn cold_rejected_ack() {}

/// An ACK naming a channel with nothing in flight is rare once a connection is steady; the
/// unknown-channel counters stay out of the per-ACK path.
#[cold]
fn cold_ack_unknown_channel(stats: Option<&TransportStats>) {
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_acks_received.fetch_add(1, Ordering::Relaxed);
        stats
            .reliable_acks_unknown_channel
            .fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn queue_ack(peer: &PeerState, channel_id: u8, sequence: u16) {
    if sequence >= MAX_SEQUENCE {
        return;
    }
    let mut acks = peer.receive.outgoing_acks.lock();
    let ack = acks.entry(channel_id).or_insert_with(|| AckState {
        // LiteNetLib starts `_remoteWindowStart` and the ACK's sequence field at 0 and only
        // ever moves them by sliding. Seeding from the first packet seen would differ on the
        // wire, and the peer rejects an ACK whose window start is not within one window of its
        // own oldest unacknowledged packet -- so this has to match the C# exactly.
        window_start: 0,
        bits: vec![0; ACK_BITMAP_SIZE],
        dirty: false,
    });

    let rel = relative_sequence(sequence, ack.window_start);
    if rel < 0 {
        // Older than the window. LiteNetLib drops such a packet before it ever reaches its ACK
        // bookkeeping (`if (relate < 0) return false;`), and believing it here would set a bit
        // that aliases an in-window sequence, so refuse it rather than corrupt the window.
        return;
    }
    if rel as usize >= DEFAULT_WINDOW_SIZE {
        // LiteNetLib `ReliableChannel.ProcessPacket`: a packet from beyond the window slides it
        // forward just far enough to bring the newcomer back inside, clearing the bits that fall
        // out on the way. The window never jumps to the newest sequence.
        let shift = rel as usize - DEFAULT_WINDOW_SIZE + 1;
        for _ in 0..shift {
            let index = ack.window_start as usize % DEFAULT_WINDOW_SIZE;
            if let Some(byte) = ack.bits.get_mut(index / 8) {
                *byte &= !(1 << (index % 8));
            }
            ack.window_start = ack.window_start.wrapping_add(1) % MAX_SEQUENCE;
        }
    }

    // Absolute bit index, matching LiteNetLib. `window_start` is written into the ACK header
    // purely so the peer can bound-check; the bits themselves are not relative to it.
    let index = sequence as usize % DEFAULT_WINDOW_SIZE;
    if let Some(byte) = ack.bits.get_mut(index / 8) {
        *byte |= 1 << (index % 8);
    }
    ack.dirty = true;
    peer.mark_reliable_active();
}

/// Record the newest valid inbound ReliableSequenced packet and return the sequence the C#
/// SequencedChannel expects in its header-only ACK. Old/duplicate packets re-ACK the current
/// sequence; invalid values are rejected by the caller before application dispatch.
pub(crate) fn queue_reliable_sequenced_ack(
    peer: &PeerState,
    channel_id: u8,
    sequence: u16,
) -> Option<(u16, bool)> {
    if sequence >= MAX_SEQUENCE {
        return None;
    }
    let mut sequences = peer.receive.remote_sequenced_sequence.lock();
    let current = sequences.entry(channel_id).or_insert(0);
    let is_new = relative_sequence(sequence, *current) > 0;
    if is_new {
        *current = sequence;
    }
    Some((*current, is_new))
}

pub(crate) fn build_reliable_sequenced_ack(
    connection_number: u8,
    channel_id: u8,
    sequence: u16,
) -> [u8; 4] {
    let mut packet = [0; LITENETLIB_CHANNELED_HEADER_SIZE];
    packet[0] = PacketProperty::Ack as u8 | (connection_number << 5);
    packet[1..3].copy_from_slice(&sequence.to_le_bytes());
    packet[3] = channel_id;
    packet
}

pub(crate) fn build_ack_packet(
    connection_number: u8,
    channel_id: u8,
    window_start: u16,
    bits: &[u8],
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(4 + bits.len());
    packet.push(PacketProperty::Ack as u8 | (connection_number << 5));
    packet.extend_from_slice(&window_start.to_le_bytes());
    packet.push(channel_id);
    packet.extend_from_slice(bits);
    packet
}
