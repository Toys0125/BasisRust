//! Absolute ACK bitmaps, sequenced ACKs and send-window retirement.
use crate::peer::PeerState;
use crate::stats::TransportStats;
#[cfg(test)]
use crate::wire::parse_ack_header;
use crate::wire::{
    relative_sequence, AckBitmapFilter, AckHeader, ACK_BITMAP_SIZE, DEFAULT_WINDOW_SIZE,
    MAX_SEQUENCE,
};
use std::sync::atomic::Ordering;

#[derive(Debug, Clone, Default)]
pub(crate) struct AckState {
    pub(crate) window_start: u16,
    pub(crate) bits: [u8; ACK_BITMAP_SIZE],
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

/// Retire each covered in-flight packet independently. A lost UDP ACK can
/// leave a gap at the front of the queue even when later packets have arrived.
/// Each channel scan is bounded by the 128-packet send window.
pub(crate) fn apply_ack(peer: &PeerState, ack: AckHeader<'_>, stats: Option<&TransportStats>) {
    let AckHeader {
        channel_id,
        window_start: ack_window_start,
        bits: ack_bits,
        ..
    } = ack;
    let mut pending = peer.send.pending_reliable.lock();
    let Some(queue) = pending.get_mut(&channel_id) else {
        drop(pending);
        if ack_bits.is_empty() {
            return cold_rejected_ack();
        }
        return cold_ack_unknown_channel(stats);
    };
    let before = queue.len();
    if ack_bits.is_empty() {
        // The newest ReliableSequenced value supersedes its predecessors.
        let Some(index) = queue
            .iter()
            .position(|item| item.sequence == ack_window_start)
        else {
            return cold_rejected_ack();
        };
        queue.drain(..=index);
    } else {
        let oldest = queue.front().map_or(0, |item| item.sequence);
        let Some(filter) = AckBitmapFilter::new(oldest, ack_window_start, ack_bits) else {
            return cold_rejected_ack();
        };
        queue.retain(|item| !filter.acknowledges(item.sequence));
    }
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
    // LiteNetLib starts the remote window at zero. Seeding from the first
    // received packet can put the sender's oldest outstanding frame outside it.
    let ack = acks.entry(channel_id).or_default();

    let rel = relative_sequence(sequence, ack.window_start);
    if rel < 0 {
        // An older sequence would set the bit of an in-window alias.
        return;
    }
    if rel as usize >= DEFAULT_WINDOW_SIZE {
        // Slide just far enough to bring the new sequence inside the window.
        let shift = rel as usize - DEFAULT_WINDOW_SIZE + 1;
        for _ in 0..shift {
            let index = ack.window_start as usize % DEFAULT_WINDOW_SIZE;
            ack.bits[index / 8] &= !(1 << (index % 8));
            ack.window_start = ack.window_start.wrapping_add(1) % MAX_SEQUENCE;
        }
    }

    // The bit index is absolute. The receiver uses window_start for bounds checks.
    let index = sequence as usize % DEFAULT_WINDOW_SIZE;
    ack.bits[index / 8] |= 1 << (index % 8);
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
