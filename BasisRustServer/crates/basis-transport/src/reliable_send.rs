//! Reliable admission, send-window accounting and session completion fences.
use super::{
    relative_sequence, DeliveryMethod, OutgoingReliable, PeerSession, PeerState, PendingReliable,
    ReliableFragment, TransportHandle, TransportStats, DEFAULT_WINDOW_SIZE,
    LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_FRAGMENTED_HEADER_SIZE,
    MAX_INCOMING_FRAGMENT_PARTS, MAX_PENDING_RELIABLE_PER_PEER, MAX_QUEUED_RELIABLE_BYTES_PER_PEER,
    MAX_QUEUED_RELIABLE_PACKETS_PER_PEER, MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES,
};
#[cfg(test)]
use std::collections::VecDeque;
use std::{sync::atomic::Ordering, time::Instant};
use tracing::warn;

impl TransportHandle {
    /// Capture the last reliable admission committed for this exact session.
    /// Admission publishes the generation only after every fragment has been queued.
    pub fn reliable_fence(&self, session: &PeerSession) -> Option<u64> {
        if !self.is_current_session(session) || session.state.read_gate.is_closed() {
            return None;
        }
        Some(session.state.admitted_generation.load(Ordering::Acquire))
    }

    /// Count packets still awaiting an ACK at a stalled session fence, grouped by
    /// application channel and delivery method. Later admissions are excluded.
    pub fn unacknowledged_through(
        &self,
        session: &PeerSession,
        generation: u64,
    ) -> Vec<(u8, DeliveryMethod, usize)> {
        let pending = session.state.pending_reliable.lock();
        let mut channels = pending
            .iter()
            .filter_map(|(&id, queue)| {
                let count = queue
                    .iter()
                    .filter(|p| p.completion_generation <= generation)
                    .count();
                (count > 0).then(|| (id / 4, DeliveryMethod::from_channel_id(id), count))
            })
            .collect::<Vec<_>>();
        channels.sort_unstable_by_key(|(channel, method, _)| (*channel, *method as u8));
        channels
    }

    /// Test the queued, in-flight and staged work through one session's admission boundary.
    /// Taking the send turn covers the brief interval when a packet is between these queues.
    pub fn reliable_idle_through(&self, session: &PeerSession, generation: u64) -> bool {
        if session.state.read_gate.is_closed() || !self.is_current_session(session) {
            return true;
        }
        // Both send loops release this guard after a nonblocking socket attempt. Contention
        // alone must never be mistaken for an unacknowledged packet at the leave deadline.
        let _send_turn = session.state.reliable_send_turn.lock();
        if session
            .state
            .pending_datagrams
            .lock()
            .iter()
            .any(|datagram| datagram.oldest_generation <= generation)
        {
            return false;
        }
        let pending = session.state.pending_reliable.lock();
        if pending.values().any(|queue| {
            queue
                .front()
                .is_some_and(|packet| packet.completion_generation <= generation)
        }) {
            return false;
        }
        drop(pending);
        session
            .state
            .outgoing_reliable
            .lock()
            .values()
            .all(|queue| {
                queue
                    .front()
                    .is_none_or(|payload| payload.completion_generation > generation)
            })
    }

    /// Queue reliable ordered data synchronously for a captured connection.
    /// Callers can hold a payload lifetime guard through admission so that a
    /// concurrent cancellation cannot overtake this send.
    pub fn queue_reliable_ordered_session(
        &self,
        session: &PeerSession,
        channel: u8,
        payload: &[u8],
    ) -> bool {
        self.queue_reliable_ordered_fenced(session, channel, payload)
            .is_some()
    }

    /// Admit a message and return its exact completion boundary in this session.
    pub fn queue_reliable_ordered_fenced(
        &self,
        session: &PeerSession,
        channel: u8,
        payload: &[u8],
    ) -> Option<u64> {
        let _lease = session.try_read_lease()?;
        if !self.is_current_session(session) {
            return None;
        }
        enqueue_reliable_batch_fenced(
            &session.state,
            &[(channel, DeliveryMethod::ReliableOrdered, payload)],
        )
    }
}

#[cfg(test)]
pub(super) fn record_pending_reliable(
    state: &PeerState,
    channel_id: u8,
    sequence: u16,
    bytes: Vec<u8>,
    stats: Option<&TransportStats>,
) -> bool {
    record_pending_reliable_at_generation(state, channel_id, sequence, bytes, 0, stats, |_| {})
}

/// Check the window budget before framing the borrowed bytes, then retain the
/// original packet for retransmission. Frames are flushed only after admission returns.
pub(super) fn record_pending_reliable_at_generation(
    state: &PeerState,
    channel_id: u8,
    sequence: u16,
    bytes: Vec<u8>,
    completion_generation: u64,
    stats: Option<&TransportStats>,
    frame: impl FnOnce(&[u8]),
) -> bool {
    let mut pending = state.pending_reliable.lock();
    if state.pending_total.load(Ordering::Relaxed) >= MAX_PENDING_RELIABLE_PER_PEER {
        // Never evict an unacknowledged packet to make room. Its sequence anchors the
        // receiver's send window; silently deleting it can permanently stall that channel.
        return false;
    }
    frame(&bytes);
    pending
        .entry(channel_id)
        .or_default()
        .push_back(PendingReliable {
            sequence,
            completion_generation,
            bytes,
            last_sent: Instant::now(),
        });
    state.pending_total.fetch_add(1, Ordering::Relaxed);
    drop(pending);
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_window_fills.fetch_add(1, Ordering::Relaxed);
    }
    state.reliable_active.store(true, Ordering::Release);
    true
}

pub(super) fn is_reliable_delivery(delivery: DeliveryMethod) -> bool {
    matches!(
        delivery,
        DeliveryMethod::ReliableUnordered
            | DeliveryMethod::ReliableOrdered
            | DeliveryMethod::ReliableSequenced
    )
}

/// Number of new sequence values that fit before the LiteNetLib send-window span reaches 128.
/// The oldest unacknowledged packet, not the number of outstanding packets, anchors the window:
/// an ACK for sequence 1 cannot make room for sequence 128 while sequence 0 is still missing.
pub(super) fn reliable_window_capacity(next_sequence: u16, oldest_unacked: Option<u16>) -> usize {
    let window_start = oldest_unacked.unwrap_or(next_sequence);
    let span = relative_sequence(next_sequence, window_start);
    if !(0..=DEFAULT_WINDOW_SIZE as i32).contains(&span) {
        return 0;
    }
    DEFAULT_WINDOW_SIZE - span as usize
}

#[cfg(test)]
pub(super) fn dequeue_reliable_window(
    next_sequence: u16,
    pending: &VecDeque<PendingReliable>,
    outgoing: &mut VecDeque<OutgoingReliable>,
    max_count: usize,
) -> Vec<OutgoingReliable> {
    let capacity =
        reliable_window_capacity(next_sequence, pending.front().map(|item| item.sequence));
    let count = capacity.min(outgoing.len()).min(max_count);
    (0..count).filter_map(|_| outgoing.pop_front()).collect()
}

/// Payloads beyond the LiteNetLib fragment limit never occur on a healthy peer, so the drop
/// log stays out of the reliable enqueue path.
#[cold]
fn cold_drop_oversized_reliable(total_fragments: usize) {
    warn!(
        "dropping reliable payload requiring {total_fragments} fragments; transport limit is {}",
        MAX_INCOMING_FRAGMENT_PARTS
    );
}

pub(super) fn enqueue_reliable_payload(
    state: &PeerState,
    channel: u8,
    delivery: DeliveryMethod,
    payload: &[u8],
) -> bool {
    enqueue_reliable_batch(state, &[(channel, delivery, payload)])
}

/// Reserve both queue budgets for an entire same-peer reliable batch before publishing any
/// payload or fragment. `outgoing_reliable` serializes the check-and-reserve with other
/// producers, so a rejected batch leaves queue contents, counters, and fragment IDs untouched.
pub(super) fn enqueue_reliable_batch(
    state: &PeerState,
    packets: &[(u8, DeliveryMethod, &[u8])],
) -> bool {
    enqueue_reliable_batch_fenced(state, packets).is_some()
}

fn enqueue_reliable_batch_fenced(
    state: &PeerState,
    packets: &[(u8, DeliveryMethod, &[u8])],
) -> Option<u64> {
    if packets.is_empty() {
        return Some(state.admitted_generation.load(Ordering::Acquire));
    }

    let mtu = state.confirmed_mtu.load(Ordering::Relaxed);
    let fragment_payload_size = mtu - LITENETLIB_FRAGMENTED_HEADER_SIZE;
    let mut plan = Vec::with_capacity(packets.len());
    let mut batch_bytes = 0usize;
    let mut batch_packets = 0usize;
    for &(channel, delivery, payload) in packets {
        if !is_reliable_delivery(delivery) || payload.len() > MAX_QUEUED_RELIABLE_BYTES_PER_PEER {
            return None;
        }
        let fragmented = payload.len() + LITENETLIB_CHANNELED_HEADER_SIZE > mtu
            && matches!(
                delivery,
                DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered
            );
        let fragment_count = if fragmented {
            payload.len().div_ceil(fragment_payload_size)
        } else {
            1
        };
        if fragmented
            && (payload.len() > MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES
                || fragment_count > MAX_INCOMING_FRAGMENT_PARTS)
        {
            cold_drop_oversized_reliable(fragment_count);
            return None;
        }
        batch_bytes = batch_bytes.saturating_add(payload.len());
        batch_packets = batch_packets.saturating_add(fragment_count);
        plan.push((
            DeliveryMethod::channel_id(channel, delivery),
            payload,
            fragmented,
            fragment_count,
        ));
    }
    if batch_bytes > MAX_QUEUED_RELIABLE_BYTES_PER_PEER {
        return None;
    }

    let mut outgoing = state.outgoing_reliable.lock();
    if state
        .queued_reliable_bytes
        .load(Ordering::Relaxed)
        .saturating_add(batch_bytes)
        > MAX_QUEUED_RELIABLE_BYTES_PER_PEER
        || state
            .queued_reliable_packets
            .load(Ordering::Relaxed)
            .saturating_add(batch_packets)
            > MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
    {
        return None;
    }

    // outgoing serializes admission. All fragments in this atomic batch share its boundary.
    let completion_generation = state.admitted_generation.load(Ordering::Relaxed) + 1;
    for (channel_id, payload, fragmented, fragment_count) in plan {
        let queue = outgoing.entry(channel_id).or_default();
        if !fragmented {
            queue.push_back(OutgoingReliable {
                completion_generation,
                payload: payload.to_vec(),
                fragment: None,
            });
            continue;
        }
        let fragment_id = state
            .next_fragment_id
            .fetch_add(1, Ordering::SeqCst)
            .wrapping_add(1);
        for (part, chunk) in payload.chunks(fragment_payload_size).enumerate() {
            queue.push_back(OutgoingReliable {
                completion_generation,
                payload: chunk.to_vec(),
                fragment: Some(ReliableFragment {
                    id: fragment_id,
                    part: part as u16,
                    total: fragment_count as u16,
                }),
            });
        }
    }
    state
        .queued_reliable_bytes
        .fetch_add(batch_bytes, Ordering::Relaxed);
    state
        .queued_reliable_packets
        .fetch_add(batch_packets, Ordering::Relaxed);
    state
        .admitted_generation
        .store(completion_generation, Ordering::Release);
    state.reliable_active.store(true, Ordering::Release);
    Some(completion_generation)
}
