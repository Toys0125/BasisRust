//! Reliable send queues, packet construction, send windows and session fences.
use crate::fragment::{MAX_INCOMING_FRAGMENT_PARTS, MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES};
use crate::peer::PeerState;
use crate::reliable::staging::try_peer_send_turn;
use crate::reliable::{
    MAX_PENDING_RELIABLE_PER_PEER, MAX_QUEUED_RELIABLE_BYTES_PER_PEER,
    MAX_QUEUED_RELIABLE_PACKETS_PER_PEER,
};
use crate::stats::TransportStats;
#[cfg(test)]
use crate::wire::reliable_window_capacity;
use crate::wire::{
    DeliveryMethod, PacketProperty, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, MAX_SEQUENCE,
};
use crate::{PeerSession, TransportHandle};
use basis_protocol::io::NetWriter;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::time::Instant;
use tracing::warn;

#[derive(Debug, Clone)]
pub(crate) struct PendingReliable {
    pub(crate) sequence: u16,
    pub(crate) completion_generation: u64,
    pub(crate) bytes: Vec<u8>,
    pub(crate) last_sent: Instant,
}

#[derive(Debug, Clone)]
pub(crate) struct OutgoingReliable {
    pub(crate) completion_generation: u64,
    pub(crate) payload: Vec<u8>,
    pub(crate) fragment: Option<ReliableFragment>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ReliableFragment {
    pub(crate) id: u16,
    pub(crate) part: u16,
    pub(crate) total: u16,
}

pub(crate) fn build_queued_reliable_packet(
    state: &PeerState,
    channel_id: u8,
    outgoing: OutgoingReliable,
) -> BuiltPacket {
    let sequence = if channel_id % 4 == DeliveryMethod::ReliableSequenced as u8 {
        next_sequenced_channel_sequence(&state.send.next_reliable_sequence, channel_id)
    } else {
        next_channel_sequence(&state.send.next_reliable_sequence, channel_id)
    };
    let header_size = if outgoing.fragment.is_some() {
        LITENETLIB_FRAGMENTED_HEADER_SIZE
    } else {
        LITENETLIB_CHANNELED_HEADER_SIZE
    };
    let mut writer = NetWriter::with_capacity(outgoing.payload.len() + header_size);
    let mut header = PacketProperty::Channeled as u8 | (state.connection_number << 5);
    if outgoing.fragment.is_some() {
        header |= 0x80;
    }
    writer.put_u8(header);
    writer.put_u16(sequence);
    writer.put_u8(channel_id);
    if let Some(fragment) = outgoing.fragment {
        writer.put_u16(fragment.id);
        writer.put_u16(fragment.part);
        writer.put_u16(fragment.total);
    }
    writer.put_bytes(&outgoing.payload);
    BuiltPacket {
        bytes: writer.into_vec(),
        completion_generation: outgoing.completion_generation,
        sequence,
        reliable_key: Some((channel_id, sequence)),
    }
}

pub(crate) struct BuiltPacket {
    pub(crate) bytes: Vec<u8>,
    pub(crate) completion_generation: u64,
    /// Assigned for reliable deliveries so the caller can record the in-flight entry without
    /// re-deriving it from `reliable_key`.
    pub(crate) sequence: u16,
    pub(crate) reliable_key: Option<(u8, u16)>,
}

pub(crate) fn build_outbound_packet(
    state: &PeerState,
    channel: u8,
    delivery: DeliveryMethod,
    payload: &[u8],
) -> BuiltPacket {
    match delivery {
        DeliveryMethod::Unreliable => {
            let mut writer = NetWriter::with_capacity(payload.len() + 2);
            writer.put_u8(PacketProperty::Unreliable as u8 | (state.connection_number << 5));
            writer.put_u8(channel);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence: 0,
                reliable_key: None,
            }
        }
        DeliveryMethod::Sequenced => {
            let channel_id = DeliveryMethod::channel_id(channel, delivery);
            let sequence =
                next_sequenced_channel_sequence(&state.send.next_sequenced_sequence, channel_id);
            let mut writer = NetWriter::with_capacity(payload.len() + 4);
            writer.put_u8(PacketProperty::Channeled as u8 | (state.connection_number << 5));
            writer.put_u16(sequence);
            writer.put_u8(channel_id);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence: 0,
                reliable_key: None,
            }
        }
        _ => {
            let channel_id = DeliveryMethod::channel_id(channel, delivery);
            let sequence = next_channel_sequence(&state.send.next_reliable_sequence, channel_id);
            let mut writer = NetWriter::with_capacity(payload.len() + 4);
            writer.put_u8(PacketProperty::Channeled as u8 | (state.connection_number << 5));
            writer.put_u16(sequence);
            writer.put_u8(channel_id);
            writer.put_bytes(payload);
            BuiltPacket {
                bytes: writer.into_vec(),
                completion_generation: 0,
                sequence,
                reliable_key: Some((channel_id, sequence)),
            }
        }
    }
}

fn next_channel_sequence(sequences: &parking_lot::Mutex<HashMap<u8, u16>>, channel_id: u8) -> u16 {
    let mut sequences = sequences.lock();
    let sequence = sequences.entry(channel_id).or_insert(0);
    let current = *sequence;
    *sequence = sequence.wrapping_add(1) % MAX_SEQUENCE;
    current
}

fn next_sequenced_channel_sequence(
    sequences: &parking_lot::Mutex<HashMap<u8, u16>>,
    channel_id: u8,
) -> u16 {
    let mut sequences = sequences.lock();
    let sequence = sequences.entry(channel_id).or_insert(0);
    *sequence = sequence.wrapping_add(1) % MAX_SEQUENCE;
    *sequence
}

impl TransportHandle {
    /// Capture the last reliable admission committed for this exact session.
    /// Admission publishes the generation only after every fragment has been queued.
    pub fn reliable_fence(&self, session: &PeerSession) -> Option<u64> {
        if !self.is_current_session(session) || session.state.read_gate.is_closed() {
            return None;
        }
        Some(
            session
                .state
                .send
                .admitted_generation
                .load(Ordering::Acquire),
        )
    }

    /// Count packets still awaiting an ACK at a stalled session fence, grouped by
    /// application channel and delivery method. Later admissions are excluded.
    pub fn unacknowledged_through(
        &self,
        session: &PeerSession,
        generation: u64,
    ) -> Vec<(u8, DeliveryMethod, usize)> {
        let pending = session.state.send.pending_reliable.lock();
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
        let _send_turn = session.state.send.reliable_send_turn.lock();
        if session
            .state
            .send
            .pending_datagrams
            .lock()
            .iter()
            .any(|datagram| datagram.oldest_generation <= generation)
        {
            return false;
        }
        let pending = session.state.send.pending_reliable.lock();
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
            .send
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
pub(crate) fn record_pending_reliable(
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
pub(crate) fn record_pending_reliable_at_generation(
    state: &PeerState,
    channel_id: u8,
    sequence: u16,
    bytes: Vec<u8>,
    completion_generation: u64,
    stats: Option<&TransportStats>,
    frame: impl FnOnce(&[u8]),
) -> bool {
    let mut pending = state.send.pending_reliable.lock();
    if state.send.pending_total.load(Ordering::Relaxed) >= MAX_PENDING_RELIABLE_PER_PEER {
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
    state.send.pending_total.fetch_add(1, Ordering::Relaxed);
    drop(pending);
    if let Some(stats) = stats.filter(|stats| stats.extended_enabled.load(Ordering::Relaxed)) {
        stats.reliable_window_fills.fetch_add(1, Ordering::Relaxed);
    }
    state.mark_reliable_active();
    true
}

pub(crate) fn is_reliable_delivery(delivery: DeliveryMethod) -> bool {
    matches!(
        delivery,
        DeliveryMethod::ReliableUnordered
            | DeliveryMethod::ReliableOrdered
            | DeliveryMethod::ReliableSequenced
    )
}

#[cfg(test)]
pub(crate) fn dequeue_reliable_window(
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

pub(crate) fn enqueue_reliable_payload(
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
pub(crate) fn enqueue_reliable_batch(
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
        return Some(state.send.admitted_generation.load(Ordering::Acquire));
    }

    let mtu = state.control.confirmed_mtu.load(Ordering::Relaxed);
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

    let mut outgoing = state.send.outgoing_reliable.lock();
    if state
        .send
        .queued_reliable_bytes
        .load(Ordering::Relaxed)
        .saturating_add(batch_bytes)
        > MAX_QUEUED_RELIABLE_BYTES_PER_PEER
        || state
            .send
            .queued_reliable_packets
            .load(Ordering::Relaxed)
            .saturating_add(batch_packets)
            > MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
    {
        return None;
    }

    // outgoing serializes admission. All fragments in this atomic batch share its boundary.
    let completion_generation = state.send.admitted_generation.load(Ordering::Relaxed) + 1;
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
            .send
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
        .send
        .queued_reliable_bytes
        .fetch_add(batch_bytes, Ordering::Relaxed);
    state
        .send
        .queued_reliable_packets
        .fetch_add(batch_packets, Ordering::Relaxed);
    state
        .send
        .admitted_generation
        .store(completion_generation, Ordering::Release);
    state.mark_reliable_active();
    Some(completion_generation)
}

impl TransportHandle {
    /// Whether all reliable delivery has completed for this captured recipient.
    /// Lifecycle retirement must also cover ownership, resource and other reliable messages
    /// referencing a departed ID, because their channels are independent of the leave channel.
    /// Closed/replaced recipients resolve the barrier; a busy send turn conservatively does not.
    pub fn reliable_idle(&self, session: &PeerSession) -> bool {
        if session.state.read_gate.is_closed() || !self.is_current_session(session) {
            return true;
        }
        let Some(_send_turn) = try_peer_send_turn(&session.state) else {
            return false;
        };
        let datagrams = session.state.send.pending_datagrams.lock();
        let pending = session.state.send.pending_reliable.lock();
        let outgoing = session.state.send.outgoing_reliable.lock();
        datagrams.is_empty()
            && pending.values().all(VecDeque::is_empty)
            && outgoing.values().all(VecDeque::is_empty)
    }
}
