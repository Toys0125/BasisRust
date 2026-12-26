use super::test_peer_state;
use crate::peer::PeerState;
use crate::reliable::ack::{process_ack, queue_ack, queue_reliable_sequenced_ack};
use crate::reliable::send::{
    build_outbound_packet, build_queued_reliable_packet, dequeue_reliable_window,
    record_pending_reliable, OutgoingReliable, PendingReliable,
};
use crate::reliable::MAX_PENDING_RELIABLE_PER_PEER;
use crate::wire::{
    ack_bit, build_ack_packet, build_reliable_sequenced_ack, relative_sequence,
    reliable_window_capacity, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE, MAX_SEQUENCE,
};
use basis_protocol::channels;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// Regression: an ACK must release exactly the packets it covers, from the oldest
/// outwards, and must never release a packet that is still in flight. A single wrong bit
/// here silently corrupts the reliable window for the life of the connection.
#[test]
fn ack_releases_only_acknowledged_prefix_of_the_window() {
    let state = test_peer_state(11);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    for sequence in 0..10u16 {
        state
            .send
            .pending_reliable
            .lock()
            .entry(channel_id)
            .or_default()
            .push_back(PendingReliable {
                completion_generation: 0,
                sequence,
                bytes: vec![sequence as u8],
                last_sent: Instant::now(),
            });
        state.send.pending_total.fetch_add(1, Ordering::Relaxed);
    }

    // Acknowledge sequences 0..=3 with the client's convention: `window_start` is the
    // oldest sequence the window covers and bits are set at `sequence % WINDOW_SIZE`.
    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack.extend_from_slice(&[0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
    for sequence in 0..=3u16 {
        let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
        ack[4 + bit / 8] |= 1 << (bit % 8);
    }
    ack[1..3].copy_from_slice(&0u16.to_le_bytes());
    process_ack(&state, &ack, None);

    let pending = state.send.pending_reliable.lock();
    let queue = &pending[&channel_id];
    assert_eq!(
        queue.len(),
        6,
        "only the acknowledged prefix may be released"
    );
    assert_eq!(
        queue.iter().map(|item| item.sequence).collect::<Vec<_>>(),
        vec![4, 5, 6, 7, 8, 9]
    );
}

#[test]
fn ack_out_of_order_does_not_release_newer_packets() {
    let state = test_peer_state(12);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    for sequence in 0..5u16 {
        state
            .send
            .pending_reliable
            .lock()
            .entry(channel_id)
            .or_default()
            .push_back(PendingReliable {
                completion_generation: 0,
                sequence,
                bytes: vec![sequence as u8],
                last_sent: Instant::now(),
            });
        state.send.pending_total.fetch_add(1, Ordering::Relaxed);
    }

    // An ACK for a sequence the peer has not reached yet must not disturb the window.
    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack.extend_from_slice(&[0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
    let bit = 9usize % DEFAULT_WINDOW_SIZE;
    ack[4 + bit / 8] |= 1 << (bit % 8);
    ack[1..3].copy_from_slice(&9u16.to_le_bytes());
    process_ack(&state, &ack, None);

    assert_eq!(state.send.pending_reliable.lock()[&channel_id].len(), 5);
}

#[test]
fn reliable_sequenced_ack_bytes_match_csharp_header_only_semantics() {
    let peer = test_peer_state(19);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);

    assert_eq!(
        queue_reliable_sequenced_ack(&peer, channel_id, 1),
        Some((1, true))
    );
    assert_eq!(
        build_reliable_sequenced_ack(2, channel_id, 1),
        [PacketProperty::Ack as u8 | (2 << 5), 1, 0, channel_id]
    );
    assert_eq!(
        queue_reliable_sequenced_ack(&peer, channel_id, 1),
        Some((1, false)),
        "a duplicate re-ACKs the current remote sequence"
    );
    assert_eq!(
        queue_reliable_sequenced_ack(&peer, channel_id, 0),
        Some((1, false)),
        "an older update does not move the sequenced ACK backward"
    );
    assert_eq!(
        queue_reliable_sequenced_ack(&peer, channel_id, MAX_SEQUENCE),
        None,
        "the C# rejects sequence values outside 0..32768"
    );

    peer.receive
        .remote_sequenced_sequence
        .lock()
        .insert(channel_id, MAX_SEQUENCE - 1);
    assert_eq!(
        queue_reliable_sequenced_ack(&peer, channel_id, 0),
        Some((0, true)),
        "the ACK sequence advances correctly across 32767 to 0"
    );
}

#[test]
fn reliable_sequenced_starts_at_one_and_ack_zero_cannot_retire_it() {
    let peer = test_peer_state(24);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
    let built = build_queued_reliable_packet(
        &peer,
        channel_id,
        OutgoingReliable {
            completion_generation: 0,
            payload: vec![0x5a],
            fragment: None,
        },
    );

    assert_eq!(built.sequence, 1);
    assert_eq!(
        u16::from_le_bytes([built.bytes[1], built.bytes[2]]),
        1,
        "LiteNetLib SequencedChannel increments before its first send"
    );

    record_pending_reliable(&peer, channel_id, built.sequence, built.bytes, None);
    let ack_zero = [PacketProperty::Ack as u8, 0, 0, channel_id];
    process_ack(&peer, &ack_zero, None);
    assert_eq!(
        peer.send.pending_total.load(Ordering::Relaxed),
        1,
        "the receiver's initial ACK sequence 0 must not retire the first real update"
    );

    let ack_one = [PacketProperty::Ack as u8, 1, 0, channel_id];
    process_ack(&peer, &ack_one, None);
    assert_eq!(peer.send.pending_total.load(Ordering::Relaxed), 0);

    let sequenced =
        build_outbound_packet(&peer, channels::CHAT, DeliveryMethod::Sequenced, &[0x33]);
    assert_eq!(
        u16::from_le_bytes([sequenced.bytes[1], sequenced.bytes[2]]),
        1,
        "unreliable Sequenced uses the same C# SequencedChannel numbering"
    );
}

#[test]
fn dirty_ack_keeps_peer_reliable_active_until_it_is_flushed() {
    let peer = test_peer_state(25);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    assert!(!peer.reliable_active.load(Ordering::Acquire));
    queue_ack(&peer, channel_id, 0);
    assert!(peer.reliable_active.load(Ordering::Acquire));

    peer.refresh_reliable_active();
    assert!(
        peer.reliable_active.load(Ordering::Acquire),
        "dirty ACK work must keep the dispatch loop visiting this peer"
    );

    peer.receive
        .outgoing_acks
        .lock()
        .get_mut(&channel_id)
        .unwrap()
        .dirty = false;
    peer.refresh_reliable_active();
    assert!(!peer.reliable_active.load(Ordering::Acquire));
}

#[test]
fn pending_overflow_preserves_unacknowledged_packets() {
    let peer = test_peer_state(26);
    let base = Instant::now();

    {
        let mut pending = peer.send.pending_reliable.lock();
        for channel_id in 0..32u8 {
            let queue = pending.entry(channel_id).or_default();
            for sequence in 0..DEFAULT_WINDOW_SIZE as u16 {
                queue.push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![channel_id, sequence as u8],
                    last_sent: base
                        + Duration::from_millis(channel_id as u64)
                        + Duration::from_micros(sequence as u64),
                });
            }
        }
    }
    peer.send
        .pending_total
        .store(MAX_PENDING_RELIABLE_PER_PEER, Ordering::Relaxed);

    record_pending_reliable(&peer, 250, 0, vec![0xaa], None);

    let pending = peer.send.pending_reliable.lock();
    let actual_total: usize = pending.values().map(VecDeque::len).sum();
    assert_eq!(actual_total, MAX_PENDING_RELIABLE_PER_PEER);
    assert_eq!(
        peer.send.pending_total.load(Ordering::Relaxed),
        actual_total,
        "the O(1) counter must stay equal to the actual queue population"
    );
    assert_eq!(pending[&0].len(), DEFAULT_WINDOW_SIZE);
    for channel_id in 1..32u8 {
        assert_eq!(
            pending[&channel_id].len(),
            DEFAULT_WINDOW_SIZE,
            "searching for the oldest packet must not pop other channel fronts"
        );
    }
    assert!(!pending.contains_key(&250));
}

#[test]
fn invalid_inbound_reliable_sequence_does_not_dirty_an_ack_window() {
    let peer = test_peer_state(20);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    queue_ack(&peer, channel_id, MAX_SEQUENCE);
    assert!(peer.receive.outgoing_acks.lock().is_empty());
    assert!(!peer.reliable_active.load(Ordering::Acquire));
}

/// Regression: ACKs are individual UDP datagrams, so any one of them can be dropped. If
/// only a prefix were released, one lost ACK would pin the oldest packet forever, every
/// later ACK would compare negative against it, and the send window would deadlock
/// permanently -- the queue would grow without bound while retransmits ran flat out.
///
/// This reproduces that: skip the ACK for sequence 0, then deliver the rest, and require
/// the window to keep opening.
#[test]
fn a_single_dropped_ack_does_not_deadlock_the_window() {
    let state = test_peer_state(13);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    for sequence in 0..8u16 {
        state
            .send
            .pending_reliable
            .lock()
            .entry(channel_id)
            .or_default()
            .push_back(PendingReliable {
                completion_generation: 0,
                sequence,
                bytes: vec![sequence as u8],
                last_sent: Instant::now(),
            });
        state.send.pending_total.fetch_add(1, Ordering::Relaxed);
    }

    // The C# client never observes sequence 0, but observes 1..=7, and its window slides
    // past 0 on arrival -- so its ACK covers 1..=7 and nothing acknowledges sequence 0.
    let mut reference = CsReliableChannel::default();
    for sequence in 1..8u16 {
        assert!(reference.process(sequence));
    }
    let (window_start, bits) = reference.encode_ack().unwrap();
    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack.extend_from_slice(&bits);
    ack[1..3].copy_from_slice(&window_start.to_le_bytes());
    process_ack(&state, &ack, None);

    let remaining = state
        .send
        .pending_reliable
        .lock()
        .get(&channel_id)
        .map(VecDeque::len)
        .unwrap_or(0);
    assert_eq!(
        remaining, 1,
        "only the unacknowledged packet may remain; a dropped ACK must not stall the window"
    );
    assert_eq!(state.send.pending_total.load(Ordering::Relaxed), 1);
}

/// An ACK produced by the C# reference must release exactly the sequences it covers, once
/// the window has slid well past the start of the sequence space.
///
/// This is the interop proof in the decode direction: the Unity client's own ACK encoding,
/// fed to the server's `process_ack`, has to drain the window regardless of where in the
/// sequence space the channel has got to. The state here is the one a real connection is
/// actually in -- the client has received 0..=200 (bar one lost packet), so earlier ACKs
/// already released everything below 195, and this ACK is what releases the tail.
#[test]
fn csharp_reference_ack_releases_its_sequences_at_large_offsets() {
    let state = test_peer_state(21);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    // Only the tail is still in flight, because the earlier ACKs released the rest.
    for sequence in 195..=200u16 {
        state
            .send
            .pending_reliable
            .lock()
            .entry(channel_id)
            .or_default()
            .push_back(PendingReliable {
                completion_generation: 0,
                sequence,
                bytes: vec![sequence as u8],
                last_sent: Instant::now(),
            });
        state.send.pending_total.fetch_add(1, Ordering::Relaxed);
    }

    // The C# received everything except sequence 198.
    let mut reference = CsReliableChannel::default();
    for sequence in (0..=200u16).filter(|s| *s != 198) {
        assert!(reference.process(sequence));
    }
    let (window_start, bits) = reference.encode_ack().expect("channel has seen packets");
    assert_eq!(
        window_start, 73,
        "the reference window must have slid off a 128 boundary for this test to mean anything"
    );

    let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack.extend_from_slice(&bits);
    ack[1..3].copy_from_slice(&window_start.to_le_bytes());
    process_ack(&state, &ack, None);

    let remaining = state
        .send
        .pending_reliable
        .lock()
        .get(&channel_id)
        .map(VecDeque::len)
        .unwrap_or(0);
    assert_eq!(
        remaining, 1,
        "a C#-shaped windowed ACK must release the sequences it covers regardless of the \
             absolute sequence values"
    );
}

/// The reverse direction: the ACKs the server emits must be byte-identical to what the C#
/// would emit. A Unity client cannot drain its own send window otherwise, and this is the
/// only thing that catches it -- decode-side tests pass either way.
#[test]
fn outgoing_acks_match_the_csharp_reference_byte_for_byte() {
    const COUNT: u16 = 201;
    let state = test_peer_state(22);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    let mut reference = CsReliableChannel::default();
    for sequence in 0..COUNT {
        queue_ack(&state, channel_id, sequence);
        reference.process(sequence);
    }
    let (expected_start, expected_bits) = reference.encode_ack().unwrap();
    let packet = {
        let acks = state.receive.outgoing_acks.lock();
        let ack = &acks[&channel_id];
        build_ack_packet(0, channel_id, ack.window_start, &ack.bits)
    };
    assert_eq!(
        &packet[1..3],
        &expected_start.to_le_bytes(),
        "ACK header window start must match the C#"
    );
    assert_eq!(
        &packet[4..],
        &expected_bits[..],
        "ACK bit set must match the C# byte for byte"
    );
}

/// Compare complete ACKs with scenarios S1 through S5 and S7 in `scripts/interop/Program.cs`.
/// The harness runs the vendored LiteNetLib `ReliableChannel.cs` with a stub peer.
/// Regenerate the expected wire bytes with `dotnet run --project scripts/interop`.
#[test]
fn outgoing_acks_match_golden_vectors_from_the_csharp() {
    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }
    fn ack_for(state: &PeerState, channel_id: u8) -> String {
        let acks = state.receive.outgoing_acks.lock();
        let ack = &acks[&channel_id];
        hex(&build_ack_packet(
            0,
            channel_id,
            ack.window_start,
            &ack.bits,
        ))
    }

    // Six contiguous from zero: the window never slides, so it stays at 0.
    let state = test_peer_state(31);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    for sequence in 0..6u16 {
        queue_ack(&state, channel_id, sequence);
    }
    assert_eq!(
        ack_for(&state, channel_id),
        "0200004a3f00000000000000000000000000000000"
    );

    // 201 contiguous with 198 lost. The window slides twice to 73, which is not a multiple
    // of 128, and bit 70 stays clear. This is the case that separates absolute bit indexing
    // from window-relative indexing, and it is why a lone client can look fine while the
    // window wedges under load.
    let state = test_peer_state(32);
    for sequence in (0..=200u16).filter(|s| *s != 198) {
        queue_ack(&state, channel_id, sequence);
    }
    assert_eq!(
        ack_for(&state, channel_id),
        "0249004affffffffffffffffbfffffffffffffff00"
    );

    // Out of order with unfilled gaps: the window start must not move.
    let state = test_peer_state(33);
    for sequence in [0u16, 1, 2, 5, 6, 9] {
        queue_ack(&state, channel_id, sequence);
    }
    assert_eq!(
        ack_for(&state, channel_id),
        "0200004a6702000000000000000000000000000000"
    );

    // An arrival from beyond the window slides it by the minimum, landing the newcomer on
    // the top bit rather than jumping the start to it.
    let state = test_peer_state(34);
    for sequence in 0..4u16 {
        queue_ack(&state, channel_id, sequence);
    }
    queue_ack(&state, channel_id, DEFAULT_WINDOW_SIZE as u16 + 3);
    assert_eq!(
        ack_for(&state, channel_id),
        "0204004a0800000000000000000000000000000000"
    );

    // Retransmits of sequences still inside the window must stay acknowledged. A window that
    // slid on contiguous arrivals would strand the sender's oldest packet for good.
    let state = test_peer_state(35);
    for sequence in 0..8u16 {
        queue_ack(&state, channel_id, sequence);
    }
    queue_ack(&state, channel_id, 0);
    queue_ack(&state, channel_id, 3);
    assert_eq!(
        ack_for(&state, channel_id),
        "0200004aff00000000000000000000000000000000"
    );

    // S7. The sender can still recover sequence zero after sequence one
    // arrives first. Both ACKs must refer to the original window.
    let state = test_peer_state(36);
    queue_ack(&state, channel_id, 1);
    assert_eq!(
        ack_for(&state, channel_id),
        "0200004a0200000000000000000000000000000000"
    );
    queue_ack(&state, channel_id, 0);
    assert_eq!(
        ack_for(&state, channel_id),
        "0200004a0300000000000000000000000000000000"
    );
}

/// The decode direction, pinned to what the C# actually accepts.
///
/// Captured the same way: with 128 packets in flight and the sender's window start moved to
/// 64 by a first ACK, the C# drains completely on an ACK whose bits are absolute
/// (`sequence % 128`) and drains **nothing** on the same coverage expressed relative to the
/// window start. Reading those bits the second way is a silent stall, not a visible error,
/// which is why it is worth asserting.
#[test]
fn decoding_matches_what_the_csharp_accepts() {
    fn ack(channel_id: u8, window_start: u16, first: u16, last: u16) -> Vec<u8> {
        let mut bits = vec![0u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2];
        for sequence in first..=last {
            let index = sequence as usize % DEFAULT_WINDOW_SIZE;
            bits[index / 8] |= 1 << (index % 8);
        }
        let mut packet = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
        packet.extend_from_slice(&bits);
        packet[1..3].copy_from_slice(&window_start.to_le_bytes());
        packet
    }
    fn queue(state: &PeerState, channel_id: u8, from: u16, to: u16) {
        for sequence in from..=to {
            state
                .send
                .pending_reliable
                .lock()
                .entry(channel_id)
                .or_default()
                .push_back(PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![sequence as u8],
                    last_sent: Instant::now(),
                });
            state.send.pending_total.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn remaining(state: &PeerState, channel_id: u8) -> usize {
        state
            .send
            .pending_reliable
            .lock()
            .get(&channel_id)
            .map(VecDeque::len)
            .unwrap_or(0)
    }

    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let malformed = test_peer_state(38);
    queue(&malformed, channel_id, 0, 1);
    let valid_ack = ack(channel_id, 0, 0, 0);
    process_ack(&malformed, &valid_ack[..valid_ack.len() - 1], None);
    let mut overlong_ack = valid_ack.clone();
    overlong_ack.push(0);
    process_ack(&malformed, &overlong_ack, None);
    process_ack(&malformed, &ack(channel_id, MAX_SEQUENCE, 0, 0), None);
    assert_eq!(
        remaining(&malformed, channel_id),
        2,
        "the C# rejects malformed sizes and sequence values outside 0..32768"
    );

    // C# limits the send window by sequence span, not by the number of packets that still
    // need retransmission. ACKing 1..=127 while 0 is missing must not permit sequence 128.
    let hole = test_peer_state(39);
    queue(&hole, channel_id, 0, 127);
    process_ack(&hole, &ack(channel_id, 0, 1, 127), None);
    let mut outgoing = VecDeque::from([
        OutgoingReliable {
            completion_generation: 0,
            payload: vec![1],
            fragment: None,
        },
        OutgoingReliable {
            completion_generation: 0,
            payload: vec![2],
            fragment: None,
        },
    ]);
    {
        let pending = hole.send.pending_reliable.lock();
        let drained =
            dequeue_reliable_window(128, &pending[&channel_id], &mut outgoing, usize::MAX);
        assert!(drained.is_empty());
        assert_eq!(
            outgoing.len(),
            2,
            "the hole keeps the full sequence span occupied"
        );
    }
    process_ack(&hole, &ack(channel_id, 0, 0, 127), None);
    {
        let pending = hole.send.pending_reliable.lock();
        let drained = dequeue_reliable_window(128, &VecDeque::new(), &mut outgoing, usize::MAX);
        assert_eq!(
            drained.len(),
            2,
            "covering sequence 0 opens the queued window"
        );
        assert!(outgoing.is_empty());
        assert!(pending.get(&channel_id).is_none_or(VecDeque::is_empty));
    }
    assert_eq!(reliable_window_capacity(0, Some(MAX_SEQUENCE - 1)), 127);

    // A delayed duplicate ACK for the original 0..=9 window is still a valid ACK header
    // after the local start has advanced to 10, but its repeated low bits must not alias and
    // release the newly sent 128..=137 packets. C# stops scanning at relative sequence 128.
    let delayed = test_peer_state(40);
    queue(&delayed, channel_id, 0, 127);
    let old_ack = ack(channel_id, 0, 0, 9);
    process_ack(&delayed, &old_ack, None);
    assert_eq!(reliable_window_capacity(128, Some(10)), 10);
    queue(&delayed, channel_id, 128, 137);
    process_ack(&delayed, &old_ack, None);
    let pending = delayed.send.pending_reliable.lock();
    let delayed_queue = &pending[&channel_id];
    assert!(delayed_queue.iter().any(|item| item.sequence == 128));
    assert!(delayed_queue.iter().any(|item| item.sequence == 137));
    drop(pending);

    let absolute = test_peer_state(36);
    queue(&absolute, channel_id, 0, 127);
    process_ack(&absolute, &ack(channel_id, 0, 0, 63), None);
    process_ack(&absolute, &ack(channel_id, 64, 64, 127), None);
    assert_eq!(
        remaining(&absolute, channel_id),
        0,
        "absolute bits must drain the window"
    );

    // Same coverage, bits placed relative to the window start. The C# releases nothing here.
    let relative = test_peer_state(37);
    queue(&relative, channel_id, 0, 127);
    process_ack(&relative, &ack(channel_id, 0, 0, 63), None);
    process_ack(&relative, &ack(channel_id, 64, 0, 63), None);
    assert_eq!(remaining(&relative, channel_id), 64);
}

#[test]
fn reliable_sequenced_ack_uses_header_only_and_retires_superseded_records() {
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableSequenced);
    let peer = test_peer_state(7);
    {
        let mut pending = peer.send.pending_reliable.lock();
        pending.insert(
            channel_id,
            (8..=10)
                .map(|sequence| PendingReliable {
                    completion_generation: 0,
                    sequence,
                    bytes: vec![PacketProperty::Channeled as u8, 0, 0, channel_id],
                    last_sent: Instant::now(),
                })
                .collect(),
        );
    }
    peer.send.pending_total.store(3, Ordering::Relaxed);

    // LiteNetLib's reliable SequencedChannel ACK packet has only its 4-byte header. An ACK
    // for sequence 9 supersedes older updates but leaves already-sent newer sequence 10.
    let mut ack = vec![PacketProperty::Ack as u8, 9, 0, channel_id];
    process_ack(&peer, &ack, None);
    assert_eq!(peer.send.pending_total.load(Ordering::Relaxed), 1);
    assert_eq!(
        peer.send.pending_reliable.lock()[&channel_id]
            .iter()
            .map(|item| item.sequence)
            .collect::<Vec<_>>(),
        vec![10]
    );

    // Header-only shape is specific to ReliableSequenced. A future ACK cannot retire any
    // in-flight work, and an overlong ACK is rejected before window processing.
    ack[1..3].copy_from_slice(&11u16.to_le_bytes());
    process_ack(&peer, &ack, None);
    assert_eq!(peer.send.pending_total.load(Ordering::Relaxed), 1);
    ack[1..3].copy_from_slice(&MAX_SEQUENCE.to_le_bytes());
    process_ack(&peer, &ack, None);
    assert_eq!(peer.send.pending_total.load(Ordering::Relaxed), 1);
    ack[1..3].copy_from_slice(&10u16.to_le_bytes());
    ack.push(0);
    process_ack(&peer, &ack, None);
    assert_eq!(peer.send.pending_total.load(Ordering::Relaxed), 1);
}

/// When a packet arrives from beyond the window, LiteNetLib slides the window by the
/// minimum needed to bring the newcomer back inside -- the new sequence lands on the top
/// bit, and the window start does *not* jump to it -- clearing the bits left behind.
#[test]
fn outgoing_ack_window_slides_exactly_like_the_csharp() {
    let state = test_peer_state(23);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    let mut reference = CsReliableChannel::default();
    for sequence in 0..4u16 {
        queue_ack(&state, channel_id, sequence);
        reference.process(sequence);
    }
    // Far enough ahead to force a slide.
    let jumped = DEFAULT_WINDOW_SIZE as u16 + 3;
    queue_ack(&state, channel_id, jumped);
    reference.process(jumped);

    let (expected_start, expected_bits) = reference.encode_ack().unwrap();
    let acks = state.receive.outgoing_acks.lock();
    let ack = &acks[&channel_id];
    assert_eq!(ack.window_start, expected_start);
    assert_eq!(
        ack.bits.as_slice(),
        expected_bits.as_slice(),
        "the slid window and its cleared bits must match the C#"
    );
    assert_eq!(
        expected_start, 4,
        "sliding brings the newcomer to the top of the window, it does not jump to it"
    );
    assert!(
        ack_bit(&ack.bits, jumped as usize % DEFAULT_WINDOW_SIZE),
        "the sequence that forced the slide is acknowledged at its absolute index"
    );
}

/// A literal transcription of the receive side of LiteNetLib's C# `ReliableChannel`
/// (`Packages/com.basis.server/LiteNetLib/ReliableChannel.cs`), kept here as the reference
/// implementation the Rust transport is held to.
///
/// Having the C# semantics written out beside the Rust means the wire format is pinned to
/// what the Unity client actually does, rather than to this codebase's assumptions about
/// it. The two things that are easy to get wrong, and that this pins down, are:
///
/// - ACK bits are **absolute** (`seq % 128`), not offsets from the window start. The window
///   start travels in the header only so the sender can bound-check the packet.
/// - The window slides only when a packet arrives from beyond it, so a retransmit inside
///   the window re-sets its bit and is acknowledged again.
#[derive(Default)]
pub(super) struct CsReliableChannel {
    /// `_remoteWindowStart`, and also `_outgoingAcks.Sequence`. Both start at 0 and move
    /// only by sliding.
    remote_window_start: u16,
    /// `_remoteSequence`: the next sequence expected in order.
    remote_sequence: u16,
    started: bool,
    bits: [u8; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
}

impl CsReliableChannel {
    /// C# `ReliableChannel.ProcessPacket`, non-ACK path. Returns whether the packet was
    /// newly received (a duplicate returns false but must still be acknowledged).
    pub(super) fn process(&mut self, sequence: u16) -> bool {
        if sequence >= MAX_SEQUENCE {
            return false; // "Bad sequence"
        }
        // Note there is no first-packet special case: the C# initialises `_remoteWindowStart`
        // and `_remoteSequence` to 0 in the constructor and every packet, including the
        // first, goes through the window logic below. Per-channel sequences start at 0 in
        // practice, so a channel never sees a sequence far from its own window start.
        let relate = relative_sequence(sequence, self.remote_window_start);
        let relate_seq = relative_sequence(sequence, self.remote_sequence);
        if relate_seq > DEFAULT_WINDOW_SIZE as i32 {
            return false; // "Bad sequence"
        }
        if relate < 0 {
            return false; // "Too old packet doesn't ack"
        }
        if relate >= (DEFAULT_WINDOW_SIZE * 2) as i32 {
            return false; // "Some very new packet"
        }
        if relate >= DEFAULT_WINDOW_SIZE as i32 {
            // "If very new - move window"
            let new_window_start =
                (self.remote_window_start as i32 + relate - DEFAULT_WINDOW_SIZE as i32 + 1) as u16
                    % MAX_SEQUENCE;
            while self.remote_window_start != new_window_start {
                let leaving = self.remote_window_start as usize % DEFAULT_WINDOW_SIZE;
                self.bits[leaving / 8] &= !(1 << (leaving % 8));
                self.remote_window_start = (self.remote_window_start + 1) % MAX_SEQUENCE;
            }
        }
        if self.get_bit(sequence) {
            return false; // "ReliableInOrder duplicate"
        }
        // `_mustSendAcks = true` -- the ACK goes out for duplicates too, which is what lets
        // a lost ACK recover.
        self.started = true;
        self.set_bit(sequence);
        if sequence == self.remote_sequence {
            self.remote_sequence = (self.remote_sequence + 1) % MAX_SEQUENCE;
        }
        true
    }

    fn get_bit(&self, sequence: u16) -> bool {
        let index = sequence as usize % DEFAULT_WINDOW_SIZE;
        self.bits[index / 8] & (1 << (index % 8)) != 0
    }

    fn set_bit(&mut self, sequence: u16) {
        let index = sequence as usize % DEFAULT_WINDOW_SIZE;
        self.bits[index / 8] |= 1 << (index % 8);
    }

    /// The ACK datagram the C# would send: the window start for the header, then the whole
    /// accumulated bit set.
    pub(super) fn encode_ack(&self) -> Option<(u16, Vec<u8>)> {
        if !self.started {
            return None;
        }
        Some((self.remote_window_start, self.bits.to_vec()))
    }
}
