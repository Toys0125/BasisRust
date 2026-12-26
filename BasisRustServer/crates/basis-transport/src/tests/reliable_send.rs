use super::ack::CsReliableChannel;
use super::{collect_reliable_sequences, loopback_addr, packet_has_ack, test_peer_state};
use crate::fragment::MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES;
use crate::reliable::ack::{process_ack, queue_ack};
use crate::reliable::dispatch::{
    send_keepalive_pings, snapshot_active_peers, RELIABLE_RETRANSMIT_AFTER,
};
use crate::reliable::send::{
    build_queued_reliable_packet, enqueue_reliable_batch, enqueue_reliable_payload,
    record_pending_reliable, record_pending_reliable_at_generation, OutgoingReliable,
};
use crate::reliable::staging::{
    append_pending_datagrams, peer_send_turn, retry_peer_datagrams, try_peer_send_turn,
    MergedDatagramBuilder, StagedDatagram,
};
use crate::reliable::{
    MAX_PENDING_DATAGRAMS_PER_PEER, MAX_PENDING_DATAGRAM_BYTES_PER_PEER,
    MAX_QUEUED_RELIABLE_BYTES_PER_PEER, MAX_QUEUED_RELIABLE_PACKETS_PER_PEER,
};
use crate::wire::{
    ack_bit, build_ack_packet, DeliveryMethod, PacketProperty, ACK_BITMAP_SIZE,
    DEFAULT_WINDOW_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
    RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use crate::{ConnectionRequest, TransportError, TransportHandle};
use basis_protocol::channels;
use bytes::Bytes;
use dashmap::DashMap;
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::time;

#[tokio::test]
async fn reliable_idle_covers_queued_inflight_and_staged_packets() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    // Assemble state without races from background dispatch, as in queue-depth tests.
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    let session = handle.peer_session(peer.id).unwrap();
    let channel = channels::DISCONNECTION;
    let delivery = DeliveryMethod::ReliableOrdered;
    let channel_id = DeliveryMethod::channel_id(channel, delivery);
    assert!(handle.reliable_idle(&session));
    enqueue_reliable_payload(&peer, channel, delivery, &[7]);
    assert!(!handle.reliable_idle(&session));
    let turn = try_peer_send_turn(&peer).unwrap();
    let queued = peer
        .send
        .outgoing_reliable
        .lock()
        .get_mut(&channel_id)
        .unwrap()
        .pop_front()
        .unwrap();
    // This is the real dispatch gap: the outgoing queue is empty but the packet is local.
    assert!(!handle.reliable_idle(&session));
    let built = build_queued_reliable_packet(&peer, channel_id, queued);
    let sequence = built.sequence;
    record_pending_reliable(&peer, channel_id, sequence, built.bytes, None);
    drop(turn);
    assert!(!handle.reliable_idle(&session));
    let mut bits = [0; ACK_BITMAP_SIZE];
    let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
    bits[bit / 8] |= 1 << (bit % 8);
    process_ack(
        &peer,
        &build_ack_packet(peer.connection_number, channel_id, 0, &bits),
        None,
    );
    assert!(handle.reliable_idle(&session));
    let ownership_channel = channels::REMOVE_CURRENT_OWNER_REQUEST;
    let ownership_id = DeliveryMethod::channel_id(ownership_channel, delivery);
    enqueue_reliable_payload(&peer, ownership_channel, delivery, &[8]);
    assert!(
        !handle.reliable_idle(&session),
        "another reliable channel is still queued"
    );
    let ownership = peer
        .send
        .outgoing_reliable
        .lock()
        .get_mut(&ownership_id)
        .unwrap()
        .pop_front()
        .unwrap();
    let ownership = build_queued_reliable_packet(&peer, ownership_id, ownership);
    let ownership_sequence = ownership.sequence;
    record_pending_reliable(
        &peer,
        ownership_id,
        ownership_sequence,
        ownership.bytes,
        None,
    );
    assert!(
        !handle.reliable_idle(&session),
        "another reliable channel still awaits ACK"
    );
    let mut ownership_bits = [0; ACK_BITMAP_SIZE];
    let ownership_bit = ownership_sequence as usize % DEFAULT_WINDOW_SIZE;
    ownership_bits[ownership_bit / 8] |= 1 << (ownership_bit % 8);
    process_ack(
        &peer,
        &build_ack_packet(peer.connection_number, ownership_id, 0, &ownership_bits),
        None,
    );
    assert!(handle.reliable_idle(&session));
    peer.send
        .pending_datagrams
        .lock()
        .push_back(StagedDatagram {
            bytes: vec![0],
            oldest_generation: u64::MAX,
        });
    assert!(!handle.reliable_idle(&session));
    peer.send.pending_datagrams.lock().clear();
    let replacement = test_peer_state(peer.id);
    handle.peers.insert(peer.id, replacement.clone());
    assert!(handle.reliable_idle(&session));
    let replacement_session = handle.peer_session(peer.id).unwrap();
    enqueue_reliable_payload(&replacement, channel, delivery, &[8]);
    assert!(!handle.reliable_idle(&replacement_session));
    replacement.read_gate.close_admission();
    let _turn = try_peer_send_turn(&replacement).unwrap();
    assert!(handle.reliable_idle(&replacement_session));
}

#[tokio::test]
async fn reliable_fence_waits_for_prior_packets_but_ignores_later_traffic() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let peer = test_peer_state(3);
    handle.peers.insert(peer.id, peer.clone());
    let session = handle.peer_session(peer.id).unwrap();
    let channel = channels::CHAT;
    let delivery = DeliveryMethod::ReliableOrdered;
    assert!(handle.queue_reliable_ordered_session(&session, channel, b"before"));
    let fence = handle.reliable_fence(&session).unwrap();
    assert!(!handle.reliable_idle_through(&session, fence));

    // Continuous later traffic receives newer generations and cannot hold this fence open.
    assert!(handle.queue_reliable_ordered_session(&session, channel, b"after-1"));
    assert!(handle.queue_reliable_ordered_session(&session, channel, b"after-2"));
    let channel_id = DeliveryMethod::channel_id(channel, delivery);
    let old = peer
        .send
        .outgoing_reliable
        .lock()
        .get_mut(&channel_id)
        .unwrap()
        .pop_front()
        .unwrap();
    let built = build_queued_reliable_packet(&peer, channel_id, old);
    let sequence = built.sequence;
    let generation = built.completion_generation;
    assert!(record_pending_reliable_at_generation(
        &peer,
        channel_id,
        sequence,
        built.bytes,
        generation,
        None,
        |_| {},
    ));
    let mut builder = MergedDatagramBuilder::new();
    builder.reset(peer.connection_number, 32);
    builder.push_with_generation(&[0xaa; 24], generation);
    // The later datagram shares the dispatch turn but can remain blocked after the retry.
    builder.push_with_generation(&[0xbb; 24], fence + 1);
    assert!(!builder.flush_with(&peer, |_| false));
    assert!(!handle.reliable_idle_through(&session, fence));

    let mut bits = [0; ACK_BITMAP_SIZE];
    let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
    bits[bit / 8] |= 1 << (bit % 8);
    process_ack(
        &peer,
        &build_ack_packet(peer.connection_number, channel_id, 0, &bits),
        None,
    );
    assert!(
        !handle.reliable_idle_through(&session, fence),
        "a pre-fence retry staged in the socket backlog still holds the fence"
    );
    assert!(!peer_send_turn(&peer, |datagram| Ok(
        datagram.bytes[0] == 0xaa
    )));
    assert_eq!(peer.send.pending_datagrams.lock().len(), 1);
    assert!(
        handle.reliable_idle_through(&session, fence),
        "a later datagram from the same turn must not hold the older fence"
    );
    assert!(!handle.reliable_idle(&session));
}

#[test]
fn blocked_peer_retains_reliable_and_ack_datagrams_without_stalling_next_peer() {
    let blocked = test_peer_state(1);
    let later = test_peer_state(2);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let built = build_queued_reliable_packet(
        &blocked,
        channel_id,
        OutgoingReliable {
            completion_generation: 0,
            payload: vec![0x5a],
            fragment: None,
        },
    );
    record_pending_reliable(
        &blocked,
        channel_id,
        built.sequence,
        built.bytes.clone(),
        None,
    );

    // Match dispatch's ACK collection: once encoded, the ACK is no longer dirty. The
    // datagram itself must remain queued until the kernel accepts it.
    queue_ack(&blocked, channel_id, 7);
    let ack_packet = {
        let mut acks = blocked.receive.outgoing_acks.lock();
        let ack = acks.get_mut(&channel_id).unwrap();
        assert!(ack_bit(&ack.bits, 7));
        let packet = build_ack_packet(
            blocked.connection_number,
            channel_id,
            ack.window_start,
            &ack.bits,
        );
        ack.dirty = false;
        packet
    };

    let mut blocked_batch = MergedDatagramBuilder::new();
    blocked_batch.push(&built.bytes);
    blocked_batch.push(&ack_packet);
    let mut attempted = None;
    let _blocked_turn = try_peer_send_turn(&blocked).expect("first peer turn is free");
    assert!(!blocked_batch.flush_with(&blocked, |datagram| {
        attempted = Some(datagram.to_vec());
        false // deterministic kernel WouldBlock
    }));
    assert_eq!(blocked.send.pending_datagrams.lock().len(), 1);
    assert!(blocked.reliable_active.load(Ordering::Acquire));
    assert_eq!(
        blocked.send.pending_reliable.lock()[&channel_id][0].bytes,
        built.bytes
    );

    // The dispatcher can visit another peer immediately while the first peer remains
    // blocked. This is the head-of-line condition the old awaited flush could not pass.
    assert!(try_peer_send_turn(&blocked).is_none());
    let mut later_batch = MergedDatagramBuilder::new();
    later_batch.push(&[0x33]);
    let mut later_sent = false;
    let _later_turn = try_peer_send_turn(&later).expect("later peer has its own turn");
    assert!(later_batch.flush_with(&later, |_| {
        later_sent = true;
        true
    }));
    assert!(later_sent);

    // On the next fair turn, retry the exact retained datagram and then allow its reliable
    // packet to be retired by the matching ACK.
    drop(_blocked_turn);
    let _blocked_retry_turn = try_peer_send_turn(&blocked).expect("next peer turn is free");
    let mut retried = None;
    assert!(peer_send_turn(&blocked, |datagram| {
        retried = Some(datagram.bytes.clone());
        Ok(true)
    }));
    assert_eq!(retried, attempted);
    assert!(blocked.send.pending_datagrams.lock().is_empty());
    assert!(!blocked.receive.outgoing_acks.lock()[&channel_id].dirty);

    let mut ack = build_ack_packet(
        blocked.connection_number,
        channel_id,
        built.sequence,
        &[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2],
    );
    // Keep only the bit for the sent sequence set.
    ack[4..].fill(0);
    ack[4 + (built.sequence as usize / 8)] |= 1 << (built.sequence % 8);
    process_ack(&blocked, &ack, None);
    assert_eq!(blocked.total_pending(), 0);
}

#[tokio::test]
async fn reliable_retry_uses_the_socket_recovery_time_for_its_unsent_suffix() {
    let peer = test_peer_state(1);
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let addr = receiver.local_addr().unwrap();
    handle.wait_writable().await;
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let mut builder = MergedDatagramBuilder::new();
    builder.reset(0, 64);
    // Seq 0 represents an earlier packet still waiting for its ACK. The blocked suffix
    // contains two small reliable frames (in one datagram) and a bare reliable frame.
    for seq in 0..4u16 {
        let mut bytes = vec![PacketProperty::Channeled as u8, seq as u8, 0, channel_id];
        bytes.resize(if seq == 3 { 99 } else { 10 }, seq as u8);
        record_pending_reliable(&peer, channel_id, seq, bytes.clone(), None);
        if seq != 0 {
            builder.push_with_generation(&bytes, 1);
        }
    }
    handle.hooks.blocked_send_addrs.write().insert(addr);
    assert!(!builder.flush_for_peer(&peer, &handle, addr));
    assert_eq!(peer.send.pending_datagrams.lock().len(), 2);

    // Model a blocked socket for longer than the retry interval without a sleep.
    let expired = Instant::now() - 2 * RELIABLE_RETRANSMIT_AFTER;
    for item in peer
        .send
        .pending_reliable
        .lock()
        .get_mut(&channel_id)
        .unwrap()
    {
        item.last_sent = expired;
    }
    assert!(!retry_peer_datagrams(&peer, &handle, addr));
    handle.hooks.blocked_send_addrs.write().remove(&addr);
    let before_recovery = Instant::now();
    assert!(retry_peer_datagrams(&peer, &handle, addr));
    let mut wire = [0; 128];
    let received = receiver.recv(&mut wire).await.unwrap();
    assert_eq!(
        PacketProperty::from_byte(wire[0]),
        Some(PacketProperty::Merged)
    );
    assert_eq!(received, 25);
    let received = receiver.recv(&mut wire).await.unwrap();
    assert_eq!(received, 99);
    assert_eq!(wire[1], 3);

    let pending = peer.send.pending_reliable.lock();
    assert_eq!(pending[&channel_id][0].last_sent, expired);
    for item in pending[&channel_id].iter().skip(1) {
        assert!(
            item.last_sent >= before_recovery,
            "sequence {} was already overdue on its first successful socket send",
            item.sequence
        );
    }
}

#[tokio::test]
async fn blocked_udp_send_preserves_dispatch_fairness_and_ack_delivery() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let client_a = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_b = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let addr_a = client_a.local_addr().unwrap();
    let addr_b = client_b.local_addr().unwrap();
    let peer_a = handle
        .accept(&ConnectionRequest {
            remote_addr: addr_a,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer_b = handle
        .accept(&ConnectionRequest {
            remote_addr: addr_b,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 2,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let state_a = handle.peers.get(&peer_a).unwrap().clone();
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    // Clear the two ConnectAccept packets before the actual dispatcher starts.
    let mut buf = vec![0; 65_535];
    for client in [&client_a, &client_b] {
        tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
            .await
            .expect("ConnectAccept timed out")
            .unwrap();
    }

    // This test-only fault injection makes try_send_to report WouldBlock for exactly one
    // peer while the real reliable dispatcher, maintenance loop, and UDP receive loops run.
    handle.hooks.blocked_send_addrs.write().insert(addr_a);
    handle
        .send(
            peer_a,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            &[0x5a],
        )
        .await
        .unwrap();
    handle
        .send(
            peer_b,
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            &[0x6b],
        )
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut b_received = false;
    while Instant::now() < deadline && !b_received {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(100), client_b.recv_from(&mut buf)).await
        {
            let mut seen = HashSet::new();
            let mut arrived = Vec::new();
            collect_reliable_sequences(&buf[..len], &mut seen, &mut arrived);
            b_received = !arrived.is_empty();
        }
    }
    assert!(
        b_received,
        "the later peer must receive despite peer A's WouldBlock"
    );
    assert_eq!(state_a.send.pending_datagrams.lock().len(), 1);
    assert_eq!(state_a.total_queued(), 0);

    // While A is blocked, its incoming reliable packet queues a server ACK. The dispatcher
    // must leave that ACK dirty and avoid growing A's retained batch on subsequent turns.
    let inbound = vec![PacketProperty::Channeled as u8, 0, 0, channel_id, 0x31];
    client_a
        .send_to(&inbound, handle.local_addr().unwrap())
        .await
        .unwrap();
    let ack_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < ack_deadline
        && !state_a
            .receive
            .outgoing_acks
            .lock()
            .get(&channel_id)
            .is_some_and(|ack| ack.dirty)
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(state_a.receive.outgoing_acks.lock()[&channel_id].dirty);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(state_a.send.pending_datagrams.lock().len(), 1);

    // Acknowledge B's first send, then allow A's send queue to recover.
    let mut ack_b = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack_b.extend_from_slice(&[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
    client_b
        .send_to(&ack_b, handle.local_addr().unwrap())
        .await
        .unwrap();
    handle.hooks.blocked_send_addrs.write().remove(&addr_a);

    let mut a_received_reliable = false;
    let mut a_received_ack = false;
    let retry_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < retry_deadline && !(a_received_reliable && a_received_ack) {
        if let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(100), client_a.recv_from(&mut buf)).await
        {
            let packet = &buf[..len];
            let mut seen = HashSet::new();
            let mut arrived = Vec::new();
            collect_reliable_sequences(packet, &mut seen, &mut arrived);
            a_received_reliable |= !arrived.is_empty();
            a_received_ack |= packet_has_ack(packet, channel_id, 0);
        }
    }
    assert!(
        a_received_reliable,
        "peer A's reliable datagram must be retried"
    );
    assert!(
        a_received_ack,
        "peer A's pending ACK must be delivered after recovery"
    );

    let mut ack_a = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
    ack_a.extend_from_slice(&[1; (DEFAULT_WINDOW_SIZE - 1) / 8 + 2]);
    client_a
        .send_to(&ack_a, handle.local_addr().unwrap())
        .await
        .unwrap();
    let clear_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < clear_deadline && handle.pending_reliable_count() != 0 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(handle.pending_reliable_count(), 0);
    assert!(state_a.send.pending_datagrams.lock().is_empty());
    handle.shutdown();
}

#[test]
fn reliable_queue_and_pending_datagrams_obey_byte_budgets() {
    let peer = test_peer_state(27);
    let payload = vec![0x5a; LITENETLIB_INITIAL_MTU];
    for _ in 0..(MAX_QUEUED_RELIABLE_BYTES_PER_PEER / payload.len()) {
        assert!(enqueue_reliable_payload(
            &peer,
            channels::CHAT,
            DeliveryMethod::ReliableSequenced,
            &payload,
        ));
    }
    assert_eq!(
        peer.send.queued_reliable_bytes.load(Ordering::Relaxed),
        MAX_QUEUED_RELIABLE_BYTES_PER_PEER
    );
    assert!(!enqueue_reliable_payload(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableSequenced,
        &[1],
    ));

    let staged = |bytes| StagedDatagram {
        bytes,
        oldest_generation: u64::MAX,
    };
    append_pending_datagrams(
        &peer,
        [
            staged(vec![0; MAX_PENDING_DATAGRAM_BYTES_PER_PEER]),
            staged(vec![1]),
        ],
    );
    assert_eq!(
        peer.send.pending_datagram_bytes.load(Ordering::Relaxed),
        MAX_PENDING_DATAGRAM_BYTES_PER_PEER
    );
    assert_eq!(
        peer.send
            .pending_datagrams
            .lock()
            .iter()
            .map(|d| d.bytes.len())
            .sum::<usize>(),
        MAX_PENDING_DATAGRAM_BYTES_PER_PEER
    );

    let count_limited = test_peer_state(28);
    append_pending_datagrams(
        &count_limited,
        (0..MAX_PENDING_DATAGRAMS_PER_PEER).map(|_| staged(vec![0])),
    );
    append_pending_datagrams(&count_limited, [staged(vec![1])]);
    assert_eq!(
        count_limited.send.pending_datagrams.lock().len(),
        MAX_PENDING_DATAGRAMS_PER_PEER
    );
}

#[tokio::test]
async fn reliable_batch_admission_is_atomic_for_send_many() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: UdpSocket::bind(loopback_addr(0))
                .await
                .unwrap()
                .local_addr()
                .unwrap(),
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let initial_packets = MAX_QUEUED_RELIABLE_PACKETS_PER_PEER - 128;
    {
        let mut outgoing = peer.send.outgoing_reliable.lock();
        let queue = outgoing.entry(channel_id).or_default();
        queue.extend((0..initial_packets).map(|_| OutgoingReliable {
            completion_generation: 0,
            payload: vec![0],
            fragment: None,
        }));
    }
    peer.send
        .queued_reliable_bytes
        .store(initial_packets, Ordering::Relaxed);
    peer.send
        .queued_reliable_packets
        .store(initial_packets, Ordering::Relaxed);
    handle.set_extended_statistics_enabled(true);

    let fragmented = vec![7; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES];
    let batch = [
        (
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"first".to_vec(),
        ),
        (channels::CHAT, DeliveryMethod::ReliableOrdered, fragmented),
    ];
    assert!(matches!(
        handle.send_many(peer_id, &batch).await,
        Err(TransportError::ReliableQueueFull)
    ));
    assert_eq!(
        peer.send.queued_reliable_packets.load(Ordering::Relaxed),
        initial_packets
    );
    assert_eq!(
        peer.send.queued_reliable_bytes.load(Ordering::Relaxed),
        initial_packets
    );
    assert_eq!(
        peer.send.outgoing_reliable.lock()[&channel_id].len(),
        initial_packets
    );
    assert_eq!(peer.send.next_fragment_id.load(Ordering::Relaxed), 0);
    assert!(peer.send.next_reliable_sequence.lock().is_empty());
    assert_eq!(handle.stats_snapshot().reliable_window_fills, 0);

    let success_id = handle
        .accept(&ConnectionRequest {
            remote_addr: UdpSocket::bind(loopback_addr(0))
                .await
                .unwrap()
                .local_addr()
                .unwrap(),
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 2,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let small_fragment = vec![3; RELIABLE_FRAGMENT_PAYLOAD_SIZE + 7];
    let success_batch = [
        (
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            b"ok".to_vec(),
        ),
        (
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            small_fragment,
        ),
    ];
    handle.send_many(success_id, &success_batch).await.unwrap();
    handle
        .send_many(
            success_id,
            &[(
                channels::CHAT,
                DeliveryMethod::ReliableOrdered,
                b"next".to_vec(),
            )],
        )
        .await
        .unwrap();
    let success_peer = handle.peers.get(&success_id).unwrap().clone();
    assert_eq!(
        success_peer.total_queued() + success_peer.total_pending(),
        4
    );
    assert_eq!(
        success_peer.send.next_fragment_id.load(Ordering::Relaxed),
        1
    );
    handle.shutdown();
}

#[test]
fn concurrent_reliable_batch_admission_never_exceeds_packet_budget() {
    let peer = test_peer_state(29);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let initial_packets = MAX_QUEUED_RELIABLE_PACKETS_PER_PEER - 4;
    {
        let mut outgoing = peer.send.outgoing_reliable.lock();
        let queue = outgoing.entry(channel_id).or_default();
        queue.extend((0..initial_packets).map(|_| OutgoingReliable {
            completion_generation: 0,
            payload: vec![0],
            fragment: None,
        }));
    }
    peer.send
        .queued_reliable_bytes
        .store(initial_packets, Ordering::Relaxed);
    peer.send
        .queued_reliable_packets
        .store(initial_packets, Ordering::Relaxed);

    let successful = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..32 {
            let peer = peer.clone();
            let successful = &successful;
            scope.spawn(move || {
                if enqueue_reliable_batch(
                    &peer,
                    &[(channels::CHAT, DeliveryMethod::ReliableOrdered, &[1])],
                ) {
                    successful.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(successful.load(Ordering::Relaxed), 4);
    assert_eq!(
        peer.send.queued_reliable_packets.load(Ordering::Relaxed),
        MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
    );
    assert_eq!(
        peer.send.outgoing_reliable.lock()[&channel_id].len(),
        MAX_QUEUED_RELIABLE_PACKETS_PER_PEER
    );
}

#[tokio::test]
async fn idle_peer_reliable_receive_flushes_ack_without_server_reliable_send() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let server_addr = handle.local_addr().unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();

    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 0x1234_5678,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();

    let mut buf = vec![0u8; 65_535];
    let _ = tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await;
    assert!(
        !peer.reliable_active.load(Ordering::Acquire),
        "accepting an otherwise-idle peer must not require server reliable traffic"
    );

    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let packet = [PacketProperty::Channeled as u8, 0, 0, channel_id, 0x5a];
    client.send_to(&packet, server_addr).await.unwrap();

    let (len, _) = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let received = client.recv_from(&mut buf).await.unwrap();
            if buf[0] & 0x1f == PacketProperty::Ack as u8 {
                break received;
            }
        }
    })
    .await
    .expect("idle peer ACK timed out");
    assert_eq!(buf[0] & 0x1f, PacketProperty::Ack as u8);
    assert_eq!(
        len,
        LITENETLIB_CHANNELED_HEADER_SIZE + (DEFAULT_WINDOW_SIZE - 1) / 8 + 2
    );
    assert_eq!(u16::from_le_bytes([buf[1], buf[2]]), 0);
    assert_eq!(buf[3], channel_id);
    assert_ne!(buf[4] & 1, 0, "sequence 0 must be acknowledged");

    handle.shutdown();
}

#[tokio::test]
/// End-to-end proof that a large reliable burst actually drains.
///
/// This is the failure the 15 ms single-loop design produced: a burst far larger than the
/// 128-deep window never emptied because the window could only be refilled once per pass.
/// A real UDP socket stands in for the client, acknowledges every reliable packet it
/// receives, and the test asserts the server-side queue reaches zero.
async fn large_reliable_burst_drains_through_the_window() {
    const MESSAGES: usize = 5_000;
    const PAYLOAD: usize = 64;
    const CHANNEL: u8 = channels::CHAT;

    // NOTE: bind to loopback, not a wildcard address. `bind_udp_socket` enables dual stack, and
    // on Windows binding the wildcard address with an ephemeral port fails with
    // AddrNotAvailable (10049).
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let server_addr = handle.local_addr().unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();

    // Register the peer directly instead of hand-rolling a ConnectRequest. The reliable
    // window is driven entirely by the peer tables plus the ACKs that arrive on the read
    // path, so the handshake is not what this test is exercising.
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 0x1234_5678_9abc_def0i64,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();

    let mut buf = vec![0u8; 65_535];
    // Drain the ConnectAccept the server just sent so it cannot be mistaken for payload.
    let _ = tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await;

    // Queue the burst, then let the client acknowledge everything it receives.
    for index in 0..MESSAGES {
        handle
            .send(
                peer.id,
                CHANNEL,
                DeliveryMethod::ReliableOrdered,
                &[(index % 251) as u8; PAYLOAD],
            )
            .await
            .unwrap();
    }
    assert_eq!(handle.queued_reliable_count(), MESSAGES);

    let mut received = 0usize;
    let mut seen: HashSet<u16> = HashSet::new();
    let mut arrived: Vec<u16> = Vec::new();
    let mut reference = CsReliableChannel::default();
    let channel_id = DeliveryMethod::channel_id(CHANNEL, DeliveryMethod::ReliableOrdered);
    let mut sent_acks = 0usize;
    let mut dropped_acks = 0usize;
    let drain_deadline = Instant::now() + Duration::from_secs(60);
    // Keep reading until the burst is fully delivered AND the window has closed. The loop
    // must not stop at "received everything": packets whose ACK was dropped are still
    // in flight server-side and only clear once the retransmit is received and ACKed.
    while Instant::now() < drain_deadline {
        if received >= MESSAGES && handle.pending_reliable_count() == 0 {
            break;
        }
        let Ok(Ok((len, _))) =
            tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut buf)).await
        else {
            continue;
        };
        arrived.clear();
        received += collect_reliable_sequences(&buf[..len], &mut seen, &mut arrived);
        for sequence in arrived.iter() {
            reference.process(*sequence);
        }
        // Acknowledge with the C# channel itself, so what the server has to understand here
        // is the real client's encoding and not a convenient approximation of it. Every
        // 17th ACK is deliberately dropped, because surviving that is the whole point --
        // ACKs are individual UDP datagrams and real ones get lost.
        if let Some((window_start, bits)) = reference.encode_ack() {
            sent_acks += 1;
            if !sent_acks.is_multiple_of(17) {
                let mut ack = vec![PacketProperty::Ack as u8, 0, 0, channel_id];
                ack.extend_from_slice(&bits);
                ack[1..3].copy_from_slice(&window_start.to_le_bytes());
                client.send_to(&ack, server_addr).await.unwrap();
            } else {
                dropped_acks += 1;
            }
        }
    }
    assert!(
        dropped_acks > 0,
        "the test must actually drop ACKs to be meaningful"
    );
    assert_eq!(
        received, MESSAGES,
        "client never received the whole reliable burst"
    );

    // Give the final ACKs time to land, then require both the outgoing queue and the
    // in-flight window to be empty.
    let empty_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < empty_deadline
        && (handle.queued_reliable_count() > 0 || handle.pending_reliable_count() > 0)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let queued = handle.queued_reliable_count();
    let in_flight = handle.pending_reliable_count();
    let stats = handle.stats_snapshot();
    handle.shutdown();
    assert_eq!(
            (queued, in_flight),
            (0, 0),
            "reliable state failed to drain: {queued} queued, {in_flight} in flight after receiving all {MESSAGES}"
        );
    assert!(
        stats.reliable_window_fills >= MESSAGES as u64,
        "expected at least {MESSAGES} window fills, saw {}",
        stats.reliable_window_fills
    );
}

#[test]
fn reliable_dispatch_snapshot_reuses_storage_and_skips_idle_peers() {
    let peers = DashMap::new();
    for id in 0..100 {
        peers.insert(id, test_peer_state(id));
    }
    let reliable = test_peer_state(100);
    reliable.reliable_active.store(true, Ordering::Release);
    let ordered = test_peer_state(101);
    ordered
        .receive
        .ordered_reorder_active
        .store(true, Ordering::Release);
    peers.insert(100, reliable);
    peers.insert(101, ordered);

    let mut snapshot = Vec::with_capacity(4);
    let capacity = snapshot.capacity();
    snapshot_active_peers(&peers, &mut snapshot);
    assert_eq!(snapshot.len(), 2);
    assert!(snapshot.iter().any(|(id, _)| *id == 100));
    assert!(snapshot.iter().any(|(id, _)| *id == 101));
    assert_eq!(snapshot.capacity(), capacity);

    // A second pass with no active peers reuses the same allocation and retains no refs.
    peers
        .get(&100)
        .unwrap()
        .reliable_active
        .store(false, Ordering::Release);
    peers
        .get(&101)
        .unwrap()
        .receive
        .ordered_reorder_active
        .store(false, Ordering::Release);
    snapshot_active_peers(&peers, &mut snapshot);
    assert!(snapshot.is_empty());
    assert_eq!(snapshot.capacity(), capacity);
}

#[tokio::test]
async fn synchronous_reliable_queue_is_bound_to_the_captured_session() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let old = test_peer_state(0);
    handle.peers.insert(old.id, old.clone());
    let session = handle.peer_session(0).unwrap();
    assert!(handle.queue_reliable_ordered_session(&session, channels::SCENE, b"current"));
    assert_eq!(old.total_queued(), 1);

    let replacement = test_peer_state(0);
    handle.peers.insert(0, replacement.clone());
    assert!(!handle.queue_reliable_ordered_session(&session, channels::SCENE, b"stale"));
    assert_eq!(replacement.total_queued(), 0);
    assert_eq!(old.total_queued(), 1);
    let replacement_session = handle.peer_session(0).unwrap();
    assert!(handle.close_session_admission(&replacement_session));
    assert!(!handle.queue_reliable_ordered_session(
        &replacement_session,
        channels::SCENE,
        b"closed"
    ));
    assert_eq!(replacement.total_queued(), 0);
}

#[tokio::test]
async fn synchronous_keepalive_ping_does_not_leave_peer_reliable_active() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let receiver = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let mut peer = test_peer_state(0);
    Arc::get_mut(&mut peer).unwrap().addr = receiver.local_addr().unwrap();
    Arc::get_mut(&mut peer).unwrap().dispatch_wake = Arc::clone(&handle.reliable_dispatch_wake);
    handle.peers.insert(0, Arc::clone(&peer));
    handle.wait_writable().await;

    let mut builder = MergedDatagramBuilder::new();
    send_keepalive_pings(&handle, &mut builder);
    assert!(
        !peer.reliable_active.load(Ordering::Acquire),
        "synchronously sent keepalive ping should not wake reliable dispatch"
    );
    let mut buf = [0u8; 64];
    let n = time::timeout(Duration::from_secs(1), receiver.recv(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        PacketProperty::from_byte(buf[0]),
        Some(PacketProperty::Ping)
    );
    assert!(n >= 3);
    handle.shutdown();
}
