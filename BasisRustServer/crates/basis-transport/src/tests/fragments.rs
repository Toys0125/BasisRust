use super::{admission_packet, loopback_addr, test_peer_state};
use crate::fragment::{
    FragmentInsertError, IncomingFragment, IncomingFragmentState, MAX_INCOMING_FRAGMENT_ASSEMBLIES,
    MAX_INCOMING_FRAGMENT_BYTES_PER_PEER, MAX_INCOMING_FRAGMENT_PARTS,
    MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES,
};
use crate::peer::PeerState;
use crate::receive::{parse_message_packet, process_packet};
use crate::reliable::ordered::{
    drain_ordered_peer, OrderedChannel, OrderedReceiveState, RetainedOrderedMessage,
};
use crate::reliable::send::{build_queued_reliable_packet, enqueue_reliable_payload};
use crate::reliable::ReliableDispatchWake;
use crate::reorder_budget::{
    PeerReorderUsage, ReorderBudget, ReorderBudgetLimits, MAX_ORDERED_REORDER_BYTES_GLOBAL,
    ORDERED_REORDER_ENTRY_OVERHEAD,
};
use crate::wire::{
    ack_bit, reliable_window_capacity, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_INITIAL_MTU, LITENETLIB_MTU_STEPS,
    RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use crate::{
    sealed_inbound, ConnectionRequest, DisconnectReason, ServerEvent, TransportError,
    TransportHandle,
};
use basis_protocol::channels;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time;

#[tokio::test]
async fn invalid_fragment_retires_session_and_publishes_cleanup_event() {
    let (handle, tx, _) = TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
        .await
        .unwrap();
    let mut lifecycle = handle.enable_lifecycle_event_queues(4, 1).unwrap();
    let request_addr = loopback_addr(5001);
    process_packet(&handle, &tx, request_addr, &admission_packet(91))
        .await
        .unwrap();
    let request = match lifecycle.connections.recv().await.unwrap() {
        ServerEvent::ConnectionRequest(request) => request,
        _ => panic!("expected connection request"),
    };
    let session = handle.accept_session(&request).await.unwrap();
    let peer = session.state.clone();
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);

    // Retain unrelated reorder data so retirement also proves its budget is released.
    peer.receive.remote_ordered_sequence.lock().insert(
        channel_id,
        OrderedReceiveState {
            future: HashMap::from([(
                7,
                RetainedOrderedMessage {
                    payload: Bytes::from_static(b"retained"),
                    fragment: None,
                    budgets: vec![handle
                        .reorder_budget
                        .try_reserve(&peer.receive.reorder_usage, 8)
                        .unwrap()],
                },
            )]),
            ..OrderedReceiveState::default()
        },
    );
    peer.receive
        .ordered_reorder_active
        .store(true, Ordering::Release);
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

    let fragment_packet = |sequence: u16, total: u16| {
        let mut packet = vec![PacketProperty::Channeled as u8 | 0x80, 0, 0, channel_id];
        packet[1..3].copy_from_slice(&sequence.to_le_bytes());
        packet.extend_from_slice(&5u16.to_le_bytes());
        packet.extend_from_slice(&0u16.to_le_bytes());
        packet.extend_from_slice(&total.to_le_bytes());
        packet.push(b'x');
        packet
    };
    process_packet(&handle, &tx, request_addr, &fragment_packet(0, 2))
        .await
        .unwrap();
    // A full lifecycle queue must delay retirement, not lose its notification.
    handle
        .lifecycle_senders()
        .unwrap()
        .disconnects
        .try_send(ServerEvent::NetworkError("hold lifecycle".into()))
        .unwrap();
    let malformed = fragment_packet(1, 3);
    tokio::time::timeout(
        Duration::from_secs(1),
        process_packet(&handle, &tx, request_addr, &malformed),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(handle.is_current_session(&session));
    assert!(matches!(
        lifecycle.disconnects.recv().await,
        Some(ServerEvent::NetworkError(_))
    ));
    // Uncommitted malformed input retries rejection after capacity becomes free.
    process_packet(&handle, &tx, request_addr, &malformed)
        .await
        .unwrap();

    let (event_peer, captured, reason) = match lifecycle.disconnects.recv().await.unwrap() {
        ServerEvent::PeerDisconnected {
            peer,
            session,
            reason,
        } => (peer, session, reason),
        _ => panic!("expected fragment rejection lifecycle event"),
    };
    assert_eq!(event_peer, session.peer_id());
    assert!(captured.same_connection(&session));
    assert!(matches!(reason, DisconnectReason::Rejected(_)));
    assert!(
        lifecycle.disconnects.try_recv().is_err(),
        "event must be emitted once"
    );
    assert!(handle.peer_session(event_peer).is_none());
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);

    assert!(handle.close_session_admission(&captured));
    captured.wait_for_read_leases().await;
    handle.recycle_peer_id(event_peer);
    let replacement_addr = loopback_addr(5002);
    process_packet(&handle, &tx, replacement_addr, &admission_packet(92))
        .await
        .unwrap();
    let replacement_request = match lifecycle.connections.recv().await.unwrap() {
        ServerEvent::ConnectionRequest(request) => request,
        _ => panic!("expected replacement connection request"),
    };
    let replacement = handle.accept_session(&replacement_request).await.unwrap();
    assert_eq!(replacement.peer_id(), event_peer);
    assert!(!handle
        .reject_fragment_session(&tx, &captured)
        .await
        .unwrap());
    assert!(handle.is_current_session(&replacement));
    assert!(lifecycle.disconnects.try_recv().is_err());
    handle.shutdown();
}

#[tokio::test]
async fn invalid_fragment_headers_publish_rejection_instead_of_stalling() {
    let max_payload =
        LITENETLIB_MTU_STEPS[LITENETLIB_MTU_STEPS.len() - 1] - LITENETLIB_FRAGMENTED_HEADER_SIZE;
    for (case, (total, part, size, delivery)) in [
        (129u16, 0u16, 1, DeliveryMethod::ReliableOrdered),
        (1, 0, 1, DeliveryMethod::ReliableOrdered),
        (2, 2, 1, DeliveryMethod::ReliableUnordered),
        (2, 0, 0, DeliveryMethod::ReliableOrdered),
        (2, 0, max_payload + 1, DeliveryMethod::ReliableOrdered),
        (2, 0, 1, DeliveryMethod::ReliableSequenced),
    ]
    .into_iter()
    .enumerate()
    {
        let (handle, tx, _) =
            TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
                .await
                .unwrap();
        let mut lifecycle = handle.enable_lifecycle_event_queues(4, 1).unwrap();
        let addr = loopback_addr(5100 + case as u16);
        process_packet(&handle, &tx, addr, &admission_packet(100 + case as i64))
            .await
            .unwrap();
        let Some(ServerEvent::ConnectionRequest(request)) = lifecycle.connections.recv().await
        else {
            panic!("expected connection request")
        };
        let session = handle.accept_session(&request).await.unwrap();
        let mut packet = vec![
            PacketProperty::Channeled as u8 | 0x80,
            0,
            0,
            DeliveryMethod::channel_id(channels::CHAT, delivery),
        ];
        packet.extend_from_slice(&5u16.to_le_bytes());
        packet.extend_from_slice(&part.to_le_bytes());
        packet.extend_from_slice(&total.to_le_bytes());
        packet.resize(LITENETLIB_FRAGMENTED_HEADER_SIZE + size, b'x');
        process_packet(&handle, &tx, addr, &packet).await.unwrap();
        let Some(ServerEvent::PeerDisconnected {
            session: retired,
            reason,
            ..
        }) = tokio::time::timeout(Duration::from_secs(1), lifecycle.disconnects.recv())
            .await
            .unwrap()
        else {
            panic!("expected invalid-header rejection")
        };
        assert!(retired.same_connection(&session));
        assert!(matches!(reason, DisconnectReason::Rejected(_)));
        assert!(handle.peer_session(session.peer_id()).is_none());
        assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
        assert!(handle.close_session_admission(&retired));
        retired.wait_for_read_leases().await;
        handle.recycle_peer_id(retired.peer_id());
        handle.shutdown();
    }
}

#[tokio::test]
async fn reliable_ordered_fragments_reassemble_after_udp_reordering_and_retry_full_queue() {
    let (handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 1, 1)
            .await
            .unwrap();
    let server_addr = handle.local_addr().unwrap();
    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let client_addr = client.local_addr().unwrap();
    let peer_id = handle
        .accept(&ConnectionRequest {
            remote_addr: client_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 0x1020_3040,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let peer = handle.peers.get(&peer_id).unwrap().clone();
    let mut datagram = vec![0; 65_535];
    let _ = tokio::time::timeout(Duration::from_millis(200), client.recv_from(&mut datagram)).await;

    // Occupy the sole application slot. The completed reassembly must stay budgeted and
    // drain after this slot becomes available.
    tx.try_send(ServerEvent::NetworkError("hold ingress".into()))
        .unwrap();
    let payload = (0..16 * 1024).map(|n| (n % 251) as u8).collect::<Vec<_>>();
    let chunks = payload
        .chunks(RELIABLE_FRAGMENT_PAYLOAD_SIZE)
        .collect::<Vec<_>>();
    let total = chunks.len() as u16;
    let channel_id = DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    let send_part = |part: usize| {
        let mut packet = Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + chunks[part].len());
        packet.push(PacketProperty::Channeled as u8 | 0x80);
        packet.extend_from_slice(&(part as u16).to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(&0x5151u16.to_le_bytes());
        packet.extend_from_slice(&(part as u16).to_le_bytes());
        packet.extend_from_slice(&total.to_le_bytes());
        packet.extend_from_slice(chunks[part]);
        packet
    };

    // Lose part 2 initially, send the later ordered parts ahead of it, and duplicate part 1.
    client.send_to(&send_part(0), server_addr).await.unwrap();
    client.send_to(&send_part(1), server_addr).await.unwrap();
    for part in 3..chunks.len() {
        client.send_to(&send_part(part), server_addr).await.unwrap();
    }
    client.send_to(&send_part(1), server_addr).await.unwrap();
    client.send_to(&send_part(2), server_addr).await.unwrap();

    let final_sequence = total - 1;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let retained_complete = {
                let receive = peer.receive.remote_ordered_sequence.lock();
                receive.get(&channel_id).is_some_and(|state| {
                    state.expected == final_sequence
                        && state
                            .future
                            .get(&final_sequence)
                            .is_some_and(|m| m.payload.as_ref() == payload)
                })
            };
            if retained_complete {
                break;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("full queue should retain completed message at expected sequence");
    assert!(ack_bit(
        &peer.receive.outgoing_acks.lock()[&channel_id].bits,
        final_sequence as usize % DEFAULT_WINDOW_SIZE
    ));

    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::NetworkError(_))
    ));
    let event = tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .expect("retained completed image should retry after queue frees")
        .unwrap();
    assert!(
        matches!(event, ServerEvent::Message { payload: received, delivery: DeliveryMethod::ReliableOrdered, .. } if received.as_ref() == payload)
    );
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    assert!(peer.receive.incoming_fragments.lock().assemblies.is_empty());
    handle.shutdown();
}

#[tokio::test]
async fn completed_ordered_fragment_survives_backpressure_at_either_receive_edge() {
    for final_part_buffered in [false, true] {
        for closed in [false, true] {
            let (handle, _) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
            handle.shutdown();
            let peer = test_peer_state(0);
            handle.peers.insert(peer.id, peer.clone());
            let channel_id =
                DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
            let (tx, mut rx) = mpsc::channel(1);
            if closed {
                rx.close();
            } else {
                tx.try_send(ServerEvent::PeerConnected(peer.id)).unwrap();
            }
            let channel = OrderedChannel {
                handle: &handle,
                tx: &tx,
                peer: &peer,
                channel_id,
            };
            let part = |index| {
                Some(IncomingFragment {
                    id: 8,
                    part: index,
                    total: 2,
                })
            };
            if final_part_buffered {
                channel.admit(1, b"Y", part(1)).unwrap();
                let result = channel.admit(0, b"XX", part(0));
                if closed {
                    assert!(matches!(result, Err(TransportError::EventChannelClosed)));
                } else {
                    result.unwrap();
                }
            } else {
                channel.admit(0, b"XX", part(0)).unwrap();
                channel.admit(1, b"Y", part(1)).unwrap();
            }
            // An ACKed assembly must survive duplicate datagrams without allocating
            // a second reservation or moving the cursor past its undelivered message.
            channel.admit(1, b"Y", part(1)).unwrap();
            assert_eq!(handle.reorder_budget_snapshot().retained_packets, 2);
            assert!(peer.receive.ordered_reorder_active.load(Ordering::Acquire));
            assert!(peer.receive.incoming_fragments.lock().assemblies.is_empty());
            {
                let receive = peer.receive.remote_ordered_sequence.lock();
                let state = &receive[&channel_id];
                assert_eq!(state.expected, 1);
                assert_eq!(state.future.len(), 1);
                assert_eq!(&state.future[&1].payload[..], b"XXY");
                assert!(state.future[&1].fragment.is_none());
            }
            assert!(ack_bit(
                &peer.receive.outgoing_acks.lock()[&channel_id].bits,
                1
            ));
            let (retry, mut events) = mpsc::channel(1);
            assert_eq!(drain_ordered_peer(&handle, &retry, &peer, 1).unwrap(), 1);
            assert!(
                matches!(events.try_recv(), Ok(ServerEvent::Message { payload, .. }) if &payload[..] == b"XXY")
            );
            assert_eq!(drain_ordered_peer(&handle, &retry, &peer, 1).unwrap(), 0);
            assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
            assert!(!peer.receive.ordered_reorder_active.load(Ordering::Acquire));
            assert_eq!(
                peer.receive.remote_ordered_sequence.lock()[&channel_id].expected,
                2
            );
            assert!(events.try_recv().is_err());
        }
    }
}

#[test]
fn fragment_headers_and_variable_mtu_sizes_are_bounded() {
    let channel_id = DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    let mut malformed = vec![PacketProperty::Channeled as u8 | 0x80, 0, 0, channel_id];
    malformed.extend_from_slice(&[1, 0, 0, 0, 1, 0]);
    malformed.extend_from_slice(b"x");
    // Complete malformed metadata reaches the session rejection path.
    assert!(parse_message_packet(PacketProperty::Channeled, &malformed).is_some());
    assert!(parse_message_packet(PacketProperty::Channeled, &malformed[..9]).is_none());

    let budget = Arc::new(ReorderBudget::default());
    let peer = Arc::new(PeerReorderUsage::default());
    let mut state = IncomingFragmentState::default();
    let fragment = IncomingFragment {
        id: 7,
        part: 1,
        total: 2,
    };
    state
        .insert(
            channel_id,
            fragment,
            Bytes::from(vec![1; 1200]),
            budget.try_reserve(&peer, 1200).unwrap(),
            &[],
        )
        .unwrap();
    let error = state.insert(
        channel_id,
        IncomingFragment {
            id: 7,
            part: 0,
            total: 2,
        },
        Bytes::from(vec![2; 1014]),
        budget.try_reserve(&peer, 1014).unwrap(),
        &[],
    );
    assert!(
        matches!(error, Err(FragmentInsertError::Invalid(_, _))),
        "final-first data larger than the later non-final MTU must reject"
    );
    assert_eq!(state.assemblies.len(), 1);
    assert!(state.bytes <= MAX_INCOMING_FRAGMENT_BYTES_PER_PEER);

    let mut bounded = IncomingFragmentState::default();
    for id in 0..MAX_INCOMING_FRAGMENT_ASSEMBLIES as u16 {
        bounded
            .insert(
                channel_id,
                IncomingFragment {
                    id,
                    part: 0,
                    total: 2,
                },
                Bytes::from_static(b"x"),
                budget.try_reserve(&peer, 1).unwrap(),
                &[],
            )
            .unwrap();
    }
    let fifth = bounded.insert(
        channel_id,
        IncomingFragment {
            id: 99,
            part: 0,
            total: 2,
        },
        Bytes::from_static(b"x"),
        budget.try_reserve(&peer, 1).unwrap(),
        &[],
    );
    assert!(matches!(fifth, Err(FragmentInsertError::Limit(_, _))));
    assert_eq!(bounded.assemblies.len(), MAX_INCOMING_FRAGMENT_ASSEMBLIES);
    assert!(budget.snapshot().retained_bytes < MAX_ORDERED_REORDER_BYTES_GLOBAL);
}

#[test]
fn reliable_fragment_sender_matches_receiver_message_bounds() {
    let peer = test_peer_state(0);
    enqueue_reliable_payload(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        &vec![1; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES],
    );
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let outgoing = peer.send.outgoing_reliable.lock();
    assert_eq!(outgoing[&channel_id].len(), MAX_INCOMING_FRAGMENT_PARTS);
    assert!(outgoing[&channel_id]
        .iter()
        .all(|packet| packet.fragment.is_some()));
    drop(outgoing);

    peer.send.outgoing_reliable.lock().clear();
    peer.send.queued_reliable_bytes.store(0, Ordering::Relaxed);
    peer.send
        .queued_reliable_packets
        .store(0, Ordering::Relaxed);
    assert!(!enqueue_reliable_payload(
        &peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        &vec![1; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES + 1],
    ));
    assert!(!peer.send.outgoing_reliable.lock().contains_key(&channel_id));
}

#[tokio::test]
async fn ordered_fragment_capacity_pressure_is_retryable() {
    let (handle, tx, _events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 4, 1)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let budget = &handle.reorder_budget;
    for id in 0..MAX_INCOMING_FRAGMENT_ASSEMBLIES as u16 {
        peer.receive
            .incoming_fragments
            .lock()
            .insert(
                channel_id,
                IncomingFragment {
                    id,
                    part: 0,
                    total: 2,
                },
                Bytes::from_static(b"x"),
                budget.try_reserve(&peer.receive.reorder_usage, 1).unwrap(),
                &[],
            )
            .unwrap();
    }
    let ordered = OrderedChannel {
        handle: &handle,
        tx: &tx,
        peer: &peer,
        channel_id,
    };
    let fragment = Some(IncomingFragment {
        id: 99,
        part: 0,
        total: 2,
    });
    ordered.admit(0, b"x", fragment).unwrap();
    assert_eq!(
        peer.receive.remote_ordered_sequence.lock()[&channel_id].expected,
        0
    );
    assert!(!peer.receive.outgoing_acks.lock().contains_key(&channel_id));

    peer.receive
        .incoming_fragments
        .lock()
        .insert(
            channel_id,
            IncomingFragment {
                id: 0,
                part: 1,
                total: 2,
            },
            Bytes::from_static(b"y"),
            budget.try_reserve(&peer.receive.reorder_usage, 1).unwrap(),
            &[],
        )
        .unwrap();
    ordered.admit(0, b"x", fragment).unwrap();
    assert_eq!(
        peer.receive.remote_ordered_sequence.lock()[&channel_id].expected,
        1
    );
    assert!(peer.receive.outgoing_acks.lock()[&channel_id].dirty);
}

#[tokio::test]
async fn ordered_fragment_reserves_completion_reorder_capacity_globally_and_per_peer() {
    for global in [false, true] {
        for constrain_bytes in [false, true] {
            let (mut handle, tx, mut events) =
                TransportHandle::bind_with_options(loopback_addr(0), true, true, 16, 1)
                    .await
                    .unwrap();
            handle.shutdown();
            let payload_bytes = 10;
            let retained_bytes = 3 * (payload_bytes + ORDERED_REORDER_ENTRY_OVERHEAD)
                + (std::mem::size_of::<Option<Bytes>>() * 3 + ORDERED_REORDER_ENTRY_OVERHEAD);
            handle.reorder_budget = ReorderBudget::with_limits(ReorderBudgetLimits {
                packets: if global && !constrain_bytes { 4 } else { 64 },
                bytes: if global && constrain_bytes {
                    retained_bytes
                } else {
                    1_000_000
                },
                peer_packets: if !global && !constrain_bytes { 4 } else { 64 },
                peer_bytes: if !global && constrain_bytes {
                    retained_bytes
                } else {
                    1_000_000
                },
            });
            let peer = test_peer_state(0);
            let other_addr = loopback_addr(4297);
            let mut other = test_peer_state(1);
            Arc::get_mut(&mut other).unwrap().addr = other_addr;
            handle.peers.insert(peer.id, peer.clone());
            handle.peers.insert(other.id, other.clone());
            handle.by_addr.insert(peer.addr, peer.id);
            handle.by_addr.insert(other_addr, other.id);

            let assembling_channel =
                DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
            let blocked_channel =
                DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
            let packet = |channel_id: u8,
                          sequence: u16,
                          id: u16,
                          part: Option<(u16, u16)>,
                          payload: &[u8]| {
                let mut bytes =
                    vec![PacketProperty::Channeled as u8 | if part.is_some() { 0x80 } else { 0 }];
                bytes.extend_from_slice(&sequence.to_le_bytes());
                bytes.push(channel_id);
                if let Some((part, total)) = part {
                    bytes.extend_from_slice(&id.to_le_bytes());
                    bytes.extend_from_slice(&part.to_le_bytes());
                    bytes.extend_from_slice(&total.to_le_bytes());
                }
                bytes.extend_from_slice(payload);
                bytes
            };
            for part in 0..3u16 {
                let bytes = packet(
                    assembling_channel,
                    part,
                    77,
                    Some((part, 3)),
                    &[part as u8; 10],
                );
                process_packet(&handle, &tx, peer.addr, &bytes)
                    .await
                    .unwrap();
                if part == 0 {
                    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 4);
                    assert_eq!(
                        handle.reorder_budget_snapshot().retained_bytes,
                        retained_bytes
                    );
                    let blocked_addr = if global { other_addr } else { peer.addr };
                    let blocked = packet(blocked_channel, 1, 0, None, b"blocked");
                    process_packet(&handle, &tx, blocked_addr, &blocked)
                        .await
                        .unwrap();
                    let blocked_peer = if global { &other } else { &peer };
                    assert!(!blocked_peer
                        .receive
                        .outgoing_acks
                        .lock()
                        .get(&blocked_channel)
                        .is_some_and(|ack| ack_bit(&ack.bits, 1)));
                }
            }
            assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
            assert!(matches!(
                events.recv().await,
                Some(ServerEvent::Message { .. })
            ));

            // The blocked channel resumes as soon as the completed message releases both
            // packet and byte reservations, including the shared global case.
            let blocked_addr = if global { other_addr } else { peer.addr };
            for sequence in 0..=1 {
                let bytes = packet(blocked_channel, sequence, 0, None, b"recovered");
                process_packet(&handle, &tx, blocked_addr, &bytes)
                    .await
                    .unwrap();
            }
            assert!(matches!(
                events.recv().await,
                Some(ServerEvent::Message { .. })
            ));
            handle.shutdown();
        }
    }
}

#[tokio::test]
async fn unordered_fragment_reordering_cannot_pin_sender_window_before_earlier_message() {
    let (handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.by_addr.insert(peer.addr, peer.id);
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
    // Sender emits 100 contiguous parts for A, then 100 for B. If B's sequence 100
    // arrives first and is ACKed, its reservation can reject A's sequence 0 while that
    // hole pins sequence 128 behind the sender's 128-packet window.
    let sender = test_peer_state(9);
    enqueue_reliable_payload(
        &sender,
        channels::CHAT,
        DeliveryMethod::ReliableUnordered,
        &vec![0x11; 100 * RELIABLE_FRAGMENT_PAYLOAD_SIZE],
    );
    enqueue_reliable_payload(
        &sender,
        channels::CHAT,
        DeliveryMethod::ReliableUnordered,
        &vec![0x22; 100 * RELIABLE_FRAGMENT_PAYLOAD_SIZE],
    );
    let queued = sender
        .send
        .outgoing_reliable
        .lock()
        .get_mut(&channel_id)
        .unwrap()
        .drain(..)
        .collect::<Vec<_>>();
    let packets = queued
        .into_iter()
        .map(|queued| build_queued_reliable_packet(&sender, channel_id, queued).bytes)
        .collect::<Vec<_>>();
    assert_eq!(packets.len(), 200);

    let b_first = &packets[100];
    process_packet(&handle, &tx, peer.addr, b_first)
        .await
        .unwrap();
    assert!(!peer
        .receive
        .outgoing_acks
        .lock()
        .get(&channel_id)
        .is_some_and(|ack| ack_bit(&ack.bits, 100)));
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    assert_eq!(reliable_window_capacity(128, Some(0)), 0);

    for packet in &packets[..100] {
        process_packet(&handle, &tx, peer.addr, packet)
            .await
            .unwrap();
    }
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { .. })
    ));
    for packet in &packets[100..] {
        process_packet(&handle, &tx, peer.addr, packet)
            .await
            .unwrap();
    }
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { .. })
    ));
    assert!(ack_bit(
        &peer.receive.outgoing_acks.lock()[&channel_id].bits,
        0
    ));
    assert!(ack_bit(
        &peer.receive.outgoing_acks.lock()[&channel_id].bits,
        199 % DEFAULT_WINDOW_SIZE
    ));
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    handle.shutdown();
}

#[tokio::test]
async fn fragment_reservations_prevent_channel_stalls_and_allow_128_parts() {
    let (handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 256, 1)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.by_addr.insert(peer.addr, peer.id);

    let scene_channel =
        DeliveryMethod::channel_id(channels::SCENE, DeliveryMethod::ReliableOrdered);
    let chat_channel = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let part_bytes = 1_014;
    let scene_payload = vec![0x31; 66 * part_bytes];
    let chat_payload = vec![0x72; 66 * part_bytes];

    let send_part = |channel_id: u8, fragment_id: u16, part: usize, total: usize, body: &[u8]| {
        let mut packet = Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + body.len());
        packet.push(PacketProperty::Channeled as u8 | 0x80);
        packet.extend_from_slice(&(part as u16).to_le_bytes());
        packet.push(channel_id);
        packet.extend_from_slice(&fragment_id.to_le_bytes());
        packet.extend_from_slice(&(part as u16).to_le_bytes());
        packet.extend_from_slice(&(total as u16).to_le_bytes());
        packet.extend_from_slice(body);
        packet
    };
    let receive_part = |channel_id: u8, fragment_id: u16, part: usize, body: &[u8]| {
        let packet = send_part(channel_id, fragment_id, part, 66, body);
        let handle = handle.clone();
        let tx = tx.clone();
        let remote_addr = peer.addr;
        async move { process_packet(&handle, &tx, remote_addr, &packet).await }
    };

    // Reproduce the reported occupancy: retain 65 full-sized parts from one channel,
    // then offer 64 from another. Its first part remains unACKed while the future parts
    // are retained in the ordered window.
    for part in 0..65 {
        receive_part(
            scene_channel,
            11,
            part,
            &scene_payload[part * part_bytes..(part + 1) * part_bytes],
        )
        .await
        .unwrap();
    }
    assert_eq!(
        peer.receive.incoming_fragments.lock().reserved_bytes,
        66 * part_bytes
    );
    for part in 0..64 {
        receive_part(
            chat_channel,
            22,
            part,
            &chat_payload[part * part_bytes..(part + 1) * part_bytes],
        )
        .await
        .unwrap();
    }
    assert_eq!(peer.receive.incoming_fragments.lock().assemblies.len(), 1);
    assert!(!ack_bit(
        &peer.receive.outgoing_acks.lock()[&chat_channel].bits,
        0
    ));
    assert!(ack_bit(
        &peer.receive.outgoing_acks.lock()[&chat_channel].bits,
        1
    ));

    // The admitted assembly has reserved enough capacity to finish. Once complete, its
    // reservation is released and retransmitting the missing part unlocks the second.
    receive_part(scene_channel, 11, 65, &scene_payload[65 * part_bytes..])
        .await
        .unwrap();
    assert_eq!(peer.receive.incoming_fragments.lock().reserved_bytes, 0);
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == scene_payload
    ));

    receive_part(chat_channel, 22, 0, &chat_payload[..part_bytes])
        .await
        .unwrap();
    for part in 64..66 {
        receive_part(
            chat_channel,
            22,
            part,
            &chat_payload[part * part_bytes..(part + 1) * part_bytes],
        )
        .await
        .unwrap();
    }
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == chat_payload
    ));
    assert_eq!(peer.receive.incoming_fragments.lock().reserved_bytes, 0);

    // Keep the normal sender/receiver maximum aligned: 128 initial-MTU fragments fit
    // within the byte budget and reassemble through the same receive path.
    let boundary_channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    let boundary_payload = vec![0xA5; MAX_RELIABLE_FRAGMENTED_MESSAGE_BYTES];
    for part in 0..MAX_INCOMING_FRAGMENT_PARTS {
        let start = part * RELIABLE_FRAGMENT_PAYLOAD_SIZE;
        let end = (start + RELIABLE_FRAGMENT_PAYLOAD_SIZE).min(boundary_payload.len());
        let packet = send_part(
            boundary_channel,
            33,
            part,
            MAX_INCOMING_FRAGMENT_PARTS,
            &boundary_payload[start..end],
        );
        // send_part encodes the same part sequence and metadata used by the wire.
        process_packet(&handle, &tx, peer.addr, &packet)
            .await
            .unwrap();
    }
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { payload, .. }) if payload.as_ref() == boundary_payload
    ));
    assert!(peer.receive.incoming_fragments.lock().assemblies.is_empty());
    assert_eq!(peer.receive.incoming_fragments.lock().reserved_bytes, 0);
}

#[test]
fn concurrent_fragment_starts_cannot_overbook_reservations_and_cleanup_releases_them() {
    const WORKERS: usize = 8;
    let peer = test_peer_state(0);
    let reorder_budget = Arc::new(ReorderBudget::default());
    let peer_usage = Arc::new(PeerReorderUsage::default());
    let barrier = Arc::new(std::sync::Barrier::new(WORKERS));
    let mut workers = Vec::new();
    for worker in 0..WORKERS {
        let peer = peer.clone();
        let reorder_budget = reorder_budget.clone();
        let peer_usage = peer_usage.clone();
        let barrier = barrier.clone();
        workers.push(std::thread::spawn(move || {
            let channel_id = (worker as u8) * 4;
            let payload = Bytes::from(vec![worker as u8; 1_014]);
            let budget = reorder_budget
                .try_reserve(&peer_usage, payload.len())
                .unwrap();
            barrier.wait();
            peer.receive.incoming_fragments.lock().insert(
                channel_id,
                IncomingFragment {
                    id: worker as u16,
                    part: 0,
                    total: 66,
                },
                payload,
                budget,
                &[],
            )
        }));
    }
    let results = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Ok(None)))
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(FragmentInsertError::Limit(_, _))))
            .count(),
        WORKERS - 1
    );
    assert_eq!(peer.receive.incoming_fragments.lock().assemblies.len(), 1);
    assert_eq!(
        peer.receive.incoming_fragments.lock().reserved_bytes,
        66 * 1_014
    );

    drop(results);
    peer.clear_ordered_reorder();
    assert!(peer.receive.incoming_fragments.lock().assemblies.is_empty());
    assert_eq!(peer.receive.incoming_fragments.lock().reserved_bytes, 0);
    assert_eq!(peer_usage.retained_bytes.load(Ordering::Relaxed), 0);
}

#[test]
fn oversized_reliable_payload_uses_litenetlib_fragments() {
    let state = PeerState::new(
        7,
        loopback_addr(4296),
        2,
        123,
        LITENETLIB_INITIAL_MTU,
        sealed_inbound::InboundSeal::Plain,
        Arc::new(ReliableDispatchWake::default()),
    );
    let payload = (0..RELIABLE_FRAGMENT_PAYLOAD_SIZE * 2 + 1)
        .map(|index| (index & 0xff) as u8)
        .collect::<Vec<_>>();

    enqueue_reliable_payload(
        &state,
        channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
        DeliveryMethod::ReliableOrdered,
        &payload,
    );

    let channel_id = DeliveryMethod::channel_id(
        channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER,
        DeliveryMethod::ReliableOrdered,
    );
    let queued = state
        .send
        .outgoing_reliable
        .lock()
        .get_mut(&channel_id)
        .unwrap()
        .drain(..)
        .collect::<Vec<_>>();
    assert_eq!(queued.len(), 3);

    let mut reassembled = Vec::new();
    for (part, outgoing) in queued.into_iter().enumerate() {
        let packet = build_queued_reliable_packet(&state, channel_id, outgoing);
        assert!(packet.bytes.len() <= LITENETLIB_INITIAL_MTU);
        assert_eq!(
            packet.bytes[0],
            PacketProperty::Channeled as u8 | (2 << 5) | 0x80
        );
        assert_eq!(
            u16::from_le_bytes([packet.bytes[1], packet.bytes[2]]),
            part as u16
        );
        assert_eq!(packet.bytes[3], channel_id);
        assert_eq!(u16::from_le_bytes([packet.bytes[4], packet.bytes[5]]), 1);
        assert_eq!(
            u16::from_le_bytes([packet.bytes[6], packet.bytes[7]]),
            part as u16
        );
        assert_eq!(u16::from_le_bytes([packet.bytes[8], packet.bytes[9]]), 3);
        reassembled.extend_from_slice(&packet.bytes[LITENETLIB_FRAGMENTED_HEADER_SIZE..]);
    }

    assert_eq!(reassembled, payload);
}

#[test]
fn partially_reserved_assembly_rolls_back_and_can_retry_with_the_same_payload() {
    let budget = ReorderBudget::with_limits(ReorderBudgetLimits {
        packets: 4,
        bytes: 4096,
        peer_packets: 4,
        peer_bytes: 4096,
    });
    let usage = Arc::new(PeerReorderUsage::default());
    let occupied = budget.try_reserve(&usage, 1).unwrap();
    let part = IncomingFragment {
        id: 8,
        part: 0,
        total: 3,
    };
    let mut incoming = IncomingFragmentState::default();
    let token = incoming.reserve_part(0, part, 1, &budget, &usage).unwrap();
    let initial = budget.snapshot();
    // Payload, metadata and the first missing part fit, but the last reservation fails.
    let result = incoming.insert(0, part, Bytes::from_static(b"x"), token, &[]);
    let Err(FragmentInsertError::Budget(bytes, token)) = result else {
        panic!("expected the final reservation to hit the packet limit");
    };
    let rolled_back = budget.snapshot();
    assert_eq!(rolled_back.high_water_packets, 4);
    assert_eq!(rolled_back.retained_packets, initial.retained_packets);
    assert_eq!(rolled_back.retained_bytes, initial.retained_bytes);
    assert_eq!(
        usage.retained_packets.load(Ordering::Relaxed),
        initial.retained_packets
    );
    assert_eq!(
        usage.retained_bytes.load(Ordering::Relaxed),
        initial.retained_bytes
    );
    assert!(incoming.assemblies.is_empty());
    assert_eq!(incoming.reserved_bytes, 0);

    drop(occupied);
    assert!(incoming
        .insert(0, part, bytes, token, &[])
        .unwrap()
        .is_none());
    assert_eq!(budget.snapshot().retained_packets, 4);
    drop(incoming);
    assert_eq!(budget.snapshot().retained_bytes, 0);
    assert_eq!(usage.retained_packets.load(Ordering::Relaxed), 0);
}
