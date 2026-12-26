use super::{loopback_addr, test_peer_state};
use crate::admission::OrderedAdmissionState;
use crate::peer::PeerState;
use crate::receive::process_packet;
use crate::reliable::ordered::{
    deliver_ordered_event, drain_ordered_peer, OrderedChannel, OrderedReceiveState,
    RetainedOrderedMessage,
};
use crate::reliable::send::build_outbound_packet;
use crate::reorder_budget::{ReorderBudget, ReorderBudgetLimits};
use crate::wire::{ack_bit, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE};
use crate::{OrderedAdmissionConfig, PeerSession, ServerEvent, TransportHandle};
use basis_protocol::channels;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

#[tokio::test]
async fn ordered_realtime_handler_can_close_its_session_reentrantly() {
    let (handle, tx, _events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 4, 1)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.by_addr.insert(peer.addr, peer.id);
    let callback_handle = handle.clone();
    handle.set_realtime_handler(Some(Arc::new(move |_, session| {
        assert!(session
            .state
            .receive
            .remote_ordered_sequence
            .try_lock()
            .is_some());
        assert!(callback_handle.close_session_admission(&session));
        true
    })));

    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    tokio::time::timeout(
        Duration::from_secs(1),
        tokio::task::spawn_blocking({
            let handle = handle.clone();
            let tx = tx.clone();
            let peer = peer.clone();
            move || {
                OrderedChannel {
                    handle: &handle,
                    tx: &tx,
                    peer: &peer,
                    channel_id,
                }
                .admit(0, b"reentrant-close", None)
            }
        }),
    )
    .await
    .expect("session cleanup from the ordered callback must not deadlock")
    .expect("ordered callback task must finish")
    .unwrap();
    assert!(peer.read_gate.is_closed());
}

#[tokio::test]
async fn reentrant_session_close_releases_buffered_ordered_budget_after_cursor_unlock() {
    let (mut handle, tx, _events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
            .await
            .unwrap();
    handle.shutdown();
    handle.reorder_budget = ReorderBudget::with_limits(ReorderBudgetLimits {
        packets: 1,
        bytes: 1_024,
        peer_packets: 1,
        peer_bytes: 1_024,
    });
    let old_peer = test_peer_state(0);
    handle.peers.insert(old_peer.id, old_peer.clone());
    handle.by_addr.insert(old_peer.addr, old_peer.id);

    let callback_handle = handle.clone();
    handle.set_realtime_handler(Some(Arc::new(move |_, session| {
        assert!(callback_handle.close_session_admission(&session));
        true
    })));
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let first = build_outbound_packet(
        &old_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"first",
    );
    let second = build_outbound_packet(
        &old_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"buffered",
    );
    process_packet(&handle, &tx, old_peer.addr, &second.bytes)
        .await
        .unwrap();
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
    assert!(old_peer.receive.remote_ordered_sequence.lock()[&channel_id]
        .future
        .contains_key(&1));

    tokio::time::timeout(
        Duration::from_secs(1),
        process_packet(&handle, &tx, old_peer.addr, &first.bytes),
    )
    .await
    .expect("reentrant cleanup must not block receive")
    .unwrap();
    assert!(old_peer.read_gate.is_closed());
    assert!(handle.peers.contains_key(&old_peer.id));
    assert!(old_peer.receive.remote_ordered_sequence.lock().is_empty());
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    assert!(!ack_bit(
        &old_peer.receive.outgoing_acks.lock()[&channel_id].bits,
        0
    ));

    // Retaining the closed PeerState must not retain its global budget reservation.
    // A distinct peer can immediately consume the entire one-packet shared budget.
    let new_addr = loopback_addr(4297);
    let mut new_peer = test_peer_state(1);
    Arc::get_mut(&mut new_peer).unwrap().addr = new_addr;
    handle.peers.insert(new_peer.id, new_peer.clone());
    handle.by_addr.insert(new_addr, new_peer.id);
    let _ = build_outbound_packet(
        &new_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"new-first",
    );
    let new_second = build_outbound_packet(
        &new_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"new-buffered",
    );
    process_packet(&handle, &tx, new_addr, &new_second.bytes)
        .await
        .unwrap();
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
    assert!(old_peer.receive.remote_ordered_sequence.lock().is_empty());
    assert_eq!(
        old_peer
            .receive
            .reorder_usage
            .retained_bytes
            .load(Ordering::Relaxed),
        0
    );
    handle.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_close_wins_before_final_ordered_commit_ack_and_event() {
    let (mut handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
            .await
            .unwrap();
    handle.shutdown();
    handle.reorder_budget = ReorderBudget::with_limits(ReorderBudgetLimits {
        packets: 1,
        bytes: 1_024,
        peer_packets: 1,
        peer_bytes: 1_024,
    });
    let old_peer = test_peer_state(0);
    handle.peers.insert(old_peer.id, old_peer.clone());
    handle.by_addr.insert(old_peer.addr, old_peer.id);
    handle.set_realtime_handler(Some(Arc::new(|_, session| {
        assert!(session
            .state
            .receive
            .remote_ordered_sequence
            .try_lock()
            .is_some());
        false
    })));
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let first = build_outbound_packet(
        &old_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"head",
    );
    let second = build_outbound_packet(
        &old_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"future",
    );
    process_packet(&handle, &tx, old_peer.addr, &second.bytes)
        .await
        .unwrap();
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

    let barrier = Arc::new(std::sync::Barrier::new(2));
    *old_peer.read_gate.before_ordered_commit.lock() = Some(barrier.clone());
    let worker_handle = handle.clone();
    let worker_tx = tx.clone();
    let worker_addr = old_peer.addr;
    let first_packet = first.bytes;
    let worker = tokio::spawn(async move {
        process_packet(&worker_handle, &worker_tx, worker_addr, &first_packet).await
    });

    // The worker has passed the preliminary session check and callback, but has not yet
    // entered the atomic final check/commit/ACK/event-admission section.
    barrier.wait();
    assert!(handle.close_session_admission(&handle.peer_session(old_peer.id).unwrap()));
    barrier.wait();
    tokio::time::timeout(Duration::from_secs(1), worker)
        .await
        .expect("receive must finish after close wins the final admission race")
        .unwrap()
        .unwrap();

    assert!(handle.peers.contains_key(&old_peer.id));
    assert!(old_peer.receive.remote_ordered_sequence.lock().is_empty());
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    assert_eq!(
        old_peer
            .receive
            .reorder_usage
            .retained_bytes
            .load(Ordering::Relaxed),
        0
    );
    assert!(!ack_bit(
        &old_peer.receive.outgoing_acks.lock()[&channel_id].bits,
        0
    ));
    assert!(events.try_recv().is_err());

    let new_addr = loopback_addr(4297);
    let mut new_peer = test_peer_state(1);
    Arc::get_mut(&mut new_peer).unwrap().addr = new_addr;
    handle.peers.insert(new_peer.id, new_peer.clone());
    handle.by_addr.insert(new_addr, new_peer.id);
    let _new_head = build_outbound_packet(
        &new_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"new-head",
    );
    let new_future = build_outbound_packet(
        &new_peer,
        channels::CHAT,
        DeliveryMethod::ReliableOrdered,
        b"new-future",
    );
    process_packet(&handle, &tx, new_addr, &new_future.bytes)
        .await
        .unwrap();
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);
    handle.shutdown();
}

fn single_slot_admission() -> OrderedAdmissionConfig {
    OrderedAdmissionConfig {
        regular_capacity: 1,
        critical_capacity: 1,
        per_lane: 2,
        per_peer: 2,
        critical_per_lane: 1,
        critical_per_peer: 1,
        critical_channel: channels::REGISTRY_CONTROL,
    }
}

#[tokio::test]
async fn closed_ordered_receiver_preserves_live_session_and_other_routes() {
    let (handle, tx, mut events) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 8, 1)
            .await
            .unwrap();
    handle.shutdown();
    let peer = test_peer_state(0);
    handle.peers.insert(peer.id, peer.clone());
    handle.by_addr.insert(peer.addr, peer.id);
    let (ordered_rx, _critical) = handle
        .enable_ordered_admission(single_slot_admission())
        .unwrap();

    let ordered_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let token = handle
        .reorder_budget
        .try_reserve(&peer.receive.reorder_usage, 8)
        .unwrap();
    peer.receive.remote_ordered_sequence.lock().insert(
        ordered_channel,
        OrderedReceiveState {
            future: HashMap::from([(
                0,
                RetainedOrderedMessage {
                    payload: Bytes::from_static(b"retained"),
                    fragment: None,
                    budgets: vec![token],
                },
            )]),
            ..OrderedReceiveState::default()
        },
    );
    peer.receive
        .ordered_reorder_active
        .store(true, Ordering::Release);
    drop(ordered_rx);

    drain_ordered_peer(&handle, &tx, &peer, 8)
        .expect("closed ordered receiver is isolated to its route");
    assert!(handle.is_current_peer_state(peer.id, &peer));
    assert!(!peer.read_gate.is_closed());
    assert!(peer.receive.ordered_reorder_active.load(Ordering::Acquire));
    assert!(
        peer.receive.remote_ordered_sequence.lock()[&ordered_channel]
            .future
            .contains_key(&0)
    );
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

    // The session remains usable for a different delivery route, and closing one
    // ordered event consumer does not emit a false peer disconnect.
    let unordered_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableUnordered);
    let mut packet = vec![PacketProperty::Channeled as u8];
    packet.extend_from_slice(&0u16.to_le_bytes());
    packet.push(unordered_channel);
    packet.extend_from_slice(b"other-route");
    process_packet(&handle, &tx, peer.addr, &packet)
        .await
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(ServerEvent::Message { .. })
    ));
    assert!(handle.peer_session(peer.id).is_some());
    assert!(!peer.read_gate.is_closed());
    assert!(events.try_recv().is_err());
    handle.shutdown();
}

#[tokio::test]
async fn full_ordered_ingress_preserves_control_queue_and_retry_ack_state() {
    let (handle, tx, mut control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    handle.shutdown();
    let (mut ordered, _critical) = handle
        .enable_ordered_admission(single_slot_admission())
        .unwrap();
    assert!(handle
        .enable_ordered_admission(single_slot_admission())
        .is_err());
    let peer = test_peer_state(0);
    handle.peers.insert(0, peer.clone());
    let mut receive = OrderedReceiveState {
        expected: 0,
        committed: [None; DEFAULT_WINDOW_SIZE],
        future: HashMap::new(),
    };
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let event = || ServerEvent::Message {
        peer: 0,
        session: PeerSession {
            peer: 0,
            state: peer.clone(),
        },
        channel: channels::CHAT,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::from_static(b"ordered"),
    };
    assert!(
        deliver_ordered_event(&handle, &tx, 0, &peer, channel_id, 0, &mut receive, event())
            .unwrap()
    );
    assert!(
        !deliver_ordered_event(&handle, &tx, 0, &peer, channel_id, 1, &mut receive, event())
            .unwrap()
    );
    assert_eq!(receive.expected, 1);
    assert!(!receive.is_committed(1));
    assert!(!ack_bit(
        &peer.receive.outgoing_acks.lock()[&channel_id].bits,
        1
    ));
    tx.try_send(ServerEvent::NetworkError("control still admitted".into()))
        .unwrap();
    assert!(matches!(
        control.recv().await,
        Some(ServerEvent::NetworkError(_))
    ));
    assert!(matches!(
        ordered.recv().await.map(|entry| entry.event),
        Some(ServerEvent::Message { .. })
    ));
    assert!(
        deliver_ordered_event(&handle, &tx, 0, &peer, channel_id, 1, &mut receive, event())
            .unwrap()
    );
    assert!(receive.is_committed(1));
    assert!(ack_bit(
        &peer.receive.outgoing_acks.lock()[&channel_id].bits,
        1
    ));
    assert!(matches!(
        ordered.recv().await.map(|entry| entry.event),
        Some(ServerEvent::Message { .. })
    ));
}

#[tokio::test]
async fn ordered_admission_withholds_ack_at_quota_and_releases_on_drop() {
    let (handle, tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let peer = test_peer_state(0);
    handle.peers.insert(0, peer.clone());
    let (mut regular, mut critical) = handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 4,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        })
        .unwrap();
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let event = |sequence: u16| ServerEvent::Message {
        peer: 0,
        session: PeerSession {
            peer: 0,
            state: peer.clone(),
        },
        channel: channels::CHAT,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::from(sequence.to_le_bytes().to_vec()),
    };
    let mut receive = OrderedReceiveState::default();
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &peer,
        channel_id,
        0,
        &mut receive,
        event(0)
    )
    .unwrap());
    assert_eq!(receive.expected, 1);
    assert!(matches!(
        critical.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let first = regular.try_recv().unwrap();
    assert!(first.admission.is_some());
    assert!(!deliver_ordered_event(
        &handle,
        &tx,
        0,
        &peer,
        channel_id,
        1,
        &mut receive,
        event(1)
    )
    .unwrap());
    assert_eq!(receive.expected, 1);
    assert_eq!(
        peer.receive.outgoing_acks.lock()[&channel_id].bits[0] & 2,
        0
    );
    drop(first);
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &peer,
        channel_id,
        1,
        &mut receive,
        event(1)
    )
    .unwrap());
    assert_eq!(receive.expected, 2);
    let critical_event = ServerEvent::Message {
        peer: 0,
        session: PeerSession {
            peer: 0,
            state: peer.clone(),
        },
        channel: channels::REGISTRY_CONTROL,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::new(),
    };
    let critical_channel_id =
        DeliveryMethod::channel_id(channels::REGISTRY_CONTROL, DeliveryMethod::ReliableOrdered);
    let mut critical_receive = OrderedReceiveState::default();
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &peer,
        critical_channel_id,
        0,
        &mut critical_receive,
        critical_event
    )
    .unwrap());
    assert!(regular.try_recv().is_ok());
    assert!(critical.try_recv().is_ok());
}

#[tokio::test]
async fn ordered_admission_separates_peers_and_session_incarnations() {
    let (handle, tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let first = test_peer_state(0);
    let other = test_peer_state(1);
    handle.peers.insert(0, first.clone());
    handle.peers.insert(1, other.clone());
    let (mut regular, _critical) = handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 4,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        })
        .unwrap();
    let make_event = |id, peer: &Arc<PeerState>| ServerEvent::Message {
        peer: id,
        session: PeerSession {
            peer: id,
            state: peer.clone(),
        },
        channel: channels::CHAT,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::new(),
    };
    let cid = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let mut a = OrderedReceiveState::default();
    let mut b = OrderedReceiveState::default();
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &first,
        cid,
        0,
        &mut a,
        make_event(0, &first)
    )
    .unwrap());
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        1,
        &other,
        cid,
        0,
        &mut b,
        make_event(1, &other)
    )
    .unwrap());
    let old_session_event = regular.try_recv().unwrap();
    drop(regular.try_recv().unwrap());
    let replacement = test_peer_state(0);
    handle.peers.insert(0, replacement.clone());
    let mut c = OrderedReceiveState::default();
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &replacement,
        cid,
        0,
        &mut c,
        make_event(0, &replacement)
    )
    .unwrap());
    let replacement_event = regular.try_recv().unwrap();
    drop(old_session_event);
    assert_eq!(
        handle
            .ordered_admission
            .read()
            .as_ref()
            .unwrap()
            .budget
            .regular_total
            .load(Ordering::Relaxed),
        1
    );
    drop(replacement_event);
}

#[tokio::test]
async fn ordered_global_regular_budget_does_not_block_critical_auth_admission() {
    let (handle, tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let ordinary = test_peer_state(0);
    let auth = test_peer_state(1);
    handle.peers.insert(0, ordinary.clone());
    handle.peers.insert(1, auth.clone());
    let (mut regular, mut critical) = handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 1,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let event = |id, peer: &Arc<PeerState>, channel| ServerEvent::Message {
        peer: id,
        session: PeerSession {
            peer: id,
            state: peer.clone(),
        },
        channel,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::new(),
    };
    let mut ordinary_receive = OrderedReceiveState::default();
    let mut blocked_receive = OrderedReceiveState::default();
    let ordinary_channel =
        DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        0,
        &ordinary,
        ordinary_channel,
        0,
        &mut ordinary_receive,
        event(0, &ordinary, channels::CHAT)
    )
    .unwrap());
    assert!(!deliver_ordered_event(
        &handle,
        &tx,
        1,
        &auth,
        ordinary_channel,
        0,
        &mut blocked_receive,
        event(1, &auth, channels::CHAT)
    )
    .unwrap());
    assert_eq!(blocked_receive.expected, 0);
    let mut auth_receive = OrderedReceiveState::default();
    let auth_channel =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        1,
        &auth,
        auth_channel,
        0,
        &mut auth_receive,
        event(1, &auth, channels::AUTH_IDENTITY)
    )
    .unwrap());
    assert!(regular.try_recv().is_ok());
    assert!(critical.try_recv().is_ok());
}

#[tokio::test]
async fn critical_admission_limits_auth_per_peer_without_blocking_other_peers() {
    let (handle, tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let first_peer = test_peer_state(0);
    let second_peer = test_peer_state(1);
    handle.peers.insert(0, first_peer.clone());
    handle.peers.insert(1, second_peer.clone());
    let (mut _regular, mut critical) = handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 4,
            critical_capacity: 4,
            per_lane: 4,
            per_peer: 4,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let event = |id, peer: &Arc<PeerState>| ServerEvent::Message {
        peer: id,
        session: PeerSession {
            peer: id,
            state: peer.clone(),
        },
        channel: channels::AUTH_IDENTITY,
        delivery: DeliveryMethod::ReliableOrdered,
        payload: Bytes::new(),
    };
    let channel_id =
        DeliveryMethod::channel_id(channels::AUTH_IDENTITY, DeliveryMethod::ReliableOrdered);
    let mut first_receive = OrderedReceiveState::default();
    for sequence in 0..2 {
        assert!(deliver_ordered_event(
            &handle,
            &tx,
            0,
            &first_peer,
            channel_id,
            sequence,
            &mut first_receive,
            event(0, &first_peer),
        )
        .unwrap());
    }
    assert!(!deliver_ordered_event(
        &handle,
        &tx,
        0,
        &first_peer,
        channel_id,
        2,
        &mut first_receive,
        event(0, &first_peer),
    )
    .unwrap());
    assert_eq!(first_receive.expected, 2);
    assert_eq!(
        first_peer.receive.outgoing_acks.lock()[&channel_id].bits[0] & (1 << 2),
        0
    );

    let mut second_receive = OrderedReceiveState::default();
    assert!(deliver_ordered_event(
        &handle,
        &tx,
        1,
        &second_peer,
        channel_id,
        0,
        &mut second_receive,
        event(1, &second_peer),
    )
    .unwrap());
    assert_eq!(second_receive.expected, 1);
    let mut admitted = 0;
    while critical.try_recv().is_ok() {
        admitted += 1;
    }
    assert_eq!(admitted, 3);
}

#[tokio::test]
async fn ordered_admission_rejects_zero_quotas() {
    let (handle, _tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let config = OrderedAdmissionConfig {
        regular_capacity: 1,
        critical_capacity: 1,
        per_lane: 1,
        per_peer: 1,
        critical_per_lane: 1,
        critical_per_peer: 1,
        critical_channel: channels::AUTH_IDENTITY,
    };
    let zeroers: [fn(&mut OrderedAdmissionConfig); 6] = [
        |config: &mut OrderedAdmissionConfig| config.regular_capacity = 0,
        |config: &mut OrderedAdmissionConfig| config.critical_capacity = 0,
        |config: &mut OrderedAdmissionConfig| config.per_lane = 0,
        |config: &mut OrderedAdmissionConfig| config.per_peer = 0,
        |config: &mut OrderedAdmissionConfig| config.critical_per_lane = 0,
        |config: &mut OrderedAdmissionConfig| config.critical_per_peer = 0,
    ];
    for set_zero in zeroers {
        let mut invalid = config;
        set_zero(&mut invalid);
        assert!(handle.enable_ordered_admission(invalid).is_err());
    }
}

#[tokio::test]
async fn future_reorder_uses_reorder_budget_then_drains_after_admission_frees() {
    let (handle, tx, _control) =
        TransportHandle::bind_with_options(loopback_addr(0), true, true, 2, 1)
            .await
            .unwrap();
    let peer = test_peer_state(0);
    handle.peers.insert(0, peer.clone());
    let (mut regular, _critical) = handle
        .enable_ordered_admission(OrderedAdmissionConfig {
            regular_capacity: 4,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        })
        .unwrap();
    let channel_id = DeliveryMethod::channel_id(channels::CHAT, DeliveryMethod::ReliableOrdered);
    let ordered = OrderedChannel {
        handle: &handle,
        tx: &tx,
        peer: &peer,
        channel_id,
    };
    let admit = |sequence: u16| {
        ordered
            .admit(sequence, &sequence.to_le_bytes(), None)
            .unwrap()
    };
    admit(0);
    let first = regular.try_recv().unwrap();
    admit(2);
    assert_eq!(
        peer.receive.remote_ordered_sequence.lock()[&channel_id]
            .future
            .len(),
        1
    );
    drop(first);
    admit(1);
    assert_eq!(
        peer.receive.remote_ordered_sequence.lock()[&channel_id]
            .future
            .len(),
        1
    );
    drop(regular.try_recv().unwrap());
    assert_eq!(drain_ordered_peer(&handle, &tx, &peer, 8).unwrap(), 1);
    let drained = regular.try_recv().unwrap();
    assert!(
        matches!(drained.event, ServerEvent::Message { payload, .. } if payload.as_ref() == 2u16.to_le_bytes())
    );
    assert_eq!(
        peer.receive.remote_ordered_sequence.lock()[&channel_id]
            .future
            .len(),
        0
    );
}

#[test]
fn concurrent_ordered_reservations_cannot_overbook_last_slot() {
    let peer = test_peer_state(0);
    let state = Arc::new(OrderedAdmissionState {
        limits: OrderedAdmissionConfig {
            regular_capacity: 1,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        },
        regular_total: AtomicUsize::new(0),
        critical_total: AtomicUsize::new(0),
    });
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let threads: Vec<_> = [channels::CHAT, channels::PLAYER_AVATAR_HIGH]
        .into_iter()
        .map(|channel| {
            let state = state.clone();
            let peer = peer.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                state.reserve(&peer, channel)
            })
        })
        .collect();
    barrier.wait();
    let permits: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(permits.iter().filter(|permit| permit.is_some()).count(), 1);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 1);
    drop(permits);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
}

#[test]
fn concurrent_ordered_reservations_respect_peer_lane_and_global_caps() {
    let config = OrderedAdmissionConfig {
        regular_capacity: 3,
        critical_capacity: 1,
        per_lane: 2,
        per_peer: 2,
        critical_per_lane: 1,
        critical_per_peer: 1,
        critical_channel: channels::REGISTRY_CONTROL,
    };
    let state = Arc::new(OrderedAdmissionState {
        limits: config,
        regular_total: AtomicUsize::new(0),
        critical_total: AtomicUsize::new(0),
    });
    let race = |assignments: Vec<(Arc<PeerState>, u8)>| {
        let barrier = Arc::new(std::sync::Barrier::new(assignments.len() + 1));
        let workers: Vec<_> = assignments
            .into_iter()
            .map(|(peer, channel)| {
                let state = state.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    state.reserve(&peer, channel)
                })
            })
            .collect();
        barrier.wait();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    };

    let peer = test_peer_state(0);
    let permits = race((0..8).map(|index| (peer.clone(), index as u8)).collect());
    assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 2);
    assert!(
        peer.receive
            .ordered_admission
            .regular
            .load(Ordering::Relaxed)
            <= 2
    );
    drop(permits);

    let lane_peer = test_peer_state(1);
    let permits = race(
        (0..4)
            .map(|_| (lane_peer.clone(), channels::CHAT))
            .collect(),
    );
    assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 2);
    assert_eq!(
        lane_peer.receive.ordered_admission.regular_lanes[channels::CHAT as usize]
            .load(Ordering::Relaxed),
        2
    );
    drop(permits);

    let peers: Vec<_> = (10..=13).map(test_peer_state).collect();
    let permits = race(
        peers
            .iter()
            .enumerate()
            .map(|(index, peer)| (peer.clone(), index as u8))
            .collect(),
    );
    assert!(permits.iter().filter(|permit| permit.is_some()).count() <= 3);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 3);
    drop(permits);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
}

#[test]
fn ordered_reservation_rolls_back_local_counters_when_later_cap_fails() {
    let state = Arc::new(OrderedAdmissionState {
        limits: OrderedAdmissionConfig {
            regular_capacity: 1,
            critical_capacity: 1,
            per_lane: 1,
            per_peer: 1,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::REGISTRY_CONTROL,
        },
        regular_total: AtomicUsize::new(0),
        critical_total: AtomicUsize::new(0),
    });
    let admitted = test_peer_state(0);
    let blocked = test_peer_state(1);
    let held = state.reserve(&admitted, channels::CHAT).unwrap();
    assert!(state
        .reserve(&blocked, channels::PLAYER_AVATAR_HIGH)
        .is_none());
    assert_eq!(
        blocked
            .receive
            .ordered_admission
            .regular
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        blocked.receive.ordered_admission.regular_lanes[channels::PLAYER_AVATAR_HIGH as usize]
            .load(Ordering::Relaxed),
        0
    );
    drop(held);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);

    let held = state.reserve(&blocked, channels::CHAT).unwrap();
    assert!(state
        .reserve(&blocked, channels::PLAYER_AVATAR_HIGH)
        .is_none());
    assert_eq!(
        blocked
            .receive
            .ordered_admission
            .regular
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        blocked.receive.ordered_admission.regular_lanes[channels::CHAT as usize]
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        blocked.receive.ordered_admission.regular_lanes[channels::PLAYER_AVATAR_HIGH as usize]
            .load(Ordering::Relaxed),
        0
    );
    drop(held);
    assert_eq!(state.regular_total.load(Ordering::Relaxed), 0);
    assert_eq!(
        blocked
            .receive
            .ordered_admission
            .regular
            .load(Ordering::Relaxed),
        0
    );
}
