use super::*;

#[test]
fn offload_reads_do_not_wait_for_the_session_table() {
    let broker = P2pBroker::default();
    broker.offloaded_pairs().insert(pack_pair(1, 2), ());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let guard = broker.table.lock();
        scope.spawn(|| {
            tx.send((broker.is_offloaded(2, 1), broker.is_offloaded(1, 1)))
                .unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(2));
        drop(guard);
        assert_eq!(result.unwrap(), (true, false));
    });
}

#[tokio::test]
async fn link_up_requires_an_accepted_session_and_both_matching_participants() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    let token = "link";
    assert!(broker.claim_for_test(token, P2pSession::new(1, 2)));
    for (sub, sender, other) in [
        (channels::P2P_SUB_LINK_UP, 1, 2),
        (channels::P2P_SUB_LINK_UP, 2, 1),
        (channels::P2P_SUB_ACCEPT, 2, 1),
        (channels::P2P_SUB_LINK_UP, 1, 9),
        (channels::P2P_SUB_LINK_UP, 9, 1),
        (channels::P2P_SUB_LINK_UP, 2, 1),
    ] {
        broker
            .handle_signal(
                &transport,
                sender,
                &encode_signal(sub, other, token),
                true,
                |_| true,
            )
            .await;
        assert!(!broker.is_offloaded(1, 2));
    }
    let session = broker.snapshot(token);
    assert!(!session.initiator_link_up && session.target_link_up);
    broker
        .handle_signal(
            &transport,
            1,
            &encode_signal(channels::P2P_SUB_LINK_UP, 2, token),
            true,
            |_| true,
        )
        .await;
    assert!(broker.is_offloaded(1, 2));
    transport.shutdown();
}

#[tokio::test]
async fn deferred_teardown_does_not_notify_a_recycled_peer_id() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_socket, original) = connected_signal_peer(&transport, &mut events).await;
    let id = original.peer_id();
    let broker = ready_broker_for("departing", PeerId::MAX, id);
    let mut out = Notifications::new(&transport);
    broker
        .table
        .lock()
        .remove_peer(PeerId::MAX, &broker.offloaded_pairs, &mut out);
    assert_eq!(out.pending.len(), 1);
    assert!(out.pending[0].0.same_connection(&original));
    broker.assert_empty();
    assert!(transport
        .disconnect_session(&original, "recycle")
        .await
        .unwrap());
    original.wait_for_read_leases().await;
    transport.recycle_peer_id(id);
    let (_replacement_socket, replacement) = connected_signal_peer(&transport, &mut events).await;
    assert_eq!(replacement.peer_id(), id);
    assert!(!replacement.same_connection(&original));
    out.send().await;
    assert_no_signal_queued(&transport, &replacement).await;
    transport.shutdown();
}

#[tokio::test]
async fn stale_transport_cleanup_notifies_connected_counterpart_with_token() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (socket, peer) = connected_signal_peer(&transport, &mut events).await;
    let disconnected = PeerId::MAX;
    let broker = P2pBroker::default();
    let mut stale = P2pSession::new(peer.peer_id(), disconnected);
    stale.state = SessionState::Punched;
    stale.initiator_link_up = true;
    stale.target_link_up = true;
    assert!(broker.claim_for_test("stale", stale));
    broker
        .offloaded_pairs
        .insert(pack_pair(peer.peer_id(), disconnected), ());

    broker
        .handle_nat_introduction_request(
            &transport,
            socket.local_addr().unwrap(),
            socket.local_addr().unwrap(),
            "unknown-token".into(),
        )
        .await;
    assert!(broker.table.lock().sessions.contains_key("stale"));

    broker
        .maintain_lifecycle(&transport, tokio::time::Instant::now())
        .await;

    broker.assert_empty();
    assert_eq!(
        receive_signal(&socket).await,
        encode_signal(channels::P2P_SUB_CANCEL, disconnected, "stale")
    );
    transport.shutdown();
}

#[tokio::test]
async fn lifecycle_maintenance_cleans_churn_without_per_session_timers() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    for index in 0..256u16 {
        let initiator = index.wrapping_mul(2);
        let target = initiator.wrapping_add(1);
        let token = format!("churn-{index}");
        let mut stale = P2pSession::new(initiator, target);
        stale.state = SessionState::Punched;
        stale.initiator_link_up = true;
        stale.target_link_up = true;
        stale.offload_lease_deadline = Some(tokio::time::Instant::now());
        assert!(broker.claim_for_test(&token, stale));
        broker
            .offloaded_pairs
            .insert(pack_pair(initiator, target), ());
    }

    broker
        .maintain_lifecycle(&transport, tokio::time::Instant::now())
        .await;

    broker.assert_empty();
    transport.shutdown();
}

#[tokio::test]
async fn offload_lease_expires_connected_pair_and_notifies_both_peers() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let broker = P2pBroker::default();
    let mut linked = P2pSession::new(a.peer_id(), b.peer_id());
    linked.state = SessionState::Punched;
    let endpoint = |addr| {
        Some(NatEndpoint {
            internal: addr,
            external: addr,
        })
    };
    linked.initiator_endpoint = endpoint(a_socket.local_addr().unwrap());
    linked.target_endpoint = endpoint(b_socket.local_addr().unwrap());
    linked.initiator_link_up = true;
    assert!(broker.claim_for_test("lease-test", linked));

    broker
        .handle_signal(
            &transport,
            b.peer_id(),
            &encode_signal(channels::P2P_SUB_LINK_UP, a.peer_id(), "lease-test"),
            true,
            |_| true,
        )
        .await;
    assert_eq!(
        receive_signal(&a_socket).await,
        encode_signal(channels::P2P_SUB_OFFLOADED, b.peer_id(), "lease-test")
    );
    assert_eq!(
        receive_signal(&b_socket).await,
        encode_signal(channels::P2P_SUB_OFFLOADED, a.peer_id(), "lease-test")
    );
    let deadline = broker
        .snapshot("lease-test")
        .offload_lease_deadline
        .unwrap();
    assert!(transport.peer_addr(a.peer_id()).is_some());
    assert!(transport.peer_addr(b.peer_id()).is_some());
    assert!(broker.is_offloaded(a.peer_id(), b.peer_id()));
    broker
        .maintain_lifecycle(&transport, deadline - Duration::from_nanos(1))
        .await;
    assert!(broker.is_offloaded(a.peer_id(), b.peer_id()));
    assert!(broker.table.lock().sessions.contains_key("lease-test"));

    broker.maintain_lifecycle(&transport, deadline).await;

    broker.assert_empty();
    assert!(transport.peer_addr(a.peer_id()).is_some());
    assert!(transport.peer_addr(b.peer_id()).is_some());
    assert_eq!(
        receive_signal(&a_socket).await,
        encode_signal(channels::P2P_SUB_LINK_LOST, b.peer_id(), "lease-test")
    );
    assert_eq!(
        receive_signal(&b_socket).await,
        encode_signal(channels::P2P_SUB_LINK_LOST, a.peer_id(), "lease-test")
    );
    transport.shutdown();
}

#[tokio::test]
async fn every_linked_token_has_a_fixed_lease_even_for_the_same_pair() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (_b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let broker = P2pBroker::default();
    for token in ["first-lease", "second-lease"] {
        let mut linked = P2pSession::new(a.peer_id(), b.peer_id());
        linked.state = SessionState::Punched;
        linked.initiator_link_up = true;
        assert!(broker.claim_for_test(token, linked));
        broker
            .handle_signal(
                &transport,
                b.peer_id(),
                &encode_signal(channels::P2P_SUB_LINK_UP, a.peer_id(), token),
                true,
                |_| true,
            )
            .await;
    }
    let second_deadline = broker
        .snapshot("second-lease")
        .offload_lease_deadline
        .expect("every linked session needs its own deadline");
    broker
        .handle_signal(
            &transport,
            b.peer_id(),
            &encode_signal(channels::P2P_SUB_LINK_UP, a.peer_id(), "second-lease"),
            true,
            |_| true,
        )
        .await;
    assert_eq!(
        broker.snapshot("second-lease").offload_lease_deadline,
        Some(second_deadline)
    );

    // Model two links established at different times without a long sleep.
    let first_deadline = second_deadline - Duration::from_secs(1);
    broker
        .table
        .lock()
        .sessions
        .get_mut("first-lease")
        .unwrap()
        .offload_lease_deadline = Some(first_deadline);
    broker.maintain_lifecycle(&transport, first_deadline).await;
    assert!(!broker.table.lock().sessions.contains_key("first-lease"));
    assert!(broker.table.lock().sessions.contains_key("second-lease"));
    assert!(
        broker.is_offloaded(a.peer_id(), b.peer_id()),
        "another unexpired linked session must retain the pair marker"
    );
    broker.maintain_lifecycle(&transport, second_deadline).await;
    broker.assert_empty();
    transport.shutdown();
}

#[tokio::test]
async fn cancelling_one_token_keeps_another_linked_token_offloaded_without_maintenance() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    for (token, initiator, target) in [("first", 1, 2), ("second", 2, 1)] {
        let mut linked = P2pSession::new(initiator, target);
        linked.state = SessionState::Punched;
        linked.initiator_link_up = true;
        linked.target_link_up = true;
        linked.offload_lease_deadline = Some(tokio::time::Instant::now() + OFFLOAD_LEASE);
        assert!(broker.claim_for_test(token, linked));
    }
    broker.offloaded_pairs.insert(pack_pair(1, 2), ());
    for (token, still_linked) in [("first", true), ("second", false)] {
        broker
            .handle_signal(
                &transport,
                1,
                &encode_signal(channels::P2P_SUB_CANCEL, 2, token),
                true,
                |_| true,
            )
            .await;
        assert_eq!(broker.is_offloaded(2, 1), still_linked);
    }
    broker.assert_empty();
    transport.shutdown();
}

#[tokio::test]
async fn link_lost_cannot_be_undone_by_another_token_for_the_same_pair() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (_b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let broker = P2pBroker::default();
    let now = tokio::time::Instant::now();
    for token in ["first-link", "second-link"] {
        let mut linked = P2pSession::new(a.peer_id(), b.peer_id());
        linked.state = SessionState::Punched;
        linked.initiator_link_up = true;
        linked.target_link_up = true;
        linked.offload_lease_deadline = Some(now + OFFLOAD_LEASE);
        assert!(broker.claim_for_test(token, linked));
    }
    assert!(broker.claim_for_test("pending-link", P2pSession::new(a.peer_id(), b.peer_id())));
    broker
        .offloaded_pairs
        .insert(pack_pair(a.peer_id(), b.peer_id()), ());
    broker
        .handle_signal(
            &transport,
            a.peer_id(),
            &encode_signal(channels::P2P_SUB_LINK_LOST, b.peer_id(), "first-link"),
            true,
            |_| true,
        )
        .await;
    assert!(!broker.is_offloaded(a.peer_id(), b.peer_id()));
    broker.maintain_lifecycle(&transport, now).await;
    assert!(
        !broker.is_offloaded(a.peer_id(), b.peer_id()),
        "housekeeping must not restore a lost direct link"
    );
    for token in ["first-link", "second-link"] {
        let session = broker.snapshot(token);
        assert!(!session.initiator_link_up && !session.target_link_up);
        assert_eq!(session.state, SessionState::ReadyForPunch);
        assert!(session.offload_lease_deadline.is_none());
    }
    assert_eq!(
        broker.snapshot("pending-link").state,
        SessionState::Awaiting
    );
    transport.shutdown();
}
