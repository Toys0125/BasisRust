use super::*;

#[tokio::test]
async fn request_forwards_the_key_only_to_the_authorized_target() {
    for allowed in [false, true] {
        let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
        let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
        let broker = P2pBroker::default();
        let token = "request";
        let key = Some([42; 32]);
        let request = encode_signal_with_key(channels::P2P_SUB_REQUEST, b.peer_id(), token, key);
        broker
            .handle_signal(&transport, a.peer_id(), &request, allowed, |_| true)
            .await;
        if allowed {
            assert_eq!(
                receive_signal(&b_socket).await,
                encode_signal_with_key(channels::P2P_SUB_REQUEST, a.peer_id(), token, key)
            );
            assert_eq!(
                receive_signal(&a_socket).await,
                encode_signal(channels::P2P_SUB_SERVER_ARMED, b.peer_id(), token)
            );
            assert_eq!(broker.snapshot(token).state, SessionState::Awaiting);
        } else {
            assert_eq!(
                receive_signal(&a_socket).await,
                encode_signal(channels::P2P_SUB_CANCEL, b.peer_id(), token)
            );
            assert_no_signal_queued(&transport, &b).await;
            broker.assert_empty();
        }
        transport.shutdown();
    }
}

#[test]
fn session_admission_bounds_both_participants_and_releases_capacity() {
    for crowded_is_target in [false, true] {
        let broker = P2pBroker::default();
        let pair = |other| {
            if crowded_is_target {
                (other, 1)
            } else {
                (1, other)
            }
        };
        for index in 0..MAX_SESSIONS_PER_PEER {
            let (initiator, target) = pair(u16::try_from(index + 2).unwrap());
            assert!(broker.claim_for_test(
                &format!("bounded-{index}"),
                P2pSession::new(initiator, target)
            ));
        }
        let (initiator, target) = pair(5000);
        assert!(!broker.claim_for_test("overflow", P2pSession::new(initiator, target)));
        assert_eq!(broker.table.lock().sessions.len(), MAX_SESSIONS_PER_PEER);
        assert!(!broker.table.lock().peer_sessions.contains_key(&5000));
        let (first_initiator, first_target) = pair(2);
        assert!(broker
            .table
            .lock()
            .remove_authorized(
                "bounded-0",
                first_initiator,
                first_target,
                &broker.offloaded_pairs
            )
            .is_some());
        assert!(broker.claim_for_test("overflow", P2pSession::new(initiator, target)));
        assert_eq!(
            broker.table.lock().peer_sessions.get(&1).unwrap().len(),
            MAX_SESSIONS_PER_PEER
        );
    }
}

#[tokio::test]
async fn token_collision_does_not_replace_either_pair_bookkeeping() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    assert!(broker.claim_for_test("shared", P2pSession::new(1, 2)));
    for (sender, other) in [(1, 3), (4, 2), (1, 2)] {
        let signal = encode_signal(channels::P2P_SUB_REQUEST, other, "shared");
        broker
            .handle_signal(&transport, sender, &signal, true, |_| true)
            .await;
        let current = broker.snapshot("shared");
        assert_eq!(current.initiator_peer_id, 1);
        assert_eq!(current.target_peer_id, 2);
        assert_eq!(broker.table.lock().peer_sessions.len(), 2);
    }
    transport.shutdown();
}

#[test]
fn concurrent_token_claims_have_a_single_owner() {
    let broker = P2pBroker::default();
    let start = Arc::new(std::sync::Barrier::new(3));
    let claims = [(1, 2), (3, 4)].map(|(initiator, target)| {
        let broker = broker.clone();
        let start = start.clone();
        std::thread::spawn(move || {
            start.wait();
            broker.claim_for_test("collision", P2pSession::new(initiator, target))
        })
    });
    start.wait();
    let winners = claims.map(|claim| claim.join().unwrap());
    assert_eq!(winners.into_iter().filter(|won| *won).count(), 1);
    let winner = broker.snapshot("collision");
    assert!(matches!(
        (winner.initiator_peer_id, winner.target_peer_id),
        (1, 2) | (3, 4)
    ));
}

#[tokio::test]
async fn forged_destructive_signals_preserve_session_and_offload_state() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    for sub in [
        channels::P2P_SUB_CANCEL,
        channels::P2P_SUB_DECLINE,
        channels::P2P_SUB_LINK_LOST,
    ] {
        let broker = P2pBroker::default();
        let mut existing = P2pSession::new(1, 2);
        existing.state = SessionState::Punched;
        let addr = "127.0.0.1:1001".parse().unwrap();
        existing.initiator_endpoint = Some(NatEndpoint {
            internal: addr,
            external: addr,
        });
        existing.initiator_link_up = true;
        assert!(broker.claim_for_test("token", existing.clone()));
        broker.offloaded_pairs.insert(pack_pair(1, 2), ());
        for (sender, other) in [(9, 2), (1, 9)] {
            let signal = encode_signal(sub, other, "token");
            broker
                .handle_signal(&transport, sender, &signal, true, |_| true)
                .await;
            let current = broker.snapshot("token");
            assert_eq!(current.initiator_peer_id, 1);
            assert_eq!(current.target_peer_id, 2);
            assert_eq!(current.state, existing.state);
            assert_eq!(current.initiator_endpoint, existing.initiator_endpoint);
            assert_eq!(current.initiator_link_up, existing.initiator_link_up);
            assert!(broker.is_offloaded(1, 2));
        }
    }
    transport.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_token_reuse_and_cleanup_keep_peer_indexes_consistent() {
    const ROUNDS: usize = 2000;
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    let phase = Arc::new(std::sync::Barrier::new(3));
    let requester = {
        let broker = broker.clone();
        let transport = transport.clone();
        let phase = phase.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            for _ in 0..ROUNDS {
                phase.wait();
                runtime.block_on(broker.handle_signal(
                    &transport,
                    1,
                    &encode_signal(channels::P2P_SUB_REQUEST, 2, "reuse"),
                    true,
                    |_| true,
                ));
                phase.wait();
            }
        })
    };
    let cleaner = {
        let broker = broker.clone();
        let transport = transport.clone();
        let phase = phase.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            for round in 0..ROUNDS {
                phase.wait();
                if round % 2 == 0 {
                    let _ = broker.table.lock().remove_authorized(
                        "reuse",
                        1,
                        2,
                        &broker.offloaded_pairs,
                    );
                } else {
                    runtime.block_on(
                        broker.remove_peer(&transport, if round % 4 == 1 { 1 } else { 2 }),
                    );
                }
                phase.wait();
            }
        })
    };
    let mut inconsistent = 0;
    for _ in 0..ROUNDS {
        // Both workers are parked at the next phase while the fixture and
        // invariant snapshots are accessed; no assertion races a writer.
        *broker.table.lock() = P2pSessionTable::default();
        assert!(broker.claim_for_test("reuse", P2pSession::new(1, 2)));
        phase.wait();
        phase.wait();
        let table = broker.table.lock();
        let live = table.sessions.contains_key("reuse");
        let tracked_a = table
            .peer_sessions
            .get(&1)
            .is_some_and(|tokens| tokens.contains("reuse"));
        let tracked_b = table
            .peer_sessions
            .get(&2)
            .is_some_and(|tokens| tokens.contains("reuse"));
        inconsistent += usize::from(live != tracked_a || live != tracked_b);
    }
    requester.join().unwrap();
    cleaner.join().unwrap();
    transport.shutdown();
    assert_eq!(
        inconsistent, 0,
        "session claims and cleanup must update both peer indexes atomically"
    );
}

#[tokio::test]
async fn valid_destructive_signals_and_peer_cleanup_remove_pair_state() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    for sub in [channels::P2P_SUB_CANCEL, channels::P2P_SUB_DECLINE] {
        let broker = P2pBroker::default();
        assert!(broker.claim_for_test("token", P2pSession::new(1, 2)));
        let signal = encode_signal(sub, 2, "token");
        broker
            .handle_signal(&transport, 1, &signal, true, |_| true)
            .await;
        broker.assert_empty();
    }
    let broker = P2pBroker::default();
    let mut current = P2pSession::new(1, 2);
    current.state = SessionState::Punched;
    current.initiator_link_up = true;
    current.target_link_up = true;
    assert!(broker.claim_for_test("token", current));
    broker.offloaded_pairs.insert(pack_pair(1, 2), ());
    let signal = encode_signal(channels::P2P_SUB_LINK_LOST, 2, "token");
    broker
        .handle_signal(&transport, 1, &signal, true, |_| true)
        .await;
    let current = broker.snapshot("token");
    assert_eq!(current.state, SessionState::ReadyForPunch);
    assert!(!current.initiator_link_up && !current.target_link_up);
    assert!(!broker.is_offloaded(1, 2));
    broker.remove_peer(&transport, 1).await;
    broker.assert_empty();
    transport.shutdown();
}

#[tokio::test]
async fn request_rechecks_participant_authentication_before_claim() {
    let (transport, _events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let broker = P2pBroker::default();
    let target_checks = std::sync::atomic::AtomicUsize::new(0);
    broker
        .handle_signal(
            &transport,
            1,
            &encode_signal(channels::P2P_SUB_REQUEST, 2, "disconnect-race"),
            true,
            |peer| {
                peer != 2 || target_checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            },
        )
        .await;
    // The target disconnects after the optimistic lookup, before admission.
    let claimed = broker.table.lock().sessions.contains_key("disconnect-race");
    transport.shutdown();
    assert!(
        !claimed,
        "a stale authentication result must not admit a new session"
    );
    broker.assert_empty();
}

#[tokio::test]
async fn destructive_signals_reach_only_the_registered_counterpart() {
    for sub in [
        channels::P2P_SUB_CANCEL,
        channels::P2P_SUB_DECLINE,
        channels::P2P_SUB_LINK_LOST,
    ] {
        for reverse in [false, true] {
            let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            transport.set_compact_merge_send(false);
            let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
            let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
            let (_outsider_socket, outsider) = connected_signal_peer(&transport, &mut events).await;
            let broker = P2pBroker::default();
            assert!(broker.claim_for_test("routing", P2pSession::new(a.peer_id(), b.peer_id())));
            for (sender, other) in [
                (outsider.peer_id(), b.peer_id()),
                (a.peer_id(), outsider.peer_id()),
                (b.peer_id(), outsider.peer_id()),
            ] {
                broker
                    .handle_signal(
                        &transport,
                        sender,
                        &encode_signal(sub, other, "routing"),
                        true,
                        |_| true,
                    )
                    .await;
                for peer in [&a, &b, &outsider] {
                    assert_no_signal_queued(&transport, peer).await;
                }
            }
            let (sender, recipient, socket) = if reverse {
                (&b, &a, &a_socket)
            } else {
                (&a, &b, &b_socket)
            };
            broker
                .handle_signal(
                    &transport,
                    sender.peer_id(),
                    &encode_signal(sub, recipient.peer_id(), "routing"),
                    true,
                    |_| true,
                )
                .await;
            let received = receive_signal(socket).await;
            assert_eq!(received, encode_signal(sub, sender.peer_id(), "routing"));
            // Receivers deliberately send no ACKs. Any wrongly forwarded
            // signal remains queued or pending and cannot become idle.
            assert!(!transport.reliable_idle(recipient));
            assert_no_signal_queued(&transport, sender).await;
            assert_no_signal_queued(&transport, &outsider).await;
            transport.shutdown();
        }
    }
}
