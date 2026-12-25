use super::*;
use basis_transport::{PacketProperty, PeerSession, ServerEvent};
use std::time::Duration;
use tokio::{net::UdpSocket, time::timeout};

#[tokio::test]
async fn introduction_retries_require_two_distinct_endpoints_and_can_resend() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a, a_peer) = connected_signal_peer(&transport, &mut events).await;
    let (b, b_peer) =
        connected_signal_peer_at(&transport, &mut events, "127.0.0.2:0".parse().unwrap()).await;
    let other = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let token = "retry-test";
    let broker = ready_broker_for(token, a_peer.peer_id(), b_peer.peer_id());
    broker
        .handle_nat_introduction_request(
            &transport,
            other.local_addr().unwrap(),
            other.local_addr().unwrap(),
            token.into(),
        )
        .await;
    {
        let session = broker.sessions.get(token).unwrap();
        assert_eq!(
            session.endpoint_a_external, None,
            "spoofed endpoint claimed a slot"
        );
        assert_eq!(session.endpoint_b_external, None);
    }
    for _ in 0..2 {
        broker
            .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
            .await;
    }
    {
        let session = broker.sessions.get(token).unwrap();
        assert_eq!(session.state, SessionState::ReadyForPunch);
        assert_eq!(session.endpoint_a_external, Some(a_addr));
        assert_eq!(session.endpoint_b_external, None);
    }
    let mut packet = [0; 512];
    assert!(timeout(Duration::from_millis(40), a.recv_from(&mut packet))
        .await
        .is_err());

    broker
        .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
        .await;
    // Each participant must receive the other participant's endpoint, never itself.
    let first_a = receive_introduction(&a, b_addr, token, 32).await;
    let first_b = receive_introduction(&b, a_addr, token, 32).await;
    assert_eq!(
        broker.sessions.get(token).unwrap().state,
        SessionState::Punched
    );

    // A retry still re-sends the correct introduction to recover a lost UDP response.
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    assert_eq!(receive_introduction(&a, b_addr, token, 32).await, first_a);
    assert_eq!(receive_introduction(&b, a_addr, token, 32).await, first_b);

    broker
        .handle_nat_introduction_request(
            &transport,
            other.local_addr().unwrap(),
            other.local_addr().unwrap(),
            token.into(),
        )
        .await;
    assert!(timeout(Duration::from_millis(40), a.recv_from(&mut packet))
        .await
        .is_err());
    assert_eq!(
        broker.sessions.get(token).unwrap().endpoint_b_external,
        Some(b_addr)
    );
    transport.shutdown();
}

#[tokio::test]
async fn introduction_retry_preserves_port_prediction_after_unconfirmed_response() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a, a_peer) = connected_signal_peer(&transport, &mut events).await;
    let (b, b_peer) =
        connected_signal_peer_at(&transport, &mut events, "127.0.0.2:0".parse().unwrap()).await;
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let token = "prediction-retry-test";
    let broker = ready_broker_for(token, a_peer.peer_id(), b_peer.peer_id());
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    broker
        .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
        .await;
    // Discard the first unacknowledged responses, as if lost before either client used them.
    receive_introduction(&a, b_addr, token, 32).await;
    receive_introduction(&b, a_addr, token, 32).await;
    assert_eq!(
        broker.sessions.get(token).unwrap().state,
        SessionState::Punched
    );

    // Either participant's retry must restore the full prediction window for both peers.
    for address in [a_addr, b_addr] {
        broker
            .handle_nat_introduction_request(&transport, address, address, token.into())
            .await;
        receive_introduction(&a, b_addr, token, 32).await;
        receive_introduction(&b, a_addr, token, 32).await;
    }
    transport.shutdown();
}

#[test]
fn prediction_window_preserves_cross_nat_compatibility() {
    let a: SocketAddr = "192.0.2.10:1000".parse().unwrap();
    let b: SocketAddr = "198.51.100.20:2000".parse().unwrap();
    assert_eq!(prediction_count(a, b), 32);
    assert_eq!(prediction_count(a, "192.0.2.10:2000".parse().unwrap()), 0);
    assert!(same_endpoint(
        "127.0.0.1:9000".parse().unwrap(),
        "[::ffff:127.0.0.1]:9000".parse().unwrap()
    ));
}

#[tokio::test]
async fn introduction_burst_is_bounded_per_pair_and_retry_window_reopens() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a, a_peer) = connected_signal_peer(&transport, &mut events).await;
    let (b, b_peer) = connected_signal_peer(&transport, &mut events).await;
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let token = "burst-test";
    let broker = ready_broker_for(token, a_peer.peer_id(), b_peer.peer_id());
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    for _ in 0..INTRODUCTION_BURST + 3 {
        broker
            .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
            .await;
    }
    assert_eq!(
        broker
            .sessions
            .get(token)
            .unwrap()
            .introduction_sends_in_window,
        4
    );
    for _ in 0..INTRODUCTION_BURST {
        receive_introduction(&a, b_addr, token, 0).await;
        receive_introduction(&b, a_addr, token, 0).await;
    }
    let mut packet = [0; 512];
    assert!(timeout(Duration::from_millis(40), a.recv_from(&mut packet))
        .await
        .is_err());

    tokio::time::sleep(INTRODUCTION_WINDOW).await;
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    receive_introduction(&a, b_addr, token, 0).await;
    receive_introduction(&b, a_addr, token, 0).await;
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
    let mut stale = session(peer.peer_id(), disconnected);
    stale.state = SessionState::Punched;
    stale.initiator_link_up = true;
    stale.target_link_up = true;
    broker.sessions.insert("stale".into(), stale);
    broker.track_peer_session(peer.peer_id(), "stale");
    broker.track_peer_session(disconnected, "stale");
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
    assert!(broker.sessions.contains_key("stale"));

    broker
        .maintain_lifecycle(&transport, tokio::time::Instant::now())
        .await;

    assert!(!broker.sessions.contains_key("stale"));
    assert!(!broker.peer_sessions.contains_key(&peer.peer_id()));
    assert!(!broker.peer_sessions.contains_key(&disconnected));
    assert!(!broker.is_offloaded(peer.peer_id(), disconnected));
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
        let mut stale = session(initiator, target);
        stale.state = SessionState::Punched;
        stale.initiator_link_up = true;
        stale.target_link_up = true;
        stale.offload_lease_deadline = Some(tokio::time::Instant::now());
        broker.sessions.insert(token.clone(), stale);
        broker.track_peer_session(initiator, &token);
        broker.track_peer_session(target, &token);
        broker
            .offloaded_pairs
            .insert(pack_pair(initiator, target), ());
    }

    broker
        .maintain_lifecycle(&transport, tokio::time::Instant::now())
        .await;

    assert!(broker.sessions.is_empty());
    assert!(broker.peer_sessions.is_empty());
    assert!(broker.offloaded_pairs.is_empty());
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
    let mut linked = session(a.peer_id(), b.peer_id());
    linked.state = SessionState::Punched;
    linked.endpoint_a_external = Some(a_socket.local_addr().unwrap());
    linked.endpoint_b_external = Some(b_socket.local_addr().unwrap());
    linked.initiator_link_up = true;
    broker.sessions.insert("lease-test".into(), linked);
    broker.track_peer_session(a.peer_id(), "lease-test");
    broker.track_peer_session(b.peer_id(), "lease-test");

    broker
        .handle_link_up(
            &transport,
            b.peer_id(),
            BasisP2PSignalMessage {
                other_player_id: a.peer_id(),
                session_token: "lease-test".into(),
                ephemeral_public_key: None,
            },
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
        .sessions
        .get("lease-test")
        .unwrap()
        .offload_lease_deadline
        .unwrap();
    assert!(transport.peer_addr(a.peer_id()).is_some());
    assert!(transport.peer_addr(b.peer_id()).is_some());
    assert!(broker.is_offloaded(a.peer_id(), b.peer_id()));
    broker
        .maintain_lifecycle(&transport, deadline - Duration::from_nanos(1))
        .await;
    assert!(broker.is_offloaded(a.peer_id(), b.peer_id()));
    assert!(broker.sessions.contains_key("lease-test"));

    broker.maintain_lifecycle(&transport, deadline).await;

    assert!(!broker.is_offloaded(a.peer_id(), b.peer_id()));
    assert!(!broker.sessions.contains_key("lease-test"));
    assert!(!broker.peer_sessions.contains_key(&a.peer_id()));
    assert!(!broker.peer_sessions.contains_key(&b.peer_id()));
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
        let mut linked = session(a.peer_id(), b.peer_id());
        linked.state = SessionState::Punched;
        linked.initiator_link_up = true;
        assert!(broker.claim_session(token, linked, |_| true));
        broker
            .handle_link_up(
                &transport,
                b.peer_id(),
                BasisP2PSignalMessage {
                    other_player_id: a.peer_id(),
                    session_token: token.into(),
                    ephemeral_public_key: None,
                },
            )
            .await;
    }
    let second_deadline = broker
        .sessions
        .get("second-lease")
        .unwrap()
        .offload_lease_deadline
        .expect("every linked session needs its own deadline");
    broker
        .handle_link_up(
            &transport,
            b.peer_id(),
            BasisP2PSignalMessage {
                other_player_id: a.peer_id(),
                session_token: "second-lease".into(),
                ephemeral_public_key: None,
            },
        )
        .await;
    assert_eq!(
        broker
            .sessions
            .get("second-lease")
            .unwrap()
            .offload_lease_deadline,
        Some(second_deadline)
    );

    // Model two links established at different times without a long sleep.
    let first_deadline = second_deadline - Duration::from_secs(1);
    broker
        .sessions
        .get_mut("first-lease")
        .unwrap()
        .offload_lease_deadline = Some(first_deadline);
    broker.maintain_lifecycle(&transport, first_deadline).await;
    assert!(!broker.sessions.contains_key("first-lease"));
    assert!(broker.sessions.contains_key("second-lease"));
    assert!(
        broker.is_offloaded(a.peer_id(), b.peer_id()),
        "another unexpired linked session must retain the pair marker"
    );
    broker.maintain_lifecycle(&transport, second_deadline).await;
    assert!(broker.sessions.is_empty());
    assert!(broker.peer_sessions.is_empty());
    assert!(!broker.is_offloaded(a.peer_id(), b.peer_id()));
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
        let mut linked = session(a.peer_id(), b.peer_id());
        linked.state = SessionState::Punched;
        linked.initiator_link_up = true;
        linked.target_link_up = true;
        linked.offload_lease_deadline = Some(now + OFFLOAD_LEASE);
        assert!(broker.claim_session(token, linked, |_| true));
    }
    assert!(broker.claim_session("pending-link", session(a.peer_id(), b.peer_id()), |_| true));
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
        let session = broker.sessions.get(token).unwrap();
        assert!(!session.initiator_link_up && !session.target_link_up);
        assert_eq!(session.state, SessionState::ReadyForPunch);
        assert!(session.offload_lease_deadline.is_none());
    }
    assert_eq!(
        broker.sessions.get("pending-link").unwrap().state,
        SessionState::Awaiting
    );
    transport.shutdown();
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
            assert!(broker.claim_session(
                &format!("bounded-{index}"),
                session(initiator, target),
                |_| true
            ));
        }
        let (initiator, target) = pair(5000);
        assert!(!broker.claim_session("overflow", session(initiator, target), |_| true));
        assert_eq!(broker.sessions.len(), MAX_SESSIONS_PER_PEER);
        assert!(broker.peer_sessions.get(&5000).is_none());
        let (first_initiator, first_target) = pair(2);
        assert!(broker
            .remove_session_if_authorized("bounded-0", first_initiator, first_target)
            .is_some());
        assert!(broker.claim_session("overflow", session(initiator, target), |_| true));
        assert_eq!(
            broker.peer_sessions.get(&1).unwrap().len(),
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
    broker.sessions.insert("shared".into(), session(1, 2));
    broker.track_peer_session(1, "shared");
    broker.track_peer_session(2, "shared");
    for (sender, other) in [(1, 3), (4, 2), (1, 2)] {
        let signal = encode_signal(channels::P2P_SUB_REQUEST, other, "shared");
        broker
            .handle_signal(&transport, sender, &signal, true, |_| true)
            .await;
        let current = broker.sessions.get("shared").unwrap();
        assert_eq!(current.initiator_peer_id, 1);
        assert_eq!(current.target_peer_id, 2);
        assert!(broker.peer_sessions.get(&1).unwrap().contains("shared"));
        assert!(broker.peer_sessions.get(&2).unwrap().contains("shared"));
        assert!(broker.peer_sessions.get(&3).is_none());
        assert!(broker.peer_sessions.get(&4).is_none());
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
            broker.claim_session("collision", session(initiator, target), |_| true)
        })
    });
    start.wait();
    let winners = claims.map(|claim| claim.join().unwrap());
    assert_eq!(winners.into_iter().filter(|won| *won).count(), 1);
    let winner = broker.sessions.get("collision").unwrap();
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
        let mut existing = session(1, 2);
        existing.state = SessionState::Punched;
        existing.endpoint_a_external = Some("127.0.0.1:1001".parse().unwrap());
        existing.initiator_link_up = true;
        broker.sessions.insert("token".into(), existing.clone());
        broker.track_peer_session(1, "token");
        broker.track_peer_session(2, "token");
        broker.offloaded_pairs.insert(pack_pair(1, 2), ());
        for (sender, other) in [(9, 2), (1, 9)] {
            let signal = encode_signal(sub, other, "token");
            broker
                .handle_signal(&transport, sender, &signal, true, |_| true)
                .await;
            let current = broker.sessions.get("token").unwrap();
            assert_eq!(current.initiator_peer_id, 1);
            assert_eq!(current.target_peer_id, 2);
            assert_eq!(current.state, existing.state);
            assert_eq!(current.endpoint_a_external, existing.endpoint_a_external);
            assert_eq!(current.initiator_link_up, existing.initiator_link_up);
            assert!(broker.peer_sessions.get(&1).unwrap().contains("token"));
            assert!(broker.peer_sessions.get(&2).unwrap().contains("token"));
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
                runtime.block_on(broker.handle_request(
                    &transport,
                    1,
                    BasisP2PSignalMessage {
                        other_player_id: 2,
                        session_token: "reuse".into(),
                        ephemeral_public_key: None,
                    },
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
                    let _ = broker.remove_session_if_authorized("reuse", 1, 2);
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
        broker.sessions.clear();
        broker.peer_sessions.clear();
        broker.sessions.insert("reuse".into(), session(1, 2));
        broker.track_peer_session(1, "reuse");
        broker.track_peer_session(2, "reuse");
        phase.wait();
        phase.wait();
        let live = broker.sessions.contains_key("reuse");
        let tracked_a = broker
            .peer_sessions
            .get(&1)
            .is_some_and(|tokens| tokens.contains("reuse"));
        let tracked_b = broker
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
        broker.sessions.insert("token".into(), session(1, 2));
        broker.track_peer_session(1, "token");
        broker.track_peer_session(2, "token");
        let signal = encode_signal(sub, 2, "token");
        broker
            .handle_signal(&transport, 1, &signal, true, |_| true)
            .await;
        assert!(!broker.sessions.contains_key("token"));
        assert!(!broker
            .peer_sessions
            .get(&1)
            .is_some_and(|s| s.contains("token")));
        assert!(!broker
            .peer_sessions
            .get(&2)
            .is_some_and(|s| s.contains("token")));
    }
    let broker = P2pBroker::default();
    let mut current = session(1, 2);
    current.state = SessionState::Punched;
    current.initiator_link_up = true;
    current.target_link_up = true;
    broker.sessions.insert("token".into(), current);
    broker.track_peer_session(1, "token");
    broker.track_peer_session(2, "token");
    broker.offloaded_pairs.insert(pack_pair(1, 2), ());
    let signal = encode_signal(channels::P2P_SUB_LINK_LOST, 2, "token");
    broker
        .handle_signal(&transport, 1, &signal, true, |_| true)
        .await;
    let current = broker.sessions.get("token").unwrap();
    assert_eq!(current.state, SessionState::ReadyForPunch);
    assert!(!current.initiator_link_up && !current.target_link_up);
    assert!(!broker.is_offloaded(1, 2));
    drop(current);
    broker.remove_peer(&transport, 1).await;
    assert!(!broker.sessions.contains_key("token"));
    assert!(!broker
        .peer_sessions
        .get(&2)
        .is_some_and(|s| s.contains("token")));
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
        .handle_request(
            &transport,
            1,
            BasisP2PSignalMessage {
                other_player_id: 2,
                session_token: "disconnect-race".into(),
                ephemeral_public_key: None,
            },
            |peer| {
                peer != 2 || target_checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            },
        )
        .await;
    // The target disconnects after the optimistic lookup, before admission.
    let claimed = broker.sessions.contains_key("disconnect-race");
    transport.shutdown();
    assert!(
        !claimed,
        "a stale authentication result must not admit a new session"
    );
    assert!(broker.peer_sessions.is_empty());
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
            broker.claim_session("routing", session(a.peer_id(), b.peer_id()), |_| true);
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

async fn connected_signal_peer(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<ServerEvent>,
) -> (UdpSocket, PeerSession) {
    connected_signal_peer_at(transport, events, "127.0.0.1:0".parse().unwrap()).await
}

async fn connected_signal_peer_at(
    transport: &TransportHandle,
    events: &mut tokio::sync::mpsc::Receiver<ServerEvent>,
    bind: SocketAddr,
) -> (UdpSocket, PeerSession) {
    let socket = UdpSocket::bind(bind).await.unwrap();
    let mut request = NetWriter::new();
    request.put_u8(PacketProperty::ConnectRequest as u8);
    request.put_i32(basis_protocol::version::LITENETLIB_PROTOCOL_ID);
    request.put_i64(123);
    request.put_i32(0);
    request.put_u8(16);
    request.put_bytes(&[0; 16]);
    socket
        .send_to(request.as_slice(), transport.local_addr().unwrap())
        .await
        .unwrap();
    let request = timeout(Duration::from_secs(2), async {
        loop {
            if let ServerEvent::ConnectionRequest(request) = events.recv().await.unwrap() {
                break request;
            }
        }
    })
    .await
    .unwrap();
    let peer = transport.accept_session(&request).await.unwrap();
    let mut packet = [0; 1024];
    timeout(Duration::from_secs(2), socket.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        PacketProperty::from_byte(packet[0]),
        Some(PacketProperty::ConnectAccept)
    );
    (socket, peer)
}

async fn assert_no_signal_queued(transport: &TransportHandle, peer: &PeerSession) {
    timeout(Duration::from_secs(2), async {
        // reliable_idle takes the send-turn lock, so dispatch cannot hide
        // a packet while moving it between queued and pending state.
        while !transport.reliable_idle(peer) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unexpected reliable signal queued for peer");
}

async fn receive_signal(socket: &UdpSocket) -> Vec<u8> {
    timeout(Duration::from_secs(2), async {
        let mut packet = [0; 2048];
        loop {
            let (len, _) = socket.recv_from(&mut packet).await.unwrap();
            let mut frame = &packet[..len];
            if PacketProperty::from_byte(frame[0]) == Some(PacketProperty::Merged) {
                let mut reader = NetReader::new(&frame[1..]);
                let size = reader.get_u16().unwrap() as usize;
                frame = reader.get_bytes(size).unwrap();
            }
            if frame.len() >= 4
                && PacketProperty::from_byte(frame[0]) == Some(PacketProperty::Channeled)
            {
                assert_eq!(
                    frame[3],
                    DeliveryMethod::channel_id(channels::P2P, DeliveryMethod::ReliableOrdered)
                );
                return frame[4..].to_vec();
            }
        }
    })
    .await
    .expect("registered counterpart did not receive its P2P signal")
}

fn session(initiator_peer_id: PeerId, target_peer_id: PeerId) -> P2pSession {
    P2pSession {
        initiator_peer_id,
        target_peer_id,
        state: SessionState::Awaiting,
        endpoint_a_internal: None,
        endpoint_a_external: None,
        endpoint_b_internal: None,
        endpoint_b_external: None,
        initiator_link_up: false,
        target_link_up: false,
        introduction_window_started: Instant::now(),
        introduction_sends_in_window: 0,
        offload_lease_deadline: None,
    }
}

fn encode_signal(sub: u8, other_player_id: PeerId, token: &str) -> Vec<u8> {
    let mut writer = NetWriter::new();
    writer.put_u8(sub);
    BasisP2PSignalMessage {
        other_player_id,
        session_token: token.into(),
        ephemeral_public_key: None,
    }
    .serialize(&mut writer)
    .unwrap();
    writer.as_slice().to_vec()
}

fn ready_broker_for(token: &str, initiator: PeerId, target: PeerId) -> P2pBroker {
    let broker = P2pBroker::default();
    broker.sessions.insert(
        token.into(),
        P2pSession {
            initiator_peer_id: initiator,
            target_peer_id: target,
            state: SessionState::ReadyForPunch,
            endpoint_a_internal: None,
            endpoint_a_external: None,
            endpoint_b_internal: None,
            endpoint_b_external: None,
            initiator_link_up: false,
            target_link_up: false,
            introduction_window_started: Instant::now(),
            introduction_sends_in_window: 0,
            offload_lease_deadline: None,
        },
    );
    broker
}

async fn receive_introduction(
    socket: &UdpSocket,
    other: SocketAddr,
    token: &str,
    prediction_count: u8,
) -> Vec<u8> {
    let mut packet = [0; 512];
    let (len, _) = timeout(Duration::from_secs(2), socket.recv_from(&mut packet))
        .await
        .expect("NAT introduction not sent")
        .unwrap();
    assert_eq!(packet[0], basis_transport::PacketProperty::NatMessage as u8);
    let mut reader = NetReader::new(&packet[9..len]);
    for _ in 0..2 {
        let address_family = reader.get_u8().unwrap();
        let expected_family = if other.is_ipv4() { 0 } else { 1 };
        assert_eq!(address_family, expected_family);
        let expected_ip = match other.ip() {
            std::net::IpAddr::V4(ip) => ip.octets().to_vec(),
            std::net::IpAddr::V6(ip) => ip.octets().to_vec(),
        };
        assert_eq!(reader.get_bytes(expected_ip.len()).unwrap(), expected_ip);
        assert_eq!(reader.get_u16().unwrap(), other.port());
    }
    assert_eq!(reader.get_string().unwrap(), token);
    assert_eq!(reader.get_u8().unwrap(), prediction_count);
    packet[..len].to_vec()
}
