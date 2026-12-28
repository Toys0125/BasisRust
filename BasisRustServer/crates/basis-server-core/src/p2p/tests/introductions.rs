use super::*;
use crate::p2p::nat::{prediction_count, same_endpoint, INTRODUCTION_BURST, INTRODUCTION_WINDOW};

#[tokio::test]
async fn only_the_registered_target_can_accept_and_enable_nat() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let broker = P2pBroker::default();
    let token = "accept";
    let (a_id, b_id) = (a.peer_id(), b.peer_id());
    assert!(broker.claim_for_test(token, P2pSession::new(a_id, b_id)));
    for (sender, other) in [(a_id, b_id), (b_id, PeerId::MAX), (PeerId::MAX, a_id)] {
        broker
            .handle_signal(
                &transport,
                sender,
                &encode_signal(channels::P2P_SUB_ACCEPT, other, token),
                true,
                |_| true,
            )
            .await;
    }
    let b_addr = b_socket.local_addr().unwrap();
    broker
        .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
        .await;
    let pending = broker.snapshot(token);
    assert_eq!(pending.state, SessionState::Awaiting);
    assert!(pending.target_endpoint.is_none());
    assert_no_signal_queued(&transport, &a).await;
    assert_no_signal_queued(&transport, &b).await;

    let key = Some([7; 32]);
    let accept = encode_signal_with_key(channels::P2P_SUB_ACCEPT, a_id, token, key);
    broker
        .handle_signal(&transport, b_id, &accept, true, |_| true)
        .await;
    assert_eq!(
        receive_signal(&a_socket).await,
        encode_signal_with_key(channels::P2P_SUB_ACCEPT, b_id, token, key)
    );
    broker
        .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
        .await;
    let accepted = broker.snapshot(token);
    assert_eq!(accepted.state, SessionState::ReadyForPunch);
    assert_eq!(accepted.target_endpoint.unwrap().external, b_addr);
    assert!(accepted.initiator_endpoint.is_none());
    transport.shutdown();
}

#[tokio::test]
async fn queued_accept_and_nat_cannot_mutate_a_reassigned_token() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (_a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let (_c_socket, c) = connected_signal_peer(&transport, &mut events).await;
    let token = "reassigned";
    let broker = ready_broker_for(token, a.peer_id(), b.peer_id());
    let b_addr = b_socket.local_addr().unwrap();
    let runtime = tokio::runtime::Handle::current();
    let start = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        let mut table = broker.table.lock();
        scope.spawn(|| {
            let accept = encode_signal(channels::P2P_SUB_ACCEPT, a.peer_id(), token);
            start.wait();
            runtime
                .block_on(broker.handle_signal(&transport, b.peer_id(), &accept, true, |_| true));
        });
        scope.spawn(|| {
            start.wait();
            runtime.block_on(broker.handle_nat_introduction_request(
                &transport,
                b_addr,
                b_addr,
                token.into(),
            ));
        });
        start.wait();
        assert!(table
            .remove_authorized(token, a.peer_id(), b.peer_id(), &broker.offloaded_pairs)
            .is_some());
        assert!(table.claim(token, P2pSession::new(a.peer_id(), c.peer_id()), |_| true));
        drop(table);
    });
    let replacement = broker.snapshot(token);
    assert_eq!(replacement.state, SessionState::Awaiting);
    assert!(replacement.initiator_endpoint.is_none() && replacement.target_endpoint.is_none());
    assert!(!broker.table.lock().peer_sessions.contains_key(&b.peer_id()));
    assert_no_signal_queued(&transport, &a).await;
    assert_no_signal_queued(&transport, &c).await;
    transport.shutdown();
}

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
        let session = broker.snapshot(token);
        assert_eq!(
            session.initiator_endpoint.map(|endpoint| endpoint.external),
            None,
            "spoofed endpoint claimed a slot"
        );
        assert_eq!(
            session.target_endpoint.map(|endpoint| endpoint.external),
            None
        );
    }
    for _ in 0..2 {
        broker
            .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
            .await;
    }
    {
        let session = broker.snapshot(token);
        assert_eq!(session.state, SessionState::ReadyForPunch);
        assert_eq!(
            session.initiator_endpoint.map(|endpoint| endpoint.external),
            Some(a_addr)
        );
        assert_eq!(
            session.target_endpoint.map(|endpoint| endpoint.external),
            None
        );
    }
    assert_no_introduction(&a).await;

    broker
        .handle_nat_introduction_request(&transport, b_addr, b_addr, token.into())
        .await;
    // Each participant must receive the other participant's endpoint, never itself.
    let first_a = receive_introduction(&a, b_addr, token, 32).await;
    let first_b = receive_introduction(&b, a_addr, token, 32).await;
    assert_eq!(broker.snapshot(token).state, SessionState::Punched);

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
    assert_no_introduction(&a).await;
    assert_eq!(
        broker
            .snapshot(token)
            .target_endpoint
            .map(|endpoint| endpoint.external),
        Some(b_addr)
    );
    transport.shutdown();
}

#[tokio::test]
async fn mapped_address_retry_cannot_occupy_the_other_participants_nat_slot() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let a_addr = a_socket.local_addr().unwrap();
    let b_addr = b_socket.local_addr().unwrap();
    let mapped = SocketAddr::new(
        std::net::Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(),
        b_addr.port(),
    );
    let token = "mapped-retry";
    let broker = ready_broker_for(token, a.peer_id(), b.peer_id());
    // The target can arrive first, including a retry using the mapped form.
    for remote in [b_addr, mapped] {
        broker
            .handle_nat_introduction_request(&transport, b_addr, remote, token.into())
            .await;
    }
    assert_eq!(broker.snapshot(token).state, SessionState::ReadyForPunch);
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    receive_introduction(&a_socket, b_addr, token, 0).await;
    receive_introduction(&b_socket, a_addr, token, 0).await;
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
    assert_eq!(broker.snapshot(token).state, SessionState::Punched);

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
    assert_eq!(broker.snapshot(token).introduction_sends_in_window, 4);
    for _ in 0..INTRODUCTION_BURST {
        receive_introduction(&a, b_addr, token, 0).await;
        receive_introduction(&b, a_addr, token, 0).await;
    }
    assert_no_introduction(&a).await;

    tokio::time::sleep(INTRODUCTION_WINDOW).await;
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    receive_introduction(&a, b_addr, token, 0).await;
    receive_introduction(&b, a_addr, token, 0).await;
    transport.shutdown();
}

#[tokio::test]
async fn a_new_transport_endpoint_cannot_replace_a_recorded_nat_participant() {
    let (transport, mut events) = TransportHandle::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let (a_socket, a) = connected_signal_peer(&transport, &mut events).await;
    let (_b_socket, b) = connected_signal_peer(&transport, &mut events).await;
    let token = "stale-endpoint";
    let a_addr = a_socket.local_addr().unwrap();
    let previous = "192.0.2.1:9000".parse().unwrap();
    let mut session = P2pSession::new(a.peer_id(), b.peer_id());
    session.state = SessionState::ReadyForPunch;
    session.initiator_endpoint = Some(NatEndpoint {
        internal: previous,
        external: previous,
    });
    let broker = P2pBroker::default();
    assert!(broker.claim_for_test(token, session));
    broker
        .handle_nat_introduction_request(&transport, a_addr, a_addr, token.into())
        .await;
    let session = broker.snapshot(token);
    assert_eq!(session.initiator_endpoint.unwrap().external, previous);
    assert!(session.target_endpoint.is_none());
    transport.shutdown();
}

// These peers stay connected during the retry window. MTU discovery and
// keepalives can reach the same socket before a NAT message on a busy runner.
async fn next_introduction(socket: &UdpSocket) -> Vec<u8> {
    use basis_transport::wire::{validate_mtu_probe, LITENETLIB_MAX_MTU};

    let mut packet = [0; LITENETLIB_MAX_MTU];
    loop {
        let len = socket.recv(&mut packet).await.unwrap();
        let frame = &packet[..len];
        if validate_mtu_probe(frame, 0)
            || matches!(frame, [tag, _, _] if *tag == PacketProperty::Ping as u8)
        {
            continue;
        }
        assert_eq!(frame.first(), Some(&(PacketProperty::NatMessage as u8)));
        return frame.to_vec();
    }
}

async fn assert_no_introduction(socket: &UdpSocket) {
    assert!(
        timeout(Duration::from_millis(40), next_introduction(socket))
            .await
            .is_err()
    );
}

async fn receive_introduction(
    socket: &UdpSocket,
    other: SocketAddr,
    token: &str,
    prediction_count: u8,
) -> Vec<u8> {
    let packet = timeout(Duration::from_secs(2), next_introduction(socket))
        .await
        .expect("NAT introduction not sent");
    let mut reader = NetReader::new(&packet[9..]);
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
    packet
}
