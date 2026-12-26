use super::{
    registry_subscribe_event, replace_leave_worker, wait_for_disconnect_cleanups,
    wait_for_peer_id_recycle,
};
use crate::{
    request_disconnect,
    test_support::{client_did, session_for_uuid, test_server, Client},
};
use basis_protocol::{
    channels,
    did::DidResponse,
    io::{NetReader, NetWriter},
    messages::{BasisDeserialize, BasisMessageSubscribe, BasisSerialize},
};
use basis_transport::{DeliveryMethod, DisconnectReason, PacketProperty, ServerEvent};
use bytes::Bytes;
use ed25519_dalek::{Signer, SigningKey};
use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, Semaphore};

fn empty_lifecycle_receivers() -> basis_transport::LifecycleEventReceivers {
    let (_, connections) = mpsc::channel(1);
    let (_, disconnects) = mpsc::channel(1);
    basis_transport::LifecycleEventReceivers {
        connections,
        disconnects,
    }
}

#[tokio::test]
async fn saturated_ordered_lane_does_not_block_other_control_or_disconnects() {
    let (state, shutdown, _) = test_server(false).await;
    let _saturated = Client::connect(&state, "saturated-control").await;
    let _other = Client::connect(&state, "independent-control").await;
    let mut leaving = Client::connect(&state, "independent-disconnect").await;
    let (a, a_session) = session_for_uuid(&state, "saturated-control");
    let (b, b_session) = session_for_uuid(&state, "independent-control");
    let (c, c_session) = session_for_uuid(&state, "independent-disconnect");
    let release = Arc::new(tokio::sync::Notify::new());
    let a_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (progress, mut observed) = mpsc::unbounded_channel();
    let (events, receiver) = mpsc::channel(8);
    let (ordered, ordered_receiver) = mpsc::channel(crate::MAX_PENDING_ORDERED_EVENTS);
    let (_critical, critical_receiver) = mpsc::channel(crate::MAX_CRITICAL_ORDERED_EVENTS);
    let (stop, stopping) = oneshot::channel();
    let handler_release = release.clone();
    let handler_calls = a_calls.clone();
    // Exercise the production event receiver/scheduler with real connected sessions.
    // Only the handler is injected, so the first session can be paused deterministically.
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        receiver,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let calls = handler_calls.clone();
            let progress = progress.clone();
            async move {
                match &event {
                    ServerEvent::Message { peer, session, .. }
                        if *peer == a && calls.fetch_add(1, Ordering::Relaxed) == 0 =>
                    {
                        let _lease = session.try_read_lease().expect("first handler is live");
                        progress.send("blocked").unwrap();
                        release.notified().await;
                        return Ok(());
                    }
                    ServerEvent::PeerDisconnected { peer, session, .. } if *peer == c => {
                        // This supplied lifecycle event initiates actual transport retirement
                        // and deferred core cleanup, as an internal disconnect request does.
                        request_disconnect(&state, session, "independent disconnect").await?;
                        progress.send("disconnect").unwrap();
                        return Ok(());
                    }
                    _ => {}
                }
                let other_control =
                    matches!(&event, ServerEvent::Message { peer, .. } if *peer == b);
                crate::handle_event(&state, event).await?;
                if other_control {
                    progress.send("control").unwrap();
                }
                Ok(())
            }
        },
    ));
    ordered
        .send(registry_subscribe_event(a, a_session.clone()).into())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), observed.recv())
            .await
            .unwrap(),
        Some("blocked")
    );
    // Keep this injected lane within the same 128-event admission bound as transport.
    // Pre-ACK overload and retry behavior are covered at the transport boundary.
    for _ in 0..crate::MAX_PENDING_ORDERED_PER_LANE - 1 {
        ordered
            .send(registry_subscribe_event(a, a_session.clone()).into())
            .await
            .unwrap();
    }
    ordered
        .send(registry_subscribe_event(b, b_session.clone()).into())
        .await
        .unwrap();
    events
        .send(ServerEvent::PeerDisconnected {
            peer: c,
            session: c_session,
            reason: DisconnectReason::Remote,
        })
        .await
        .unwrap();
    let mut signals = Vec::new();
    for _ in 0..2 {
        signals.push(
            tokio::time::timeout(Duration::from_secs(3), observed.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    signals.sort_unstable();
    assert_eq!(signals, ["control", "disconnect"]);
    assert!(state.message_subscriptions.contains_key(&b));
    assert!(state.transport.is_current_session(&a_session));
    assert_eq!(a_calls.load(Ordering::Relaxed), 1);
    // A's first handler remains blocked while B and C progress independently.
    assert!(state.authenticated_peers.contains_key(&a));
    leaving.receive_disconnect().await;
    release.notify_one();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    assert!(state.transport.is_current_session(&a_session));
    assert_eq!(
        a_calls.load(Ordering::Relaxed),
        crate::MAX_PENDING_ORDERED_PER_LANE
    );
    assert!(!state.authenticated_peers.contains_key(&c));
    assert!(state.transport.is_current_session(&b_session));
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn signed_identity_uses_reserved_workers_when_ordinary_workers_are_full() {
    let (state, shutdown, _) = test_server(false).await;
    state.config.write().use_auth_identity = true;
    let key = SigningKey::from_bytes(&[117; 32]);
    let did = client_did(&key);
    let mut client = Client::connect_pending(&state, &did).await;
    let challenge = client.receive_identity_challenge().await;
    let (peer, pending) = state
        .pending_identity
        .iter()
        .next()
        .map(|entry| (*entry.key(), entry.value().session.clone()))
        .expect("identity challenge reserves a pending session");

    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let (events, event_receiver) = mpsc::channel(worker_limit);
    let (_ordered, ordered_receiver) = mpsc::channel(crate::MAX_PENDING_ORDERED_EVENTS);
    let (_critical, critical_receiver) = mpsc::channel(crate::MAX_CRITICAL_ORDERED_EVENTS);
    let (stop, stopping) = oneshot::channel();
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        event_receiver,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let started = started_tx.clone();
            async move {
                match event {
                    ServerEvent::NetworkError(_) => {
                        started.send(()).unwrap();
                        release.notified().await;
                        Ok(())
                    }
                    event => crate::handle_event(&state, event).await,
                }
            }
        },
    ));

    for _ in 0..worker_limit {
        events
            .send(ServerEvent::NetworkError("hold ordinary worker".into()))
            .await
            .unwrap();
    }
    for _ in 0..worker_limit {
        tokio::time::timeout(Duration::from_secs(3), started_rx.recv())
            .await
            .expect("ordinary handler started")
            .expect("ordinary worker signal");
    }
    // Queue ordinary ordered work behind the exhausted worker pool. Identity ingress
    // must still reach its reserved handler while this lane waits.
    let mut queued_ordinary = NetWriter::new();
    queued_ordinary.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
    BasisMessageSubscribe { ids: vec![42] }
        .serialize(&mut queued_ordinary)
        .unwrap();
    _ordered
        .send(
            ServerEvent::Message {
                peer,
                session: pending.clone(),
                channel: channels::REGISTRY_CONTROL,
                delivery: DeliveryMethod::ReliableOrdered,
                payload: Bytes::from(queued_ordinary.as_slice().to_vec()),
            }
            .into(),
        )
        .await
        .unwrap();

    let mut payload = NetWriter::new();
    DidResponse {
        signature: key.sign(&challenge).to_bytes().to_vec(),
        fragment: "N/A".to_owned(),
    }
    .serialize(&mut payload)
    .unwrap();
    let critical = _critical;
    critical
        .send(
            ServerEvent::Message {
                peer,
                session: pending,
                channel: channels::AUTH_IDENTITY,
                delivery: DeliveryMethod::ReliableOrdered,
                payload: Bytes::from(payload.as_slice().to_vec()),
            }
            .into(),
        )
        .await
        .unwrap();

    client
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    assert!(state.authenticated_peers.contains_key(&peer));
    assert!(!state.pending_identity.contains_key(&peer));

    release.notify_waiters();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn replacement_session_releases_old_ordered_admissions_before_new_lane_progress() {
    let (mut state, shutdown, _) = test_server(false).await;
    let (transport, legacy_events) =
        basis_transport::TransportHandle::bind_with_statistics_options(
            std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
            true,
            true,
        )
        .await
        .unwrap();
    let (mut ordered_events, _critical_events) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: 3,
            critical_capacity: 1,
            per_lane: 3,
            per_peer: 3,
            critical_per_lane: 1,
            critical_per_peer: 1,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    let mut lifecycle_events = transport.enable_lifecycle_event_queues(16, 16).unwrap();
    state.transport = transport.clone();
    replace_leave_worker(&state).await;

    // Run only connection admission. Ordered envelopes below stay in the explicit
    // lane queues, modeling the dispatcher with no ordinary worker slots available.
    let lifecycle_state = state.clone();
    let (stop_connections, mut stopping_connections) = oneshot::channel();
    let connection_dispatcher = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stopping_connections => break,
                event = lifecycle_events.connections.recv() => match event {
                    Some(event) => crate::handle_event(&lifecycle_state, event).await.unwrap(),
                    None => break,
                }
            }
        }
    });

    // Hold every ordinary permit while accepted OrderedEvents are staged in the
    // production handler queue without starting a lane head.
    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let ordinary_workers = Arc::new(Semaphore::new(worker_limit));
    let mut held_workers = Vec::with_capacity(worker_limit);
    for _ in 0..worker_limit {
        held_workers.push(ordinary_workers.clone().acquire_owned().await.unwrap());
    }
    assert_eq!(ordinary_workers.available_permits(), 0);

    let mut old_client = Client::connect(&state, "ordered-admission-old").await;
    let (peer, old_session) = session_for_uuid(&state, "ordered-admission-old");
    let base = (peer, channels::REGISTRY_CONTROL);
    let mut ordered_queue = crate::OrderedHandlerQueue::<basis_transport::OrderedEvent>::default();
    let mut critical_queue = crate::OrderedHandlerQueue::<basis_transport::OrderedEvent>::default();
    let mut ordered_sessions = HashMap::new();
    let mut next_generation = 1;
    let old_generation = crate::ordered_lane_generation(
        base,
        &old_session,
        &mut next_generation,
        &mut ordered_sessions,
        &mut ordered_queue,
        &mut critical_queue,
    );
    let old_key = (peer, channels::REGISTRY_CONTROL, old_generation);

    for sequence in 0..2u8 {
        old_client
            .send(channels::REGISTRY_CONTROL, &[sequence], true)
            .await;
        let envelope = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
            .await
            .expect("old ordered message admitted before ACK")
            .expect("ordered ingress remains open");
        assert!(envelope.admission.is_some());
        assert!(matches!(
            &envelope.event,
            ServerEvent::Message { peer: event_peer, session, .. }
                if *event_peer == peer && session.same_connection(&old_session)
        ));
        ordered_queue.enqueue(old_key, envelope);
    }
    assert_eq!(ordered_queue.pending(), 2);

    assert!(transport
        .disconnect_session(&old_session, "replace ordered lane")
        .await
        .unwrap());
    old_session.wait_for_read_leases().await;
    crate::handle_disconnect(&state, &old_session, DisconnectReason::Remote).await;
    assert!(!state.authenticated_peers.contains_key(&peer));
    wait_for_peer_id_recycle(&state, peer).await;

    let mut new_client = Client::connect(&state, "ordered-admission-new").await;
    let (new_peer, new_session) = session_for_uuid(&state, "ordered-admission-new");
    assert_eq!(new_peer, peer, "the old peer ID is now reusable");

    // One spare global admission carries the replacement head. The helper must
    // discard the retired generation, releasing both old transport permits.
    new_client
        .send(channels::REGISTRY_CONTROL, &[0], true)
        .await;
    let first_new = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
        .await
        .expect("replacement lane head gets the remaining global permit")
        .expect("ordered ingress remains open");
    assert!(first_new.admission.is_some());
    let new_generation = crate::ordered_lane_generation(
        base,
        &new_session,
        &mut next_generation,
        &mut ordered_sessions,
        &mut ordered_queue,
        &mut critical_queue,
    );
    assert_ne!(new_generation, old_generation);
    let new_key = (new_peer, channels::REGISTRY_CONTROL, new_generation);
    assert!(!ordered_queue.contains(old_key));
    assert_eq!(ordered_queue.pending(), 0);
    assert!(ordered_sessions
        .get(&base)
        .is_some_and(
            |(session, generation)| session.same_connection(&new_session)
                && *generation == new_generation
        ));
    ordered_queue.enqueue(new_key, first_new);

    // If the old generation still held its two ACKed admissions, these two packets
    // would remain unacknowledged at the transport's three-event global limit.
    for sequence in 1..3u8 {
        new_client
            .send(channels::REGISTRY_CONTROL, &[sequence], true)
            .await;
        let envelope = tokio::time::timeout(Duration::from_secs(3), ordered_events.recv())
            .await
            .expect("replacement lane progresses after retired permits release")
            .expect("ordered ingress remains open");
        assert!(envelope.admission.is_some());
        assert!(matches!(
            &envelope.event,
            ServerEvent::Message { peer: event_peer, session, .. }
                if *event_peer == new_peer && session.same_connection(&new_session)
        ));
        ordered_queue.enqueue(new_key, envelope);
    }
    assert_eq!(ordered_queue.pending(), 3);
    assert_eq!(critical_queue.pending(), 0);

    drop(held_workers);
    drop(ordered_queue);
    let _ = stop_connections.send(());
    tokio::time::timeout(Duration::from_secs(3), connection_dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    drop((legacy_events, old_client, new_client));
}

#[tokio::test]
async fn ordered_udp_burst_backpressures_and_retries_in_fifo_order() {
    let (mut state, shutdown, _) = test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_receiver, critical_receiver) = transport
        .enable_ordered_admission(basis_transport::OrderedAdmissionConfig {
            regular_capacity: crate::MAX_PENDING_ORDERED_EVENTS,
            critical_capacity: crate::MAX_CRITICAL_ORDERED_EVENTS,
            per_lane: crate::MAX_PENDING_ORDERED_PER_LANE,
            per_peer: crate::MAX_PENDING_ORDERED_PER_PEER,
            critical_per_lane: 2,
            critical_per_peer: 2,
            critical_channel: channels::AUTH_IDENTITY,
        })
        .unwrap();
    state.transport = transport.clone();

    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_receiver,
        critical_receiver,
        empty_lifecycle_receivers(),
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let blocked = blocked_tx.clone();
            let seen = seen_tx.clone();
            async move {
                if let ServerEvent::Message {
                    channel: channels::REGISTRY_CONTROL,
                    payload,
                    ..
                } = &event
                {
                    let mut reader = NetReader::new(payload);
                    assert_eq!(reader.get_u8().unwrap(), channels::REGISTRY_SUB_SUBSCRIBE);
                    let subscription = BasisMessageSubscribe::deserialize(&mut reader).unwrap();
                    let id = subscription.ids[0];
                    if id == 0 {
                        let _ = blocked.send(());
                        release.notified().await;
                    }
                    seen.send(id).unwrap();
                }
                crate::handle_event(&state, event).await
            }
        },
    ));
    let client = Client::connect(&state, "ordered-retry-burst").await;
    let (peer, session) = session_for_uuid(&state, "ordered-retry-burst");

    const BURST: u16 = 400;
    let mut packets = Vec::with_capacity(BURST as usize);
    for sequence in 0..BURST {
        let mut payload = NetWriter::new();
        payload.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe {
            ids: vec![sequence],
        }
        .serialize(&mut payload)
        .unwrap();
        let mut packet = NetWriter::new();
        packet.put_u8(PacketProperty::Channeled as u8);
        packet.put_u16(sequence);
        packet.put_u8(DeliveryMethod::channel_id(
            channels::REGISTRY_CONTROL,
            DeliveryMethod::ReliableOrdered,
        ));
        packet.put_bytes(payload.as_slice());
        packets.push(packet.as_slice().to_vec());
    }
    for packet in &packets {
        client.socket.send(packet).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
        .await
        .expect("first registry handler blocks");
    // Let the receiver reach its bounded outstanding quota before releasing the head.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(state.transport.is_current_session(&session));
    release.notify_one();

    let mut seen = Vec::with_capacity(BURST as usize);
    if let Some(id) = seen_rx.recv().await {
        seen.push(id);
    }
    for _ in 0..8 {
        for packet in &packets {
            client.socket.send(packet).await.unwrap();
        }
        while seen.len() < BURST as usize {
            match tokio::time::timeout(Duration::from_millis(30), seen_rx.recv()).await {
                Ok(Some(id)) => seen.push(id),
                _ => break,
            }
        }
        if seen.len() == BURST as usize {
            break;
        }
    }
    while seen.len() < BURST as usize {
        seen.push(
            tokio::time::timeout(Duration::from_secs(3), seen_rx.recv())
                .await
                .expect("retransmitted reliable ordered packet is dispatched")
                .expect("handler remains connected"),
        );
    }
    assert_eq!(seen, (0..BURST).collect::<Vec<_>>());
    assert!(state.transport.is_current_session(&session));
    assert!(state
        .message_subscriptions
        .get(&peer)
        .unwrap()
        .contains(&(BURST - 1)));

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
