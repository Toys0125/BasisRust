use super::{
    receive_leave_for, replace_leave_worker, wait_for_disconnect_cleanups, wait_for_peer_id_recycle,
};
use crate::test_support::{session_for_uuid, test_server, Client};
use basis_protocol::channels;
use basis_transport::ServerEvent;
use parking_lot::Mutex;
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

#[tokio::test]
async fn saturated_ordinary_handlers_do_not_block_transport_lifecycle_cleanup() {
    let (mut state, shutdown, _) = test_server(false).await;
    let (transport, transport_events) =
        basis_transport::TransportHandle::bind_with_statistics_options(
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
    let lifecycle_receivers = transport.enable_lifecycle_event_queues(256, 256).unwrap();
    state.transport = transport.clone();

    let worker_limit = std::thread::available_parallelism()
        .map(|count| (count.get() * 4).clamp(8, 256))
        .unwrap_or(32);
    let (events, event_receiver) = mpsc::channel(worker_limit);
    let (stop, stopping) = oneshot::channel();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (disconnected_tx, mut disconnected_rx) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        event_receiver,
        ordered_receiver,
        critical_receiver,
        lifecycle_receivers,
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let blocked = blocked_tx.clone();
            let disconnected = disconnected_tx.clone();
            async move {
                if matches!(&event, ServerEvent::NetworkError(_)) {
                    blocked.send(()).unwrap();
                    release.notified().await;
                    return Ok(());
                }
                let was_disconnect = matches!(&event, ServerEvent::PeerDisconnected { .. });
                crate::handle_event(&state, event).await?;
                if was_disconnect {
                    disconnected.send(()).unwrap();
                }
                Ok(())
            }
        },
    ));

    // ConnectionRequest carries ReadyMessage on the lifecycle queue, so the real UDP
    // handshake can finish even after every ordinary handler slot is held below.
    let mut client = Client::connect(&state, "lifecycle-under-load").await;
    let (peer, session) = session_for_uuid(&state, "lifecycle-under-load");
    state
        .ownership
        .switch_ownership("lifecycle-cleanup-object", peer);
    assert!(state
        .ownership
        .all()
        .iter()
        .any(|item| item.player_id == peer));

    for _ in 0..worker_limit {
        events
            .send(ServerEvent::NetworkError("hold ordinary handler".into()))
            .await
            .unwrap();
    }
    for _ in 0..worker_limit {
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("ordinary handler started")
            .expect("ordinary handler signal");
    }

    let _late_client = Client::connect(&state, "lifecycle-connected-under-load").await;
    let (late_peer, _) = session_for_uuid(&state, "lifecycle-connected-under-load");
    assert!(state.authenticated_peers.contains_key(&late_peer));

    client.disconnect().await;
    tokio::time::timeout(Duration::from_secs(3), disconnected_rx.recv())
        .await
        .expect("lifecycle handler must run while ordinary workers are blocked")
        .expect("disconnect lifecycle progress signal");
    assert!(!state.transport.is_current_session(&session));
    assert!(!state.authenticated_peers.contains_key(&peer));
    assert!(!state
        .ownership
        .all()
        .iter()
        .any(|ownership| ownership.player_id == peer));
    assert_eq!(blocked_rx.len(), 0, "ordinary handlers remain held");

    release.notify_waiters();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
    drop(transport_events);
}

#[tokio::test]
async fn held_disconnect_leases_do_not_block_new_connections_or_reuse_peer_ids_early() {
    let (mut state, shutdown, _) = test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_events, critical_events) = transport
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
    let lifecycle_events = transport.enable_lifecycle_event_queues(256, 256).unwrap();
    state.transport = transport.clone();
    replace_leave_worker(&state).await;

    let (disconnect_started_tx, mut disconnect_started_rx) = mpsc::unbounded_channel();
    let (disconnect_done_tx, mut disconnect_done_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_events,
        critical_events,
        lifecycle_events,
        stopping,
        move |state, event| {
            let started = disconnect_started_tx.clone();
            let done = disconnect_done_tx.clone();
            async move {
                let peer = match &event {
                    ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                    _ => None,
                };
                if let Some(peer) = peer {
                    started.send(peer).unwrap();
                }
                crate::handle_event(&state, event).await?;
                if let Some(peer) = peer {
                    done.send(peer).unwrap();
                }
                Ok(())
            }
        },
    ));

    let mut first = Client::connect(&state, "held-disconnect-lease-a").await;
    let mut second = Client::connect(&state, "held-disconnect-lease-b").await;
    let (first_peer, first_session) = session_for_uuid(&state, "held-disconnect-lease-a");
    let (second_peer, second_session) = session_for_uuid(&state, "held-disconnect-lease-b");
    let first_lease = first_session
        .try_read_lease()
        .expect("first authenticated session is live");
    let second_lease = second_session
        .try_read_lease()
        .expect("second authenticated session is live");

    first.disconnect().await;
    second.disconnect().await;
    let mut started = vec![
        tokio::time::timeout(Duration::from_secs(3), disconnect_started_rx.recv())
            .await
            .expect("first disconnect handler entered")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), disconnect_started_rx.recv())
            .await
            .expect("second disconnect handler entered")
            .unwrap(),
    ];
    started.sort_unstable();
    assert_eq!(started, [first_peer, second_peer]);
    tokio::time::timeout(Duration::from_secs(3), async {
        while transport.is_current_session(&first_session)
            || transport.is_current_session(&second_session)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transport must retire both sessions");
    assert!(state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    // Disconnect cleanup waits on each held lease; connection admission uses its
    // separate lifecycle workers and can authenticate another real UDP client.
    let mut third = Client::connect(&state, "held-disconnect-lease-c").await;
    let (third_peer, _) = session_for_uuid(&state, "held-disconnect-lease-c");
    assert_ne!(third_peer, first_peer);
    assert_ne!(third_peer, second_peer);
    assert!(state.authenticated_peers.contains_key(&third_peer));
    assert!(state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    drop(first_lease);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), disconnect_done_rx.recv())
            .await
            .expect("first disconnect cleanup completes after its lease drains")
            .unwrap(),
        first_peer
    );
    assert!(!state.authenticated_peers.contains_key(&first_peer));
    assert!(state.authenticated_peers.contains_key(&second_peer));
    receive_leave_for(&mut third, first_peer).await;
    wait_for_peer_id_recycle(&state, first_peer).await;

    let mut fourth = Client::connect(&state, "held-disconnect-lease-d").await;
    let (fourth_peer, fourth_session) = session_for_uuid(&state, "held-disconnect-lease-d");
    assert_eq!(
        fourth_peer, first_peer,
        "only the drained session ID is reusable"
    );
    assert!(!fourth_session.same_connection(&first_session));
    assert!(state.authenticated_peers.contains_key(&second_peer));

    drop(second_lease);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), disconnect_done_rx.recv())
            .await
            .expect("second disconnect cleanup completes after its lease drains")
            .unwrap(),
        second_peer
    );
    assert!(!state.authenticated_peers.contains_key(&second_peer));
    assert!(state.transport.is_current_session(&fourth_session));
    tokio::join!(
        receive_leave_for(&mut third, second_peer),
        receive_leave_for(&mut fourth, second_peer),
    );
    wait_for_peer_id_recycle(&state, second_peer).await;

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .unwrap()
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn shutdown_drains_queued_transport_disconnects_after_lifecycle_workers_free() {
    let (mut state, shutdown, _) = test_server(false).await;
    let (transport, events) = basis_transport::TransportHandle::bind_with_statistics_options(
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0),
        true,
        true,
    )
    .await
    .unwrap();
    let (ordered_events, critical_events) = transport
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
    let transport_lifecycle_events = transport.enable_lifecycle_event_queues(16, 16).unwrap();
    let connections = transport_lifecycle_events.connections;
    let mut transport_disconnects = transport_lifecycle_events.disconnects;
    let (lifecycle_sender, lifecycle_events) = mpsc::channel(16);
    let lifecycle_close_probe = lifecycle_sender.clone();
    let (forwarded_disconnect_tx, mut forwarded_disconnect_rx) = mpsc::unbounded_channel();
    let lifecycle_relay = tokio::spawn(async move {
        while let Some(event) = transport_disconnects.recv().await {
            let disconnected_peer = match &event {
                ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                _ => None,
            };
            if lifecycle_sender.send(event).await.is_err() {
                break;
            }
            if let Some(peer) = disconnected_peer {
                let _ = forwarded_disconnect_tx.send(peer);
            }
        }
    });
    state.transport = transport.clone();

    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let handler_release = release.clone();
    let held_peers = Arc::new(Mutex::new(HashSet::new()));
    let handler_held_peers = held_peers.clone();
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (cleaned_tx, mut cleaned_rx) = mpsc::unbounded_channel();
    let (stop, stopping) = oneshot::channel();
    let dispatcher = tokio::spawn(crate::event_loop_with_handler(
        state.clone(),
        events,
        ordered_events,
        critical_events,
        basis_transport::LifecycleEventReceivers {
            connections,
            disconnects: lifecycle_events,
        },
        stopping,
        move |state, event| {
            let release = handler_release.clone();
            let held_peers = handler_held_peers.clone();
            let blocked = blocked_tx.clone();
            let cleaned = cleaned_tx.clone();
            async move {
                let held_disconnect = match &event {
                    ServerEvent::PeerDisconnected { peer, .. }
                        if held_peers.lock().contains(peer) =>
                    {
                        Some(*peer)
                    }
                    _ => None,
                };
                if let Some(peer) = held_disconnect {
                    blocked.send(peer).unwrap();
                    release.acquire().await.unwrap().forget();
                }
                let peer = match &event {
                    ServerEvent::PeerDisconnected { peer, .. } => Some(*peer),
                    _ => None,
                };
                crate::handle_event(&state, event).await?;
                if let Some(peer) = peer {
                    cleaned.send(peer).unwrap();
                }
                Ok(())
            }
        },
    ));

    let mut first = Client::connect(&state, "drain-disconnect-a").await;
    let mut second = Client::connect(&state, "drain-disconnect-b").await;
    let mut queued = Client::connect(&state, "drain-disconnect-c").await;
    let (first_peer, first_session) = session_for_uuid(&state, "drain-disconnect-a");
    let (second_peer, second_session) = session_for_uuid(&state, "drain-disconnect-b");
    let (queued_peer, queued_session) = session_for_uuid(&state, "drain-disconnect-c");
    held_peers.lock().extend([first_peer, second_peer]);

    first.disconnect().await;
    second.disconnect().await;
    let mut held = vec![
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("first lifecycle worker entered its disconnect handler")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), blocked_rx.recv())
            .await
            .expect("second lifecycle worker entered its disconnect handler")
            .unwrap(),
    ];
    held.sort_unstable();
    assert_eq!(held, [first_peer, second_peer]);

    queued.disconnect().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while transport.is_current_session(&queued_session) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transport must retire the queued disconnect before dispatcher shutdown");
    let mut forwarded_held = vec![
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the first held disconnect")
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the second held disconnect")
            .unwrap(),
    ];
    forwarded_held.sort_unstable();
    assert_eq!(forwarded_held, held);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), forwarded_disconnect_rx.recv())
            .await
            .expect("relay must forward the third disconnect")
            .unwrap(),
        queued_peer,
        "the third disconnect must be buffered at the dispatcher before shutdown"
    );

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), lifecycle_close_probe.closed())
        .await
        .expect("dispatcher must close lifecycle ingress before workers are released");
    release.add_permits(2);
    tokio::time::timeout(Duration::from_secs(3), dispatcher)
        .await
        .expect("shutdown must drain queued disconnect callbacks")
        .unwrap();

    let mut cleaned = vec![
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        tokio::time::timeout(Duration::from_secs(3), cleaned_rx.recv())
            .await
            .unwrap()
            .unwrap(),
    ];
    cleaned.sort_unstable();
    assert_eq!(cleaned, [first_peer, second_peer, queued_peer]);
    assert!(!transport.is_current_session(&first_session));
    assert!(!transport.is_current_session(&second_session));
    assert!(!transport.is_current_session(&queued_session));
    for peer in [first_peer, second_peer, queued_peer] {
        assert!(!state.authenticated_peers.contains_key(&peer));
    }

    wait_for_disconnect_cleanups(&state).await;
    lifecycle_relay.abort();
    let _ = lifecycle_relay.await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
