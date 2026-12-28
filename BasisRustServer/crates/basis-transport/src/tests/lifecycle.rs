use super::{admission_packet, loopback_addr, test_peer_state};
use crate::lifecycle::PendingRequestInfo;
use crate::receive::process_packet;
use crate::reliable::ordered::{OrderedReceiveState, RetainedOrderedMessage};
use crate::wire::PacketProperty;
use crate::{
    pre_auth, ConnectionRequest, DisconnectReason, PeerSession, ServerEvent, TransportError,
    TransportHandle,
};
use basis_protocol::channels;
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv6Addr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

#[tokio::test]
async fn peer_ids_wrap_exhaust_and_reuse_only_after_cleanup() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.next_peer_id.store(u16::MAX, Ordering::SeqCst);
    assert_eq!(handle.allocate_peer_id().unwrap(), u16::MAX);
    assert_eq!(handle.allocate_peer_id().unwrap(), 0);
    handle.retire_peer_id(u16::MAX);
    // Mark the remaining namespace occupied without creating 65536 sockets.
    let peer = test_peer_state(1);
    for id in 0..=u16::MAX {
        handle.peers.insert(id, peer.clone());
    }
    assert!(matches!(
        handle.allocate_peer_id(),
        Err(TransportError::PeerIdExhausted)
    ));
    // Accept propagates exhaustion without publishing address or peer state.
    let request = ConnectionRequest {
        remote_addr: loopback_addr(42),
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 1,
        local_peer_id: 0,
    };
    assert!(matches!(
        handle.accept(&request).await,
        Err(TransportError::PeerIdExhausted)
    ));
    assert!(!handle.by_addr.contains_key(&request.remote_addr));
    handle.peers.remove(&7);
    // Even when it is absent from peers, retirement must protect queued references.
    handle.allocated_peer_ids.lock().insert(7);
    handle.retire_peer_id(7);
    assert!(matches!(
        handle.allocate_peer_id(),
        Err(TransportError::PeerIdExhausted)
    ));
    handle.recycle_peer_id(7);
    handle.recycle_peer_id(7);
    assert_eq!(handle.allocate_peer_id().unwrap(), 7);
    assert!(matches!(
        handle.allocate_peer_id(),
        Err(TransportError::PeerIdExhausted)
    ));
    handle.peers.clear();
    handle.shutdown();
}

#[tokio::test]
async fn concurrent_accepts_publish_unique_ids() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for port in 10000..10032 {
        let handle = handle.clone();
        tasks.spawn(async move {
            handle
                .accept(&ConnectionRequest {
                    remote_addr: loopback_addr(port),
                    payload: Bytes::new(),
                    connection_number: 0,
                    connect_time: 1,
                    local_peer_id: 0,
                })
                .await
                .unwrap()
        });
    }
    let mut ids = HashSet::new();
    while let Some(result) = tasks.join_next().await {
        assert!(ids.insert(result.unwrap()));
    }
    assert_eq!(ids.len(), 32);
    assert_eq!(handle.peers.len(), 32);
    assert_eq!(handle.by_addr.len(), 32);
    handle.shutdown();
}

#[tokio::test]
async fn pending_requests_coalesce_expire_and_recover_capacity() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let (tx, mut rx) = mpsc::channel(8192);
    let packet = admission_packet(1);
    for port in 1..=2000 {
        process_packet(&handle, &tx, loopback_addr(port), &packet)
            .await
            .unwrap();
    }
    assert_eq!(handle.pending_requests.lock().len(), 2000);
    assert_eq!(rx.len(), 2000);
    // A changed timestamp/port cannot bypass per-IP tokens, and each address
    // has only one queued request while core validation is pending.
    for time in 2..100 {
        process_packet(&handle, &tx, loopback_addr(1), &admission_packet(time))
            .await
            .unwrap();
    }
    assert_eq!(rx.len(), 2000);
    let first = match rx.recv().await.unwrap() {
        ServerEvent::ConnectionRequest(request) => request,
        _ => panic!(),
    };
    assert!(handle.is_pending_request(&first));
    handle
        .pending_requests
        .lock()
        .get_mut(&first.remote_addr)
        .unwrap()
        .expires_at = Instant::now();
    assert!(!handle.is_pending_request(&first));
    process_packet(&handle, &tx, first.remote_addr, &admission_packet(101))
        .await
        .unwrap();
    assert_eq!(
        handle.pending_requests.lock()[&first.remote_addr].connect_time,
        101
    );
    // Rejecting an old event must not remove the newer generation.
    handle.remove_pending_request(&first);
    assert!(handle
        .pending_requests
        .lock()
        .contains_key(&first.remote_addr));
    handle.pending_requests.lock().clear();
    {
        let mut pending = handle.pending_requests.lock();
        for port in 1..=pre_auth::MAX_PENDING_REQUESTS as u16 {
            pending.insert(
                loopback_addr(port),
                PendingRequestInfo {
                    connect_time: 1,
                    connection_number: 0,
                    expires_at: Instant::now() + pre_auth::REQUEST_TTL,
                },
            );
        }
    }
    process_packet(&handle, &tx, loopback_addr(5000), &packet)
        .await
        .unwrap();
    assert_eq!(
        handle.pending_requests.lock().len(),
        pre_auth::MAX_PENDING_REQUESTS
    );
    assert!(!handle
        .pending_requests
        .lock()
        .contains_key(&loopback_addr(5000)));
    handle
        .pending_requests
        .lock()
        .values_mut()
        .for_each(|request| request.expires_at = Instant::now());
    process_packet(&handle, &tx, loopback_addr(5000), &packet)
        .await
        .unwrap();
    assert_eq!(handle.pending_requests.lock().len(), 1);
    handle.shutdown();
}

#[tokio::test]
async fn replacement_preserves_live_peer_until_admission_capacity_is_reserved() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let addr = loopback_addr(5000);
    let request = ConnectionRequest {
        remote_addr: addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 1,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let (tx, mut rx) = mpsc::channel(8192);
    {
        let mut pending = handle.pending_requests.lock();
        for port in 1..=pre_auth::MAX_PENDING_REQUESTS as u16 {
            pending.insert(
                loopback_addr(port),
                PendingRequestInfo {
                    connect_time: 1,
                    connection_number: 0,
                    expires_at: Instant::now() + pre_auth::REQUEST_TTL,
                },
            );
        }
    }
    process_packet(&handle, &tx, addr, &admission_packet(2))
        .await
        .unwrap();
    assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
    assert!(handle.peers.contains_key(&peer));
    assert!(!handle.retired_peer_ids.lock().contains(&peer));
    assert!(rx.try_recv().is_err());
    handle.pending_requests.lock().clear();

    // Pending capacity alone is insufficient: both events must fit in the
    // pre-auth prefix before tearing down the working connection.
    for _ in 0..pre_auth::MAX_PENDING_REQUESTS - 1 {
        tx.try_send(ServerEvent::PeerConnected(peer)).unwrap();
    }
    process_packet(&handle, &tx, addr, &admission_packet(2))
        .await
        .unwrap();
    assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
    assert!(handle.peers.contains_key(&peer));
    assert!(!handle.pending_requests.lock().contains_key(&addr));
    assert_eq!(rx.len(), pre_auth::MAX_PENDING_REQUESTS - 1);
    while rx.try_recv().is_ok() {}
    let (closed_tx, closed_rx) = mpsc::channel(8);
    drop(closed_rx);
    assert!(matches!(
        process_packet(&handle, &closed_tx, addr, &admission_packet(2)).await,
        Err(TransportError::EventChannelClosed)
    ));
    assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
    assert!(handle.peers.contains_key(&peer));
    assert!(!handle.pending_requests.lock().contains_key(&addr));

    process_packet(&handle, &tx, addr, &admission_packet(2))
        .await
        .unwrap();
    assert!(!handle.peers.contains_key(&peer));
    assert!(!handle.by_addr.contains_key(&addr));
    assert!(handle.retired_peer_ids.lock().contains(&peer));
    assert!(
        matches!(rx.recv().await.unwrap(), ServerEvent::PeerDisconnected {
            peer: disconnected,
            reason: DisconnectReason::Remote,
            ..
        } if disconnected == peer)
    );
    let replacement = match rx.recv().await.unwrap() {
        ServerEvent::ConnectionRequest(request) => request,
        _ => panic!("replacement must follow disconnect"),
    };
    assert!(handle.is_pending_request(&replacement));
    let replacement_peer = handle.accept(&replacement).await.unwrap();
    assert_ne!(replacement_peer, peer);
    assert_eq!(handle.peers.get(&replacement_peer).unwrap().connect_time, 2);
    handle.shutdown();
}

#[tokio::test]
async fn lifecycle_events_use_separate_queue_while_legacy_queue_is_full() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let mut lifecycle = handle.enable_lifecycle_event_queues(4, 4).unwrap();
    let (tx, mut legacy) = mpsc::channel(1);
    tx.try_send(ServerEvent::PeerConnected(99)).unwrap();

    process_packet(&handle, &tx, loopback_addr(5000), &admission_packet(1))
        .await
        .unwrap();
    let request = match lifecycle.connections.recv().await.unwrap() {
        ServerEvent::ConnectionRequest(request) => request,
        _ => panic!("connection request should use lifecycle ingress"),
    };
    assert!(handle.is_pending_request(&request));

    let peer = handle.accept(&request).await.unwrap();
    let mut disconnect = vec![PacketProperty::Disconnect as u8];
    disconnect.extend_from_slice(&1i64.to_le_bytes());
    process_packet(&handle, &tx, request.remote_addr, &disconnect)
        .await
        .unwrap();
    assert!(matches!(
        lifecycle.disconnects.recv().await,
        Some(ServerEvent::PeerDisconnected {
            peer: disconnected,
            reason: DisconnectReason::Remote,
            ..
        }) if disconnected == peer
    ));
    assert!(handle.peers.get(&peer).is_none());
    assert!(matches!(
        legacy.recv().await,
        Some(ServerEvent::PeerConnected(99))
    ));
    handle.shutdown();
}

#[tokio::test]
async fn lifecycle_queue_saturation_preserves_replaced_peer_and_pending_state() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let mut lifecycle = handle.enable_lifecycle_event_queues(1, 1).unwrap();
    let (tx, _legacy) = mpsc::channel(8);
    let addr = loopback_addr(5000);
    let request = ConnectionRequest {
        remote_addr: addr,
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 1,
        local_peer_id: 0,
    };
    let peer = handle.accept(&request).await.unwrap();
    let queued_addr = loopback_addr(5001);
    process_packet(&handle, &tx, queued_addr, &admission_packet(1))
        .await
        .unwrap();
    process_packet(&handle, &tx, addr, &admission_packet(2))
        .await
        .unwrap();
    assert_eq!(*handle.by_addr.get(&addr).unwrap(), peer);
    assert!(handle.peers.contains_key(&peer));
    assert!(!handle.retired_peer_ids.lock().contains(&peer));
    assert!(!handle.pending_requests.lock().contains_key(&addr));
    assert!(matches!(
        lifecycle.connections.try_recv(),
        Ok(ServerEvent::ConnectionRequest(request)) if request.remote_addr == queued_addr
    ));

    let blocker_addr = loopback_addr(5002);
    let blocker = handle
        .accept(&ConnectionRequest {
            remote_addr: blocker_addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let mut disconnect = vec![PacketProperty::Disconnect as u8];
    disconnect.extend_from_slice(&1i64.to_le_bytes());
    process_packet(&handle, &tx, blocker_addr, &disconnect)
        .await
        .unwrap();
    assert_eq!(lifecycle.disconnects.len(), 1);

    let rollback_addr = loopback_addr(5003);
    process_packet(&handle, &tx, addr, &admission_packet(2))
        .await
        .unwrap();
    assert!(!handle.pending_requests.lock().contains_key(&addr));
    assert!(lifecycle.connections.try_recv().is_err());

    process_packet(&handle, &tx, rollback_addr, &admission_packet(1))
        .await
        .unwrap();
    assert!(handle.pending_requests.lock().contains_key(&rollback_addr));
    assert!(matches!(
        lifecycle.connections.try_recv(),
        Ok(ServerEvent::ConnectionRequest(request)) if request.remote_addr == rollback_addr
    ));
    assert!(matches!(
        lifecycle.disconnects.try_recv(),
        Ok(ServerEvent::PeerDisconnected { peer: id, .. }) if id == blocker
    ));
    handle.shutdown();
}

#[tokio::test]
async fn full_connection_queue_does_not_block_remote_disconnect() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let mut lifecycle = handle.enable_lifecycle_event_queues(256, 1).unwrap();
    let (tx, _legacy) = mpsc::channel(8);
    for offset in 0..256u16 {
        process_packet(
            &handle,
            &tx,
            loopback_addr(10_000 + offset),
            &admission_packet(i64::from(offset) + 1),
        )
        .await
        .unwrap();
    }
    assert_eq!(lifecycle.connections.len(), 256);
    assert_eq!(handle.pending_requests.lock().len(), 256);

    let addr = loopback_addr(5000);
    let peer = handle
        .accept(&ConnectionRequest {
            remote_addr: addr,
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 1,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    let mut disconnect = vec![PacketProperty::Disconnect as u8];
    disconnect.extend_from_slice(&1i64.to_le_bytes());
    process_packet(&handle, &tx, addr, &disconnect)
        .await
        .unwrap();
    assert!(matches!(
        lifecycle.disconnects.try_recv(),
        Ok(ServerEvent::PeerDisconnected { peer: id, .. }) if id == peer
    ));
    assert!(!handle.peers.contains_key(&peer));
    assert_eq!(lifecycle.connections.len(), 256);
    handle.shutdown();
}

#[tokio::test]
async fn lifecycle_queue_must_be_positive_and_installed_once() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    assert!(handle.enable_lifecycle_event_queues(1, 0).is_err());
    assert!(handle.enable_lifecycle_event_queues(0, 1).is_err());
    let _lifecycle = handle.enable_lifecycle_event_queues(1, 1).unwrap();
    assert!(handle.enable_lifecycle_event_queues(1, 1).is_err());
    handle.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_disconnect_and_replacement_publish_disconnect_first() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let (tx, mut rx) = mpsc::channel(8192);
    for port in 5000..5032 {
        let addr = loopback_addr(port);
        let old_peer = handle
            .accept(&ConnectionRequest {
                remote_addr: addr,
                payload: Bytes::new(),
                connection_number: 0,
                connect_time: 1,
                local_peer_id: 0,
            })
            .await
            .unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = tokio::task::JoinSet::new();
        for replacement in [false, true] {
            let handle = handle.clone();
            let tx = tx.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                let packet = if replacement {
                    admission_packet(2)
                } else {
                    let mut packet = vec![PacketProperty::Disconnect as u8];
                    packet.extend_from_slice(&1i64.to_le_bytes());
                    packet
                };
                process_packet(&handle, &tx, addr, &packet).await.unwrap();
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        assert!(
            matches!(rx.recv().await.unwrap(), ServerEvent::PeerDisconnected {
                peer, reason: DisconnectReason::Remote,
                ..
            } if peer == old_peer)
        );
        let request = match rx.recv().await.unwrap() {
            ServerEvent::ConnectionRequest(request) => request,
            _ => panic!("replacement must follow the old peer's disconnect"),
        };
        assert!(rx.try_recv().is_err());
        assert!(handle.is_pending_request(&request));
        assert!(!handle.peers.contains_key(&old_peer));
        assert!(!handle.by_addr.contains_key(&addr));
        assert!(handle.retired_peer_ids.lock().contains(&old_peer));
    }
    handle.shutdown();
}

#[tokio::test]
async fn queued_unreliable_sends_cannot_target_reused_peer_ids() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let old = test_peer_state(0);
    handle.peers.insert(old.id, old);
    let session = handle.peer_session(0).unwrap();
    handle.peers.insert(0, test_peer_state(0));
    assert!(!handle.is_current_session(&session));
    assert_eq!(
        handle
            .try_send_session_many_unreliable_packets(
                &session,
                &[(channels::VOICE, Bytes::from_static(b"old"))]
            )
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn session_read_gate_closes_once_and_waits_for_active_leases() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let peer = test_peer_state(7);
    handle.peers.insert(peer.id, peer);
    let session = handle.peer_session(7).unwrap();
    let lease = session
        .try_read_lease()
        .expect("open session admits a lease");

    assert!(handle.close_session_admission(&session));
    assert!(!handle.close_session_admission(&session));
    assert!(session.try_read_lease().is_none());

    let wait_session = session.clone();
    let waiter = tokio::spawn(async move {
        wait_session.wait_for_read_leases().await;
    });
    tokio::task::yield_now().await;
    assert!(
        !waiter.is_finished(),
        "lease drain must wait for the active reader"
    );
    drop(lease);
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    handle.shutdown();
}

#[tokio::test]
async fn timeout_retirement_rechecks_activity_and_incarnation_after_queue_pressure() {
    let (handle, _) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    handle.shutdown();
    let peer = test_peer_state(9);
    let addr = peer.addr;
    handle.by_addr.insert(addr, peer.id);
    handle.peers.insert(peer.id, peer.clone());
    let session = handle.peer_session(peer.id).unwrap();
    let expired = Instant::now() - handle.disconnect_timeout - Duration::from_secs(1);
    *peer.control.last_seen.lock() = expired;
    let (tx, mut rx) = mpsc::channel(1);
    tx.try_send(ServerEvent::PeerConnected(peer.id)).unwrap();
    let retire = |session: &PeerSession| {
        handle
            .retire_with_event(&tx, session, DisconnectReason::Timeout)
            .unwrap()
    };
    assert!(!retire(&session));
    assert!(!peer.read_gate.is_closed());
    rx.try_recv().unwrap();
    *peer.control.last_seen.lock() = Instant::now();
    assert!(!retire(&session));
    assert_eq!(tx.capacity(), 1);
    *peer.control.last_seen.lock() = expired;
    let replacement = test_peer_state(peer.id);
    *replacement.control.last_seen.lock() = expired;
    handle.peers.insert(peer.id, replacement.clone());
    assert!(!retire(&session));
    assert!(rx.try_recv().is_err());
    assert!(!replacement.read_gate.is_closed());
    let current = handle.peer_session(peer.id).unwrap();
    assert!(retire(&current));
    assert!(!retire(&current));
    assert!(replacement.read_gate.is_closed());
    assert!(!handle.by_addr.contains_key(&addr));
    assert!(matches!(rx.try_recv(), Ok(ServerEvent::PeerDisconnected {
            session, reason: DisconnectReason::Timeout, ..
        }) if session.same_connection(&current)));
    assert!(handle.close_session_admission(&current));
    assert!(!handle.close_session_admission(&current));
}

#[tokio::test]
async fn exact_session_disconnect_cannot_remove_a_replacement() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let old = test_peer_state(9);
    handle.by_addr.insert(old.addr, old.id);
    handle.peers.insert(old.id, old.clone());
    let old_session = handle.peer_session(old.id).unwrap();

    let replacement = test_peer_state(old.id);
    handle.peers.insert(old.id, replacement.clone());
    let replacement_session = handle.peer_session(old.id).unwrap();
    assert!(!handle
        .disconnect_session(&old_session, "stale cleanup")
        .await
        .unwrap());
    assert!(handle.is_current_session(&replacement_session));
    assert!(replacement
        .read_gate
        .try_acquire(replacement.id, &replacement)
        .is_some());

    replacement.receive.remote_ordered_sequence.lock().insert(
        1,
        OrderedReceiveState {
            future: HashMap::from([(
                1,
                RetainedOrderedMessage {
                    payload: Bytes::from_static(b"retained"),
                    fragment: None,
                    budgets: vec![handle
                        .reorder_budget
                        .try_reserve(&replacement.receive.reorder_usage, 8)
                        .unwrap()],
                },
            )]),
            ..OrderedReceiveState::default()
        },
    );
    replacement
        .receive
        .ordered_reorder_active
        .store(true, Ordering::Release);
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 1);

    assert!(handle
        .disconnect_session(&replacement_session, "current cleanup")
        .await
        .unwrap());
    assert!(!handle.is_current_session(&replacement_session));
    assert_eq!(handle.reorder_budget_snapshot().retained_packets, 0);
    assert!(!handle.close_session_admission(&replacement_session));
    replacement_session.wait_for_read_leases().await;
    handle.recycle_peer_id(replacement.id);
    handle.shutdown();
}

#[tokio::test]
async fn failed_connect_accept_rolls_back_exact_session_and_recycles_id() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let failed_request = ConnectionRequest {
        remote_addr: SocketAddr::V6(std::net::SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9, 0, 0)),
        payload: Bytes::new(),
        connection_number: 0,
        connect_time: 17,
        local_peer_id: 0,
    };
    assert!(handle.accept_session(&failed_request).await.is_err());
    assert!(handle.peers.is_empty());
    assert!(!handle.by_addr.contains_key(&failed_request.remote_addr));
    assert!(handle.peer_session(0).is_none());

    let client = UdpSocket::bind(loopback_addr(0)).await.unwrap();
    let accepted = handle
        .accept_session(&ConnectionRequest {
            remote_addr: client.local_addr().unwrap(),
            payload: Bytes::new(),
            connection_number: 0,
            connect_time: 18,
            local_peer_id: 0,
        })
        .await
        .unwrap();
    assert_eq!(accepted.peer_id(), 0, "failed accept ID should be reusable");
    assert!(handle.is_current_session(&accepted));
    handle.shutdown();
}

#[tokio::test]
async fn peer_ids_reuse_only_after_cleanup_release() {
    let (handle, _events) = TransportHandle::bind(loopback_addr(0)).await.unwrap();
    let first = handle.allocate_peer_id().unwrap();
    let second = handle.allocate_peer_id().unwrap();
    assert_eq!(first, 0);
    assert_eq!(second, 1);

    handle.retire_peer_id(first);
    assert_eq!(handle.allocate_peer_id().unwrap(), 2);

    handle.recycle_peer_id(first);
    assert_eq!(handle.allocate_peer_id().unwrap(), first);
}
