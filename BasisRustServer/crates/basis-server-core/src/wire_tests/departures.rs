use super::{
    receive_leave_for, registry_subscribe_event, stop_leave_worker, wait_for_disconnect_cleanups,
    wait_for_peer_id_recycle,
};
use crate::{
    request_disconnect,
    test_support::{session_for_uuid, test_server, unpack, Client},
};
use basis_protocol::{
    channels,
    io::NetWriter,
    messages::{BasisMessageSubscribe, BasisSerialize},
};
use basis_transport::{DeliveryMethod, PacketProperty, ServerEvent};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::oneshot;

#[tokio::test]
async fn departure_join_fence_completes_during_sustained_ack_traffic() {
    let (state, shutdown, _) = test_server(false).await;
    stop_leave_worker(&state).await;

    let receiver = Client::connect(&state, "fence-recipient").await;
    let mut leaver = Client::connect(&state, "fence-leaver").await;
    let (_, receiver_session) = session_for_uuid(&state, "fence-recipient");
    let (departed_peer, departed_session) = session_for_uuid(&state, "fence-leaver");
    request_disconnect(&state, &departed_session, "test departure")
        .await
        .unwrap();
    leaver.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;

    let release_leave = Arc::new(AtomicBool::new(false));
    let chat_acks = Arc::new(AtomicUsize::new(0));
    let (leave_seen, waiting_for_leave) = tokio::sync::oneshot::channel();
    let transport = state.transport.clone();
    let session = receiver_session.clone();
    let release = release_leave.clone();
    let progress = chat_acks.clone();
    let reader = tokio::spawn(async move {
        let mut receiver = receiver;
        let mut leave_seen = Some(leave_seen);
        let mut leave_ack = None;
        let mut packet = vec![0u8; 65535];
        assert!(transport.queue_reliable_ordered_session(&session, channels::CHAT, b"busy"));
        loop {
            let len = receiver.socket.recv(&mut packet).await.unwrap();
            let mut frames = Vec::new();
            unpack(&packet[..len], &mut frames);
            for (channel, sequence, payload, _) in frames {
                let Some((channel_id, seq)) = sequence else {
                    continue;
                };
                if channel == channels::DISCONNECTION
                    && payload
                        .as_chunks::<2>()
                        .0
                        .contains(&departed_peer.to_le_bytes())
                {
                    leave_ack = Some((channel_id, seq));
                    if let Some(signal) = leave_seen.take() {
                        let _ = signal.send(());
                    }
                } else {
                    if channel == channels::CHAT {
                        // Queue the next generation before ACKing this one. The session
                        // makes steady progress but its reliable queues can never be idle.
                        assert!(transport.queue_reliable_ordered_session(
                            &session,
                            channels::CHAT,
                            b"busy"
                        ));
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        progress.fetch_add(1, Ordering::Relaxed);
                    }
                    receiver.ack(channel_id, seq).await;
                }
            }
            if release.load(Ordering::Acquire) {
                if let Some((channel_id, seq)) = leave_ack.take() {
                    receiver.ack(channel_id, seq).await;
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while chat_acks.load(Ordering::Relaxed) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recipient must already be receiving and ACKing reliable traffic");
    let flush_state = state.clone();
    let flush =
        tokio::spawn(async move { crate::departures::flush_pending_leaves(&flush_state).await });
    tokio::time::timeout(Duration::from_secs(2), waiting_for_leave)
        .await
        .expect("earlier traffic must drain while new traffic continues")
        .unwrap();
    let mut newcomer = Client::connect_pending(&state, "fence-joiner").await;
    assert!(state.retiring_peer_ids.contains_key(&departed_peer));
    release_leave.store(true, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(2), flush)
        .await
        .expect("leave ACK must complete retirement")
        .unwrap();
    assert!(!state.retiring_peer_ids.contains_key(&departed_peer));
    assert!(state.transport.is_current_session(&receiver_session));
    assert!(!state.transport.reliable_idle(&receiver_session));
    crate::flush_join_batches(&state).await.unwrap();
    newcomer
        .receive(|channel, _| channel == channels::META_DATA)
        .await;
    reader.abort();
    let _ = reader.await;
    request_disconnect(&state, &receiver_session, "test cleanup")
        .await
        .unwrap();
    wait_for_disconnect_cleanups(&state).await;
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn leave_barriers_disconnect_non_acknowledging_peers_without_parking_ingress() {
    // Exercise both the earlier-cleanup barrier and the leave-ACK barrier.
    for pending_cleanup in [true, false] {
        let (state, shutdown, _) = test_server(false).await;
        stop_leave_worker(&state).await;
        let mut stalled = Client::connect(&state, "non-acking-survivor").await;
        let mut leaver = Client::connect(&state, "barrier-leaver").await;
        let (stalled_peer, stalled_session) = session_for_uuid(&state, "non-acking-survivor");
        let (departed_peer, departed_session) = session_for_uuid(&state, "barrier-leaver");
        request_disconnect(&state, &departed_session, "test leave")
            .await
            .unwrap();
        leaver.receive_disconnect().await;
        wait_for_disconnect_cleanups(&state).await;
        // ACK all setup and cleanup traffic before selecting which phase stalls.
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            stalled.receive_inner(|_, _| false),
        )
        .await;
        assert!(state.transport.reliable_idle(&stalled_session));
        if pending_cleanup {
            state
                .transport
                .send_session(
                    &stalled_session,
                    channels::NET_ID_ASSIGNS,
                    DeliveryMethod::ReliableOrdered,
                    &[0, 0],
                )
                .await
                .unwrap();
        }
        let flush_state = state.clone();
        let flush =
            tokio::spawn(
                async move { crate::departures::flush_pending_leaves(&flush_state).await },
            );
        tokio::time::timeout(Duration::from_secs(1), async {
            while state.join_delivery.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("leave flush must acquire the join-delivery fence");
        assert!(state.retiring_peer_ids.contains_key(&departed_peer));
        assert!(state.transport.is_current_session(&stalled_session));
        tokio::time::timeout(
            Duration::from_millis(100),
            crate::flush_join_batches(&state),
        )
        .await
        .expect("join tick must skip a held retirement fence")
        .unwrap();

        let mut subscribe = NetWriter::new();
        subscribe.put_u8(channels::REGISTRY_SUB_SUBSCRIBE);
        BasisMessageSubscribe { ids: vec![42] }
            .serialize(&mut subscribe)
            .unwrap();
        stalled
            .send(channels::REGISTRY_CONTROL, subscribe.as_slice(), true)
            .await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !state.message_subscriptions.contains_key(&stalled_peer) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ordinary ingress must progress during retirement");
        let mut newcomer = Client::connect_pending(&state, "join-during-barrier").await;
        // Keep refreshing liveness while deliberately withholding every ACK.
        let socket = stalled.socket;
        let pings = tokio::spawn(async move {
            loop {
                if socket
                    .send(&[PacketProperty::Ping as u8, 0, 0])
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::time::timeout(
            crate::departures::LEAVE_BARRIER_TIMEOUT + Duration::from_secs(2),
            flush,
        )
        .await
        .expect("a pinging non-ACKing recipient must not stall retirement indefinitely")
        .unwrap();
        pings.abort();
        let _ = pings.await;
        assert!(!state.transport.is_current_session(&stalled_session));
        assert!(state.transport.reliable_idle(&stalled_session));
        assert!(!state.retiring_peer_ids.contains_key(&departed_peer));
        newcomer
            .receive(|channel, _| channel == channels::META_DATA)
            .await;
        wait_for_disconnect_cleanups(&state).await;
        assert!(!state.authenticated_peers.contains_key(&stalled_peer));
        state.shutdown().await.unwrap();
        let _ = shutdown.send(());
    }
}

#[tokio::test]
async fn queued_old_control_event_cannot_mutate_reused_peer_id() {
    let (state, shutdown, _) = test_server(false).await;
    let mut old_client = Client::connect(&state, "old-control-session").await;
    let (old_peer, old_session) = session_for_uuid(&state, "old-control-session");
    let stale = registry_subscribe_event(old_peer, old_session.clone());

    request_disconnect(&state, &old_session, "test disconnect")
        .await
        .unwrap();
    old_client.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&old_peer));
    wait_for_peer_id_recycle(&state, old_peer).await;

    let _replacement = Client::connect(&state, "replacement-session").await;
    let (replacement_peer, replacement_session) = session_for_uuid(&state, "replacement-session");
    assert_eq!(
        replacement_peer, old_peer,
        "the transport should recycle the old id"
    );
    assert!(!old_session.same_connection(&replacement_session));

    // Represents an event queued before disconnect whose worker starts only
    // after the replacement has authenticated.
    crate::handle_event(&state, stale).await.unwrap();
    assert!(!state.message_subscriptions.contains_key(&replacement_peer));

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn active_old_control_lease_delays_cleanup_and_id_reuse() {
    let (state, shutdown, _) = test_server(false).await;
    let mut old_client = Client::connect(&state, "leased-old-session").await;
    let (old_peer, old_session) = session_for_uuid(&state, "leased-old-session");
    let event = registry_subscribe_event(old_peer, old_session.clone());
    let ServerEvent::Message {
        payload,
        channel,
        delivery,
        ..
    } = event
    else {
        unreachable!()
    };

    let (started_tx, started_rx) = oneshot::channel();
    let (resume_tx, resume_rx) = oneshot::channel();
    let handler_state = state.clone();
    let handler_session = old_session.clone();
    let handler = tokio::spawn(async move {
        let _lease = handler_session.try_read_lease().expect("session is live");
        started_tx.send(()).unwrap();
        resume_rx.await.unwrap();
        crate::handle_message(
            &handler_state,
            old_peer,
            Some(&handler_session),
            channel,
            delivery,
            payload,
            false,
            false,
            false,
        )
        .await
        .unwrap();
    });
    started_rx.await.unwrap();

    request_disconnect(&state, &old_session, "test disconnect")
        .await
        .unwrap();
    old_client.receive_disconnect().await;
    assert!(state.authenticated_peers.contains_key(&old_peer));

    let mut replacement = Client::connect(&state, "while-old-handler-paused").await;
    let (replacement_peer, _) = session_for_uuid(&state, "while-old-handler-paused");
    assert_ne!(
        replacement_peer, old_peer,
        "old id must stay retired while leased"
    );

    resume_tx.send(()).unwrap();
    handler.await.unwrap();
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&old_peer));
    assert!(!state.message_subscriptions.contains_key(&old_peer));
    receive_leave_for(&mut replacement, old_peer).await;
    wait_for_peer_id_recycle(&state, old_peer).await;

    let _next = Client::connect(&state, "after-old-handler-drained").await;
    let (recycled_peer, _) = session_for_uuid(&state, "after-old-handler-drained");
    assert_eq!(recycled_peer, old_peer);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn self_disconnect_defers_drain_until_current_lease_returns() {
    let (state, shutdown, _) = test_server(false).await;
    let mut client = Client::connect(&state, "self-disconnecting-session").await;
    let (peer, session) = session_for_uuid(&state, "self-disconnecting-session");
    let handler_state = state.clone();
    let handler_session = session.clone();
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::spawn(async move {
            let _lease = handler_session.try_read_lease().expect("session is live");
            request_disconnect(&handler_state, &handler_session, "self disconnect")
                .await
                .unwrap();
        }),
    )
    .await
    .expect("self disconnect must not wait on its own lease")
    .unwrap();
    client.receive_disconnect().await;
    wait_for_disconnect_cleanups(&state).await;
    assert!(!state.authenticated_peers.contains_key(&peer));
    wait_for_peer_id_recycle(&state, peer).await;

    let _replacement = Client::connect(&state, "self-disconnect-replacement").await;
    let (replacement_peer, _) = session_for_uuid(&state, "self-disconnect-replacement");
    assert_eq!(replacement_peer, peer);

    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}
