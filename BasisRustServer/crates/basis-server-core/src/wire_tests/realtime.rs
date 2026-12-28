use crate::{
    peer_by_uuid, request_disconnect,
    test_support::{admin_mode, session_for_uuid, test_server, Client},
};
use basis_protocol::{
    avatar::BitQuality,
    channels,
    io::NetWriter,
    messages::{AdminRequestMode, BasisSerialize},
};
use basis_transport::DeliveryMethod;
use bytes::Bytes;
use std::{sync::Arc, time::Duration};
use tokio::sync::oneshot;

#[tokio::test]
async fn voice_continues_while_avatar_input_is_blocked() {
    let (state, shutdown, _) = test_server(false).await;
    let mut sender = Client::connect(&state, "voice-sender").await;
    let mut recipient = Client::connect(&state, "voice-recipient").await;
    let sender_id = peer_by_uuid(&state, "voice-sender").unwrap();
    let recipient_id = peer_by_uuid(&state, "voice-recipient").unwrap();
    let mut voice_recipients = NetWriter::new();
    voice_recipients.put_u8(1);
    voice_recipients.put_u16(recipient_id);
    sender
        .send(
            channels::AUDIO_RECIPIENTS,
            voice_recipients.as_slice(),
            true,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while state
            .voice_recipients
            .get(&sender_id)
            .is_none_or(|recipients| recipients.as_slice() != [recipient_id])
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let runtime = state.peer_runtime(sender_id).unwrap();
    // Block only the avatar consumer, never the async thread driving voice.
    let (locked, ready) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        let _guard = runtime.uplink.lock();
        let _ = locked.send(());
        let _ = resume.blocking_recv();
    });
    ready.await.unwrap();
    sender
        .send(
            channels::DELTA_AVATAR,
            &[BitQuality::High as u8, 0, 0],
            false,
        )
        .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    for sequence in 0..10 {
        sender
            .send(channels::VOICE, &[sequence, 0, 0xf8, 0], false)
            .await;
        let payload = tokio::time::timeout(
            Duration::from_millis(100),
            recipient.receive_inner(|c, _| c == channels::VOICE),
        )
        .await
        .expect("avatar input blocked voice");
        assert_eq!(payload, [sender_id as u8, sequence, 0, 0xf8, 0]);
    }
    release.send(()).unwrap();
    blocker.await.unwrap();
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn unchanged_voice_recipients_preserve_queued_configuration() {
    let (state, shutdown, _) = test_server(false).await;
    let _sender = Client::connect(&state, "same-config-sender").await;
    let _recipient = Client::connect(&state, "same-config-recipient").await;
    let (sender, _) = session_for_uuid(&state, "same-config-sender");
    let (recipient, _) = session_for_uuid(&state, "same-config-recipient");
    crate::relays::install_voice_recipients(&state, sender, vec![recipient]);
    let configured = state.voice_recipient_sessions.get(&sender).unwrap().clone();
    crate::relays::install_voice_recipients(&state, sender, vec![recipient]);
    assert!(Arc::ptr_eq(
        &configured,
        &state.voice_recipient_sessions.get(&sender).unwrap()
    ));
    assert_eq!(
        state.voice_recipients.get(&sender).unwrap().as_slice(),
        [recipient]
    );
    // A real change must still invalidate old queued audio.
    crate::relays::install_voice_recipients(&state, sender, vec![]);
    assert!(!Arc::ptr_eq(
        &configured,
        &state.voice_recipient_sessions.get(&sender).unwrap()
    ));
    assert!(state.voice_recipients.get(&sender).unwrap().is_empty());
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn p2p_requests_reject_a_closing_target_before_metadata_cleanup() {
    let (state, shutdown, _) = test_server(false).await;
    let mut initiator = Client::connect(&state, "p2p-live-initiator").await;
    let _target = Client::connect(&state, "p2p-closing-target").await;
    let (initiator_peer, initiator_session) = session_for_uuid(&state, "p2p-live-initiator");
    let (target_peer, target_session) = session_for_uuid(&state, "p2p-closing-target");
    let lease = target_session.try_read_lease().unwrap();
    request_disconnect(&state, &target_session, "closing P2P target")
        .await
        .unwrap();
    assert!(
        state.authenticated_peers.contains_key(&target_peer),
        "held lease must defer metadata cleanup"
    );
    let mut writer = NetWriter::new();
    writer.put_u8(channels::P2P_SUB_REQUEST);
    basis_protocol::messages::BasisP2PSignalMessage {
        other_player_id: target_peer,
        session_token: "closing-target".into(),
        ephemeral_public_key: None,
    }
    .serialize(&mut writer)
    .unwrap();
    crate::handle_message(
        &state,
        initiator_peer,
        Some(&initiator_session),
        channels::P2P,
        DeliveryMethod::ReliableOrdered,
        Bytes::copy_from_slice(writer.as_slice()),
    )
    .await
    .unwrap();
    let response = initiator
        .receive(|channel, _| channel == channels::P2P)
        .await;
    drop(lease);
    assert_eq!(
        response[0],
        channels::P2P_SUB_CANCEL,
        "stale metadata must not arm a new P2P session"
    );
    state.shutdown().await.unwrap();
    let _ = shutdown.send(());
}

#[tokio::test]
async fn offloaded_recipient_hears_announcements_on_both_ingress_paths() {
    let (state, _shutdown, _) = test_server(false).await;
    state.permissions.add_user_to_group("listener", "moderator");
    let mut sender = Client::connect(&state, "announcer").await;
    let mut listener = Client::connect(&state, "listener").await;
    let source = peer_by_uuid(&state, "announcer").unwrap();
    let target = peer_by_uuid(&state, "listener").unwrap();
    listener
        .admin(AdminRequestMode::EnableAnnounceMode, |w| w.put_u16(source))
        .await;
    sender
        .receive(|c, p| c == channels::ADMIN && admin_mode(p, AdminRequestMode::EnableAnnounceMode))
        .await;
    state
        .p2p_broker
        .offloaded_pairs()
        .insert(crate::p2p::pack_pair(source, target), ());

    for reliable in [false, true] {
        let frame = [u8::from(reliable), 0, 0xf8, 0];
        sender.send(channels::SHOUT_VOICE, &frame, reliable).await;
        let received = listener.receive(|c, _| c == channels::SHOUT_VOICE).await;
        assert_eq!(received, [source.to_le_bytes().as_slice(), &frame].concat());
        assert!(state.p2p_broker.is_offloaded(source, target));
    }
    state.shutdown().await.unwrap();
}

#[tokio::test]
async fn closing_session_keyframe_request_is_not_a_protocol_error() {
    let (state, _shutdown, _) = test_server(false).await;
    let _client = Client::connect(&state, "closing-uplink").await;
    let (peer, session) = session_for_uuid(&state, "closing-uplink");
    // A worker can already have admitted the delta when teardown closes the send gate.
    let lease = session.try_read_lease().unwrap();
    request_disconnect(&state, &session, "closing uplink")
        .await
        .unwrap();
    assert!(session.try_read_lease().is_none());
    assert!(state.peer_runtime(peer).is_some());
    state.statistics.set_enabled(true);
    let before = state.statistics.snapshot().protocol_errors;
    let ingest = |payload: &[u8]| {
        crate::ingest_avatar(
            &state,
            peer,
            Some(&session),
            channels::DELTA_AVATAR,
            payload,
        )
    };
    let high = BitQuality::High as u8;
    assert!(!ingest(&[high, 43, 42]));
    assert_eq!(state.statistics.snapshot().protocol_errors, before);
    // A malformed delta still counts even when no reply can be sent.
    assert!(!ingest(&[high, 43]));
    assert_eq!(state.statistics.snapshot().protocol_errors, before + 1);
    drop(lease);
    state.shutdown().await.unwrap();
}

#[tokio::test]
async fn realtime_delta_requests_a_keyframe_and_charges_each_upload_once() {
    let (state, _shutdown, _) = test_server(false).await;
    let mut client = Client::connect(&state, "delta-sender").await;
    state.statistics.set_enabled(true);
    let before = state.statistics.snapshot();
    let uploads = state.upload_budget_snapshot();
    let quality = BitQuality::High;
    let mut full = vec![0; 1 + quality.payload_len()];
    full[0] = 42;
    let mut delta = vec![quality as u8, 43, full[0]];
    delta.extend(
        basis_protocol::avatar_delta::build_delta(&full[1..], &full[1..], quality).unwrap(),
    );

    client.send(channels::DELTA_AVATAR, &delta, false).await;
    let request = client.receive(|c, _| c == channels::DELTA_AVATAR).await;
    assert_eq!(request, [channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST]);

    // Each arrival wakes an idle worker. Wait for the keyframe before retrying
    // the delta, so the test does not depend on UDP arrival order.
    for (expected, channel, bytes) in [
        (1, channels::PLAYER_AVATAR_HIGH, &full),
        (2, channels::DELTA_AVATAR, &delta),
    ] {
        client.send(channel, bytes, false).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while state.statistics.snapshot().avatar_processed < before.avatar_processed + expected
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    let stats = state.statistics.snapshot();
    assert_eq!(stats.avatar_received - before.avatar_received, 3);
    assert_eq!(stats.avatar_rejected - before.avatar_rejected, 1);
    assert_eq!(stats.protocol_errors, before.protocol_errors);
    let after = state.upload_budget_snapshot();
    assert_eq!(after.accepted_messages - uploads.accepted_messages, 3);
    assert_eq!(
        after.accepted_bytes - uploads.accepted_bytes,
        (full.len() + 2 * delta.len()) as u64
    );
    state.shutdown().await.unwrap();
}
