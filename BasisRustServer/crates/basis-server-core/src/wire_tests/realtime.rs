use crate::{
    peer_by_uuid, request_disconnect,
    test_support::{session_for_uuid, test_server, Client},
};
use basis_protocol::{avatar::BitQuality, channels, io::NetWriter, messages::BasisSerialize};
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
    crate::install_voice_recipients(&state, sender, vec![recipient]);
    let configured = state.voice_recipient_sessions.get(&sender).unwrap().clone();
    crate::install_voice_recipients(&state, sender, vec![recipient]);
    assert!(Arc::ptr_eq(
        &configured,
        &state.voice_recipient_sessions.get(&sender).unwrap()
    ));
    assert_eq!(
        state.voice_recipients.get(&sender).unwrap().as_slice(),
        [recipient]
    );
    // A real change must still invalidate old queued audio.
    crate::install_voice_recipients(&state, sender, vec![]);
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
        false,
        false,
        false,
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
