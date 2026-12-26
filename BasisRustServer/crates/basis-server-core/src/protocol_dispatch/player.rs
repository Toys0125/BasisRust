//! Player identity, appearance and social messages.
use super::*;

pub(super) async fn verify_identity(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    payload: &[u8],
) -> Result<()> {
    let Some(session) = session else {
        return Ok(());
    };
    if let Some((_, pending)) = state
        .pending_identity
        .remove_if(&peer, |_, pending| pending.session.same_connection(session))
    {
        if pending.expires_at <= Instant::now() {
            disconnect_admission(state, session, "Authentication timeout").await;
            return Ok(());
        }
        if !pending.session.same_connection(session) {
            return Ok(());
        }
        let identity_check = (|| -> Result<()> {
            let mut reader = NetReader::new(payload);
            let response =
                DidResponse::deserialize(&mut reader).context("malformed identity response")?;
            anyhow::ensure!(
                reader.remaining() == 0,
                "trailing bytes in identity response"
            );
            let verifying_key =
                did_key_verifying_key(&pending.ready.player_meta_data_message.player_uuid)?;
            response.verify(&pending.transcript, &verifying_key)
        })();
        if let Err(error) = identity_check {
            disconnect_admission(
                state,
                session,
                &format!("Identity verification failed: {error}"),
            )
            .await;
            return Ok(());
        }
        finalize_accept(state, session, pending.ready, true).await?;
    }
    Ok(())
}

pub(super) async fn chat(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    if admin_runtime::is_text_muted(state, peer) {
        return Ok(());
    }
    if state.config.read().text_chat_locked
        && !peer_has_permission(
            state,
            peer,
            basis_server_permissions::nodes::CHAT_LOCK_BYPASS,
        )
    {
        return Ok(());
    }
    let mut reader = NetReader::new(payload);
    let chat = ChatMessage::deserialize(&mut reader)?;
    let message = ServerChatMessage {
        player_id: peer,
        chat_message: chat,
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    state
        .broadcast(
            channels::CHAT,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
            None,
        )
        .await;
    Ok(())
}

pub(super) async fn change_avatar(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let kind = reader.get_u8()?;
    match kind {
        channels::AVATAR_CHANGE_KIND_FULL => {
            let avatar =
                basis_protocol::messages::ClientAvatarChangeMessage::deserialize(&mut reader)?;
            if state.config.read().avatars_locked
                && !peer_has_permission(
                    state,
                    peer,
                    basis_server_permissions::nodes::RESOURCE_LOCK_BYPASS_AVATAR,
                )
            {
                return Ok(());
            }
            let updated_ready =
                if let Some(mut peer_state) = state.authenticated_peers.get_mut(&peer) {
                    peer_state.ready.client_avatar_change_message = avatar.clone();
                    Some(peer_state.ready.clone())
                } else {
                    None
                };
            if let Some(ready) = updated_ready {
                state.join_broadcast.lock().update_peer_ready(peer, ready)?;
            }
            let message = ServerAvatarChangeMessage {
                player_id: peer,
                client_avatar_change_message: avatar,
            };
            let mut writer = NetWriter::new();
            writer.put_u8(channels::AVATAR_CHANGE_KIND_FULL);
            message.serialize(&mut writer)?;
            state
                .broadcast(
                    channels::AVATAR_CHANGE_MESSAGE,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        channels::AVATAR_CHANGE_KIND_BODY_FIT => {
            let body_fit = ClientBodyFitMessage::deserialize(&mut reader)?;
            let updated_ready = if let Some(mut peer_state) =
                state.authenticated_peers.get_mut(&peer)
            {
                peer_state.ready.client_avatar_change_message.arm_scale = body_fit.arm_scale;
                peer_state.ready.client_avatar_change_message.leg_scale = body_fit.leg_scale;
                peer_state.ready.client_avatar_change_message.torso_scale = body_fit.torso_scale;
                Some(peer_state.ready.clone())
            } else {
                None
            };
            if let Some(ready) = updated_ready {
                state.join_broadcast.lock().update_peer_ready(peer, ready)?;
            }
            let message = ServerBodyFitMessage {
                player_id: peer,
                body_fit,
            };
            let mut writer = NetWriter::new();
            writer.put_u8(channels::AVATAR_CHANGE_KIND_BODY_FIT);
            message.serialize(&mut writer)?;
            state
                .broadcast(
                    channels::AVATAR_CHANGE_MESSAGE,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        _ => {
            state.statistics.record_protocol_errors(1);
            warn!("unknown avatar change kind {kind} from peer {peer}");
        }
    }
    Ok(())
}

pub(super) async fn pip_state(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = ClientCameraPipStateMessage::deserialize(&mut reader)?;
    let response = state.pip.state_change(peer, request);
    let mut writer = NetWriter::new();
    response.serialize(&mut writer)?;
    state
        .broadcast(
            channels::CAMERA_PIP_STATE,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
            Some(peer),
        )
        .await;
    Ok(())
}

pub(super) async fn pip_position(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = ClientCameraPipPositionMessage::deserialize(&mut reader)?;
    if let Some(response) = state.pip.position_update(peer, request) {
        let mut writer = NetWriter::new();
        response.serialize(&mut writer)?;
        state
            .broadcast(
                channels::CAMERA_PIP_POSITION,
                DeliveryMethod::Sequenced,
                writer.as_slice(),
                Some(peer),
            )
            .await;
    }
    Ok(())
}

pub(super) async fn signal(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let peers = state.authenticated_peers.clone();
    let transport = state.transport.clone();
    let (nat_enabled, direct_connect_locked) = {
        let config = state.config.read();
        (config.nat_punch_enabled, config.direct_connect_locked)
    };
    let direct_connect_allowed = nat_enabled
        && (!direct_connect_locked
            || peer_has_permission(
                state,
                peer,
                basis_server_permissions::nodes::MODERATION_GLOBAL_LOCK,
            ));
    state
        .p2p_broker
        .handle_signal(
            &state.transport,
            peer,
            payload,
            direct_connect_allowed,
            move |id| {
                // Metadata can outlive a closing connection while its
                // outstanding handlers drain; it alone is not admission.
                peers.get(&id).is_some_and(|peer| {
                    peer.session.as_ref().is_some_and(|session| {
                        transport.is_current_session(session) && session.try_read_lease().is_some()
                    })
                })
            },
        )
        .await;
    Ok(())
}
