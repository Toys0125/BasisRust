//! Dispatch the authenticated application channel after admission checks.
//! Keep large, infrequent futures off the per-packet path.
use super::*;

mod persistence;
mod player;
mod resources;
mod sharing;

#[allow(clippy::too_many_arguments)]
/// Dispatch a client protocol message, applying channel-specific authorization
/// before invoking player storage or other application services.
pub(super) async fn handle_message(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    channel: u8,
    delivery: DeliveryMethod,
    payload: Bytes,
    count_inbound: bool,
    count_avatar: bool,
    upload_admitted: bool,
) -> Result<()> {
    if count_inbound {
        state.statistics.record_inbound_packets(1);
    }
    if channel != channels::AUTH_IDENTITY && !state.authenticated_peers.contains_key(&peer) {
        if count_avatar {
            state.statistics.record_avatar_rejected(1);
        }
        return Ok(());
    }
    if (channels::PLAYER_AVATAR_QUALITY_CHANNELS.contains(&channel)
        || channel == channels::DELTA_AVATAR)
        && !state.avatar_sync.is_player_registered(peer)
    {
        if count_avatar {
            state.statistics.record_avatar_rejected(1);
        }
        return Ok(());
    }
    if !upload_admitted && upload_budget::is_data(channel, &payload) {
        let image = matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER)
            && is_image_scene_upload(state, &payload);
        if image {
            state.upload_budget.exempt_image(payload.len());
        } else {
            let bucket = state.authenticated_peers.get(&peer).and_then(|connected| {
                let matches = match (session, connected.session.as_ref()) {
                    (Some(expected), Some(current)) => current.same_connection(expected),
                    (None, None) => true,
                    _ => false,
                };
                matches.then(|| connected.upload_bucket.clone())
            });
            let Some(bucket) = bucket else {
                return Ok(());
            };
            if !state.upload_budget.admit(&bucket, payload.len(), delivery) {
                if !upload_budget::best_effort(delivery) {
                    if let Some(session) = session {
                        request_disconnect(state, session, "Application upload rate limit exceeded (MaxUploadBytesPerSecondPerPlayer)").await?;
                    }
                }
                return Ok(());
            }
        }
    }
    match channel {
        channels::AUTH_IDENTITY => {
            Box::pin(player::verify_identity(state, peer, session, &payload)).await?
        }
        channels::PLAYER_AVATAR_VERY_LOW
        | channels::PLAYER_AVATAR_VERY_LOW_ADDITIONAL
        | channels::PLAYER_AVATAR_LOW
        | channels::PLAYER_AVATAR_LOW_ADDITIONAL
        | channels::PLAYER_AVATAR_MEDIUM
        | channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL
        | channels::PLAYER_AVATAR_HIGH
        | channels::PLAYER_AVATAR_HIGH_ADDITIONAL
        | channels::PLAYER_AVATAR_VERY_LOW_LARGE
        | channels::PLAYER_AVATAR_VERY_LOW_ADDITIONAL_LARGE
        | channels::PLAYER_AVATAR_LOW_LARGE
        | channels::PLAYER_AVATAR_LOW_ADDITIONAL_LARGE
        | channels::PLAYER_AVATAR_MEDIUM_LARGE
        | channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL_LARGE
        | channels::PLAYER_AVATAR_HIGH_LARGE
        | channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE => {
            let strip_additional = state.global_state.read().additional_avatar_data_lock
                && channels::channel_has_additional_data(channel);
            let ingest_channel = if strip_additional {
                channel - 1
            } else {
                channel
            };
            let quality = match channels::quality_from_channel(channel) {
                0 => BitQuality::VeryLow,
                1 => BitQuality::Low,
                2 => BitQuality::Medium,
                _ => BitQuality::High,
            };
            let ingest_payload = if strip_additional {
                let end = (1 + quality.payload_len()).min(payload.len());
                &payload[..end]
            } else {
                payload.as_ref()
            };
            if ingest_payload.is_empty() {
                if count_avatar {
                    state.statistics.record_avatar_rejected(1);
                }
                return Ok(());
            }
            match state.avatar_sync.upsert_from_channel_payload(
                peer,
                ingest_channel,
                ingest_payload,
            ) {
                Ok(()) => {
                    if quality == BitQuality::High {
                        capture_uplink_delta_baseline(state, peer, ingest_payload);
                    }
                    if count_avatar {
                        state.statistics.record_avatar_processed(1);
                    }
                }
                Err(err) => {
                    state.statistics.record_protocol_errors(1);
                    if count_avatar {
                        state.statistics.record_avatar_rejected(1);
                    }
                    warn!("invalid avatar update from peer {peer}: {err}");
                }
            }
        }
        channels::DELTA_AVATAR => match handle_uplink_avatar_delta(state, peer, &payload).await {
            Ok(true) => {
                if count_avatar {
                    state.statistics.record_avatar_processed(1);
                }
            }
            Ok(false) => {
                if count_avatar {
                    state.statistics.record_avatar_rejected(1);
                }
            }
            Err(err) => {
                state.statistics.record_protocol_errors(1);
                if count_avatar {
                    state.statistics.record_avatar_rejected(1);
                }
                warn!("invalid avatar delta from peer {peer}: {err}");
            }
        },
        channels::CHAT => player::chat(state, peer, &payload).await?,
        channels::AVATAR_CHANGE_MESSAGE => {
            Box::pin(player::change_avatar(state, peer, &payload)).await?
        }
        channels::NET_ID_ASSIGN => resources::assign_net_id(state, peer, &payload).await?,
        channels::LOAD_RESOURCE => resources::load(state, peer, &payload).await?,
        channels::UNLOAD_RESOURCE => resources::unload(state, peer, &payload).await?,
        channels::MODIFY_RESOURCE => resources::modify(state, peer, &payload).await?,
        channels::PRELOAD_READY => resources::preload_ready(state, peer, &payload).await?,
        channels::GET_CURRENT_OWNER_REQUEST => resources::get_owner(state, peer, &payload).await?,
        channels::CHANGE_CURRENT_OWNER_REQUEST => {
            resources::change_owner(state, peer, &payload).await?
        }
        channels::REMOVE_CURRENT_OWNER_REQUEST => {
            resources::remove_owner(state, peer, &payload).await?
        }
        channels::STORAGE => Box::pin(persistence::storage(state, peer, &payload)).await?,
        channels::CONTENT_SHARE => Box::pin(sharing::content_share(state, peer, &payload)).await?,
        channels::CAMERA_PIP_STATE => player::pip_state(state, peer, &payload).await?,
        channels::CAMERA_PIP_POSITION => player::pip_position(state, peer, &payload).await?,
        channels::ADMIN => {
            Box::pin(handle_admin_message(state, peer, &payload)).await?;
        }
        channels::P2P => player::signal(state, peer, &payload).await?,
        channels::SERVER_STATISTICS => {
            handle_statistics_request(state, peer, &payload).await?;
        }
        channels::AUDIO_RECIPIENTS => {
            update_voice_recipients(state, peer, &payload, false, false).await?;
        }
        channels::AUDIO_RECIPIENTS_LARGE => {
            update_voice_recipients(state, peer, &payload, true, false).await?;
        }
        channels::AUDIO_RECIPIENTS_INVERTED => {
            update_voice_recipients(state, peer, &payload, false, true).await?;
        }
        channels::AUDIO_RECIPIENTS_INVERTED_LARGE => {
            update_voice_recipients(state, peer, &payload, true, true).await?;
        }
        channels::AUDIO_RECIPIENTS_BITFIELD => {
            update_voice_recipients_bitfield(state, peer, &payload);
        }
        channels::VOICE | channels::VOICE_LARGE => {
            if admin_runtime::is_voice_muted(state, peer) {
                return Ok(());
            }
            if !state.global_state.read().voice_chat_locked
                || peer_has_permission(
                    state,
                    peer,
                    basis_server_permissions::nodes::VOICE_LOCK_BYPASS,
                )
            {
                relay_voice_message(state, peer, &payload).await;
            }
        }
        channels::SHOUT_VOICE => {
            if admin_runtime::is_voice_muted(state, peer)
                || !state.admin_runtime.is_announcing(peer)
            {
                return Ok(());
            }
            if !state.global_state.read().voice_chat_locked
                || peer_has_permission(
                    state,
                    peer,
                    basis_server_permissions::nodes::VOICE_LOCK_BYPASS,
                )
            {
                relay_shout_voice_message(state, peer, &payload).await;
            }
        }
        channels::AVATAR => {
            relay_avatar_generic(state, peer, delivery, channels::AVATAR, &payload).await?;
        }
        channels::DIRECT_AVATAR_SERVER => {
            relay_avatar_generic(
                state,
                peer,
                delivery,
                channels::DIRECT_AVATAR_SERVER,
                &payload,
            )
            .await?;
        }
        channels::SCENE => {
            relay_scene_generic(state, peer, delivery, channels::SCENE, &payload).await?;
        }
        channels::DIRECT_SCENE_SERVER => {
            relay_scene_generic(
                state,
                peer,
                delivery,
                channels::DIRECT_SCENE_SERVER,
                &payload,
            )
            .await?;
        }
        channels::EVENTS => {
            relay_event(state, peer, &payload).await?;
        }
        channels::REGISTRY_CONTROL => {
            let mut reader = NetReader::new(&payload);
            if reader.get_u8()? == channels::REGISTRY_SUB_SUBSCRIBE {
                let subscription = BasisMessageSubscribe::deserialize(&mut reader)?;
                if let Some(runtime) = state.peer_runtime(peer) {
                    runtime.subscribe(subscription.ids);
                }
            }
        }
        channels::SERVER_BOUND => {
            state
                .broadcast(channel, delivery, &payload, Some(peer))
                .await;
        }
        _ => {
            state.statistics.record_protocol_errors(1);
            warn!("unknown channel {channel} from peer {peer}");
        }
    }
    Ok(())
}
