//! Dispatch the authenticated application channel after admission checks.
//! Keep large, infrequent futures off the per-packet path.
use super::*;
use crate::relays::{
    handle_statistics_request, relay_avatar_generic, relay_event, relay_shout_voice_message,
    update_voice_recipients, update_voice_recipients_bitfield,
};

mod persistence;
mod player;
mod resources;
mod sharing;

/// Dispatch a client protocol message, applying channel-specific authorization
/// before invoking player storage or other application services.
pub(super) async fn handle_message(
    state: &ServerState,
    peer: PeerId,
    session: Option<&PeerSession>,
    channel: u8,
    delivery: DeliveryMethod,
    payload: Bytes,
) -> Result<()> {
    state.statistics.record_inbound_packets(1);
    if channel != channels::AUTH_IDENTITY && !state.authenticated_peers.contains_key(&peer) {
        return Ok(());
    }
    let is_avatar = channels::PLAYER_AVATAR_QUALITY_CHANNELS.contains(&channel)
        || channel == channels::DELTA_AVATAR;
    if is_avatar && !state.avatar_sync.is_player_registered(peer) {
        return Ok(());
    }
    if upload_budget::is_data(channel, &payload) {
        let image = matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER)
            && is_image_scene_upload(state, &payload);
        if image {
            state.upload_budget.exempt_image(payload.len());
        } else if let Err(reason) = state.upload_budget.admit_upload(
            &state.authenticated_peers,
            peer,
            session,
            payload.len(),
            delivery,
        ) {
            if reason == upload_budget::UploadRejection::RateLimited
                && !upload_budget::best_effort(delivery)
            {
                if let Some(session) = session {
                    request_disconnect(
                        state,
                        session,
                        "Application upload rate limit exceeded (MaxUploadBytesPerSecondPerPlayer)",
                    )
                    .await?;
                }
            }
            return Ok(());
        }
    }
    if is_avatar {
        ingest_avatar(state, peer, session, channel, &payload);
        return Ok(());
    }
    match channel {
        channels::AUTH_IDENTITY => {
            Box::pin(session_lifecycle::verify_identity(
                state, peer, session, &payload,
            ))
            .await?
        }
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
            Box::pin(admin::handle_admin_message(state, peer, payload)).await?;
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
        channels::VOICE | channels::VOICE_LARGE | channels::SHOUT_VOICE => {
            let shout = channel == channels::SHOUT_VOICE;
            if realtime::voice_allowed(state, peer, shout) {
                if shout {
                    relay_shout_voice_message(state, peer, &payload).await;
                } else {
                    relay_voice_message(state, peer, &payload).await;
                }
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
        channels::SERVER_BOUND
        | channels::PLUGIN_RELIABLE
        | channels::PLUGIN_SEQUENCED
        | channels::PLUGIN_UNRELIABLE => {
            if let Some(session) = session {
                if !state
                    .messages
                    .dispatch(session, channel, delivery, &payload)
                {
                    state.statistics.record_protocol_errors(1);
                }
            }
        }
        _ => {
            state.statistics.record_protocol_errors(1);
            warn!("unknown channel {channel} from peer {peer}");
        }
    }
    Ok(())
}
