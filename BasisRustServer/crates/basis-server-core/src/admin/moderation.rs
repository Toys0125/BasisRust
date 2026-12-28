//! Moderation operations on authenticated players and persistent lists.
use super::identity::{moderation_target_protected, peer_session_by_uuid, peer_uuid};
use super::*;
use crate::{has_protection_permission, request_disconnect};
use unicode_general_category::{get_general_category, GeneralCategory};

pub(crate) fn is_text_muted(state: &ServerState, peer: PeerId) -> bool {
    peer_uuid(state, peer).is_some_and(|uuid| state.moderation.mute_state(&uuid).1)
}

pub(crate) fn is_voice_muted(state: &ServerState, peer: PeerId) -> bool {
    peer_uuid(state, peer).is_some_and(|uuid| state.moderation.mute_state(&uuid).0)
}

pub(super) async fn sanction(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let uuid = reader.get_string()?;
    let reason = reader.get_string()?;
    let target = if uuid.is_empty() {
        Err("UUID invalid")
    } else if reason.is_empty() {
        Err("Reason invalid")
    } else if let Some((target, target_session)) = peer_session_by_uuid(state, &uuid) {
        match target_session.try_read_lease() {
            None => Err("Player not found"),
            Some(target_lease) if !state.transport.is_current_session(&target_session) => {
                drop(target_lease);
                Err("Player not found")
            }
            Some(target_lease) if moderation_target_protected(state, &uuid) => {
                drop(target_lease);
                Err("Target is protected")
            }
            Some(target_lease) => Ok((target, target_session, target_lease)),
        }
    } else {
        Err("Player not found")
    };
    match target {
        Err(error) => send_admin_text(state, peer, error).await?,
        Ok((target, target_session, target_lease)) => {
            if mode != AdminRequestMode::Kick {
                let ip = if mode == AdminRequestMode::IpAndBan {
                    state
                        .transport
                        .peer_snapshots()
                        .into_iter()
                        .find(|p| p.id == target)
                        .map(|p| p.addr.ip().to_string())
                } else {
                    None
                };
                let moderation = state.moderation.clone();
                let ban_uuid = uuid.clone();
                let ban_reason = reason.clone();
                run_moderation_persistence(move || {
                    moderation.add_ban_with_details(ban_uuid, ban_reason, ip)
                })
                .await?;
            }
            // The target lease covers media removal and transport retirement.
            state.image_cache.lock().mark_removed(target);
            request_disconnect(state, &target_session, &reason).await?;
            drop(target_lease);
            send_admin_text(
                state,
                peer,
                &format!(
                    "Player {uuid} {}.",
                    if mode == AdminRequestMode::Kick {
                        "kicked"
                    } else {
                        "banned"
                    }
                ),
            )
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn mute(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let uuid = reader.get_string()?;
    let muted = reader.get_bool()?;
    if uuid.trim().is_empty() {
        send_admin_text(state, peer, "UUID invalid").await?;
    } else if moderation_target_protected(state, &uuid) {
        send_admin_text(state, peer, "Target is protected").await?;
    } else {
        let moderation = state.moderation.clone();
        let mute_uuid = uuid.clone();
        run_moderation_persistence(move || {
            if mode == AdminRequestMode::SetVoiceMute {
                moderation.set_voice_mute(&mute_uuid, muted)
            } else {
                moderation.set_text_mute(&mute_uuid, muted)
            }
        })
        .await?;
        send_mute_to_target(state, &uuid).await?;
        send_admin_text(
            state,
            peer,
            if muted {
                "Player muted."
            } else {
                "Player unmuted."
            },
        )
        .await?;
    }
    send_mute_result(state, peer, &uuid).await?;
    Ok(())
}

pub(super) async fn announce(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let target = reader.get_u16()?;
    if state.authenticated_peers.contains_key(&target) {
        let enabled = matches!(
            mode,
            AdminRequestMode::EnableAnnounceMode | AdminRequestMode::EnableShoutMode
        );
        let set = if matches!(
            mode,
            AdminRequestMode::EnableAnnounceMode | AdminRequestMode::DisableAnnounceMode
        ) {
            &state.admin_runtime.announcing
        } else {
            &state.admin_runtime.shouting
        };
        if enabled {
            set.write().insert(target);
        } else {
            set.write().remove(&target);
        }
        broadcast_admin_payload(state, mode_payload(mode, target, peer)).await;
    }
    Ok(())
}

pub(super) async fn change_allowlist(
    state: &ServerState,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    if let Ok(uuid) = reader.get_string() {
        let moderation = state.moderation.clone();
        run_moderation_persistence(move || {
            if mode == AdminRequestMode::AddAllowlist {
                moderation.add_whitelist(uuid)
            } else {
                moderation.remove_whitelist(&uuid).map(|_| ())
            }
        })
        .await?;
    }
    Ok(())
}

async fn run_moderation_persistence<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(operation)
        .await
        .context("moderation persistence worker failed")?
}

pub(super) async fn send_mute_to_target(state: &ServerState, uuid: &str) -> Result<()> {
    if let Some(target) = peer_by_uuid(state, uuid) {
        let (voice, text) = state.moderation.mute_state(uuid);
        let mut writer = NetWriter::new();
        AdminRequest {
            mode: AdminRequestMode::MuteStateApply,
        }
        .serialize(&mut writer)?;
        writer.put_bool(voice);
        writer.put_bool(text);
        send_admin_payload_to_peer(state, target, writer.into_vec()).await?;
    }
    Ok(())
}

pub(super) async fn send_mute_result(state: &ServerState, peer: PeerId, uuid: &str) -> Result<()> {
    let (voice, text) = state.moderation.mute_state(uuid);
    let mut writer = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::MuteStateResult,
    }
    .serialize(&mut writer)?;
    writer.put_string(uuid)?;
    writer.put_bool(voice);
    writer.put_bool(text);
    send_admin_payload_to_peer(state, peer, writer.into_vec()).await
}

pub(super) fn sanitize_display_name(name: &str) -> String {
    name.chars()
        .filter(|ch| {
            // BasisVR checks UTF-16 char categories; supplementary scalars are surrogates there.
            let is_format =
                ch.len_utf16() == 1 && get_general_category(*ch) == GeneralCategory::Format;
            !(ch.is_control()
                || is_format
                || matches!(
                    ch,
                    '\u{115f}' | '\u{1160}' | '\u{3164}' | '\u{ffa0}' | '\u{2800}' | '\u{180e}'
                ))
        })
        .map(|ch| if ch.is_whitespace() { ' ' } else { ch })
        .collect::<String>()
        .trim()
        .to_string()
}

pub(super) async fn handle_rename(
    state: &ServerState,
    peer: PeerId,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let target = reader.get_u16()?;
    let name = sanitize_display_name(&reader.get_string()?);
    if name.is_empty() {
        send_admin_text(state, peer, "Name invalid").await?;
    } else if !state.authenticated_peers.contains_key(&target) {
        send_admin_text(state, peer, "Player not found").await?;
    } else if target != peer && has_protection_permission(state, target) {
        send_admin_text(state, peer, "Target is protected").await?;
    } else {
        if let Some(mut target_peer) = state.authenticated_peers.get_mut(&target) {
            target_peer.metadata.player_display_name = name.clone();
            target_peer
                .ready
                .player_meta_data_message
                .player_display_name = name.clone();
            state
                .join_broadcast
                .lock()
                .update_peer_ready(target, target_peer.ready.clone())?;
        }
        let mut writer = NetWriter::new();
        AdminRequest {
            mode: AdminRequestMode::RenamePlayer,
        }
        .serialize(&mut writer)?;
        writer.put_u16(target);
        writer.put_string(&name)?;
        writer.put_u16(peer);
        broadcast_admin_payload(state, writer.into_vec()).await;
        send_admin_text(
            state,
            peer,
            &format!("Player {target} renamed to '{name}'."),
        )
        .await?;
    }
    Ok(())
}
