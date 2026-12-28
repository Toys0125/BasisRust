//! Targeted and room-wide avatar and locomotion commands.
use super::*;
use crate::has_protection_permission;

pub(super) async fn handle_force_avatar(
    state: &ServerState,
    moderator: PeerId,
    reader: &mut NetReader<'_>,
    all: bool,
) -> Result<()> {
    let target = if all { None } else { Some(reader.get_u16()?) };
    let url = reader.get_string()?;
    let password = reader.get_string()?;
    let embedded_source = reader.get_u8()?;
    if url.is_empty() {
        send_admin_text(state, moderator, "Avatar url invalid").await?;
        return Ok(());
    }

    let mut writer = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::ForceAvatarApply,
    }
    .serialize(&mut writer)?;
    writer.put_u16(moderator);
    writer.put_string(&url)?;
    writer.put_string(&password)?;
    writer.put_u8(embedded_source);
    let payload = writer.into_vec();

    if let Some(target) = target {
        if !state.authenticated_peers.contains_key(&target) {
            send_admin_text(state, moderator, "Player not found").await?;
            return Ok(());
        }
        if has_protection_permission(state, target) {
            send_admin_text(state, moderator, "Target is protected").await?;
            return Ok(());
        }
        send_admin_payload_to_peer(state, target, payload).await?;
        send_admin_text(state, moderator, "Avatar forced on player.").await?;
        return Ok(());
    }

    send_to_eligible_players(state, moderator, payload).await?;
    send_admin_text(state, moderator, "Avatar forced on eligible players.").await?;
    Ok(())
}

pub(super) async fn handle_locomotion_override(
    state: &ServerState,
    moderator: PeerId,
    reader: &mut NetReader<'_>,
    all: bool,
) -> Result<()> {
    let target = if all { None } else { Some(reader.get_u16()?) };
    let fields = reader.get_u8()?;
    let jump_height = reader.get_f32()?;
    let walk_speed = reader.get_f32()?;
    let run_speed = reader.get_f32()?;
    let gravity = reader.get_f32()?;
    let movement_mode = reader.get_u8()?;

    let mut writer = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::LocomotionOverrideApply,
    }
    .serialize(&mut writer)?;
    writer.put_u16(moderator);
    writer.put_u8(fields);
    writer.put_f32(jump_height);
    writer.put_f32(walk_speed);
    writer.put_f32(run_speed);
    writer.put_f32(gravity);
    writer.put_u8(movement_mode);
    let payload = writer.into_vec();

    if let Some(target) = target {
        if !state.authenticated_peers.contains_key(&target) {
            send_admin_text(state, moderator, "Player not found").await?;
            return Ok(());
        }
        if target != moderator && has_protection_permission(state, target) {
            send_admin_text(state, moderator, "Target is protected").await?;
            return Ok(());
        }
        send_admin_payload_to_peer(state, target, payload).await?;
        send_admin_text(state, moderator, "Locomotion override updated.").await?;
        return Ok(());
    }

    send_to_eligible_players(state, moderator, payload).await?;
    send_admin_text(
        state,
        moderator,
        "Locomotion override updated for eligible players.",
    )
    .await?;
    Ok(())
}

async fn send_to_eligible_players(
    state: &ServerState,
    moderator: PeerId,
    payload: Vec<u8>,
) -> Result<()> {
    let targets = state
        .authenticated_peers
        .iter()
        .map(|entry| *entry.key())
        .filter(|target| *target != moderator && !has_protection_permission(state, *target))
        .collect::<Vec<_>>();
    for target in targets {
        send_admin_payload_to_peer(state, target, payload.clone()).await?;
    }
    Ok(())
}
