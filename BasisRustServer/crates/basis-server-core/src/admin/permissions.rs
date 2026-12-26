//! Permission snapshots, bounded queries and incremental metadata updates.
use super::identity::same_permission_identity;
use super::*;
use crate::rate_limit::RateLimit;
use basis_protocol::messages::ServerMetaDataMessage;
use std::time::{Duration, Instant};

pub(super) const QUERY_LIMIT: RateLimit = RateLimit::new(10.0, 60.0);

async fn sync_permission_changes(state: &ServerState) -> Result<()> {
    let changes = state.permissions.take_changes();
    if changes.is_empty() && state.admin_runtime.permission_retries.lock().is_empty() {
        return Ok(());
    }
    let all = changes.iter().any(Option::is_none);
    let mut targets = state
        .authenticated_peers
        .iter()
        .filter_map(|p| {
            (all || changes
                .iter()
                .flatten()
                .any(|uuid| same_permission_identity(uuid, &p.metadata.player_uuid)))
            .then_some(*p.key())
        })
        .collect::<HashSet<_>>();
    targets.extend(std::mem::take(
        &mut *state.admin_runtime.permission_retries.lock(),
    ));
    for target in targets {
        if let Err(err) = send_permission_metadata(state, target).await {
            warn!("permission update for peer {target} failed: {err:#}");
            if state.authenticated_peers.contains_key(&target) {
                state.admin_runtime.permission_retries.lock().insert(target);
            }
        }
    }
    Ok(())
}

async fn send_permission_metadata(state: &ServerState, peer: PeerId) -> Result<()> {
    let Some(metadata) = state
        .authenticated_peers
        .get(&peer)
        .map(|p| p.metadata.clone())
    else {
        return Ok(());
    };
    let config = state.config.read().clone();
    let uuid = &metadata.player_uuid;
    let message = ServerMetaDataMessage {
        allowed_permissions: state.permissions.allowed_rules(uuid),
        denied_permissions: state.permissions.denied_rules(uuid),
        client_meta_data_message: metadata,
        sync_interval: config.bsrsmillisecond_default_interval,
        base_multiplier: config.bsrbase_multiplier,
        increase_rate: config.bsrsincrease_rate,
        slowest_send_rate: config.bsrslowest_send_rate,
        peer_limit: config.peer_limit,
        uplink_delta_enabled: config.enable_uplink_avatar_delta,
        image_share_egress_megabits_per_second: config.image_share_egress_megabits_per_second,
        image_pickup_range_meters: config.image_pickup_range_meters.max(0.0),
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    state
        .transport
        .send(
            peer,
            channels::META_DATA,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
        )
        .await?;
    Ok(())
}

pub(super) async fn handle_query(
    state: &ServerState,
    peer: PeerId,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let target = reader.get_u16()?;
    let kind = reader.get_u8()?;
    let value = reader.get_string()?;
    let now = Instant::now();
    if !state
        .admin_runtime
        .queries
        .lock()
        .entry(peer)
        .or_insert_with(|| QUERY_LIMIT.full_bucket(now))
        .consume_one(QUERY_LIMIT, now)
    {
        return Ok(());
    }
    let valid = !value.trim().is_empty() && value.encode_utf16().count() <= 128;
    let (found, held) = if valid {
        if let (Some(requester), Some(target_peer)) = (
            state.authenticated_peers.get(&peer),
            state.authenticated_peers.get(&target),
        ) {
            let requester_uuid = requester.metadata.player_uuid.as_str();
            let target_uuid = target_peer.metadata.player_uuid.as_str();
            let is_self = same_permission_identity(requester_uuid, target_uuid);
            let can_query = is_self
                || state.permissions.has(
                    requester_uuid,
                    basis_server_permissions::nodes::PERMISSIONS_VIEW,
                );
            let held = can_query
                && if kind == 1 {
                    state.permissions.is_in_group(target_uuid, &value)
                } else {
                    state.permissions.has(target_uuid, &value)
                };
            (can_query, held)
        } else {
            (false, false)
        }
    } else {
        (false, false)
    };
    let mut writer = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::QueryPermissionResult,
    }
    .serialize(&mut writer)?;
    writer.put_u16(target);
    writer.put_u8(kind);
    writer.put_string(if valid { &value } else { "" })?;
    writer.put_bool(held);
    writer.put_bool(found);
    send_admin_payload_to_peer(state, peer, writer.into_vec()).await
}

pub(super) async fn edit(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let Ok(subject) = reader.get_string() else {
        return Ok(());
    };
    match mode {
        AdminRequestMode::CreateGroup => {
            state.permissions.get_or_create_group(&subject);
        }
        AdminRequestMode::DeleteGroup => {
            state.permissions.delete_group(&subject);
        }
        _ => {
            let (Ok(value), Ok(add)) = (reader.get_string(), reader.get_bool()) else {
                return Ok(());
            };
            let permissions = &state.permissions;
            match (mode, add) {
                (AdminRequestMode::SetUserGroup, true) => {
                    permissions.add_user_to_group(&subject, &value);
                }
                (AdminRequestMode::SetUserGroup, false) => {
                    permissions.remove_user_from_group(&subject, &value);
                }
                (AdminRequestMode::SetUserNode, true) => {
                    permissions.add_user_node(&subject, &value);
                }
                (AdminRequestMode::SetUserNode, false) => {
                    permissions.remove_user_node(&subject, &value);
                }
                (AdminRequestMode::SetGroupNode, true) => {
                    permissions.add_group_node(&subject, &value);
                }
                (AdminRequestMode::SetGroupNode, false) => {
                    permissions.remove_group_node(&subject, &value);
                }
                (AdminRequestMode::SetGroupParent, true) => {
                    permissions.add_group_parent(&subject, &value);
                }
                (AdminRequestMode::SetGroupParent, false) => {
                    permissions.remove_group_parent(&subject, &value);
                }
                _ => unreachable!("only permission edits are routed here"),
            }
        }
    }
    send_admin_text(state, peer, "Permission updated").await
}

pub(super) async fn send_permissions_snapshot(state: &ServerState, peer_id: PeerId) -> Result<()> {
    let snapshot = state.permissions.snapshot();
    let mut writer = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::GetPermissions,
    }
    .serialize(&mut writer)?;
    writer.put_i32(snapshot.groups.len() as i32);
    for group in snapshot.groups.values() {
        writer.put_string(&group.name)?;
        writer.put_i32(group.nodes.len() as i32);
        for node in &group.nodes {
            writer.put_string(node)?;
        }
        writer.put_i32(group.parents.len() as i32);
        for parent in &group.parents {
            writer.put_string(parent)?;
        }
    }
    writer.put_i32(snapshot.users.len() as i32);
    for user in snapshot.users.values() {
        writer.put_string(&user.uuid)?;
        writer.put_i32(user.groups.len() as i32);
        for group in &user.groups {
            writer.put_string(group)?;
        }
        writer.put_i32(user.nodes.len() as i32);
        for node in &user.nodes {
            writer.put_string(node)?;
        }
    }
    send_admin_payload_to_peer(state, peer_id, writer.into_vec()).await?;
    Ok(())
}

pub(crate) fn spawn_permission_updates(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = state.shutdown_signal();
        while shutdown.wait_for_timer(interval.tick()).await {
            if let Err(err) = sync_permission_changes(&state).await {
                warn!("permission update failed: {err:#}");
            }
            if let Err(err) = state.permissions.save_if_due() {
                warn!("permission save failed: {err:#}");
            }
        }
        if let Err(err) = state.permissions.flush_pending_save() {
            warn!("permission shutdown save failed: {err:#}");
        }
    })
}
