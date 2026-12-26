//! Server-side admin dispatch, moderation and policy.
mod identity;
mod library;
mod logs;
mod moderation;
mod permissions;
mod players;
mod policy;
mod settings;
#[cfg(test)]
pub(crate) mod tests;
mod wire;

use crate::{peer_has_permission, rate_limit::TokenBucket, ServerState};
use anyhow::{Context, Result};
use basis_protocol::{
    channels,
    config::{BasisUserRestrictionMode, ServerConfig},
    io::{NetReader, NetWriter},
    messages::{AdminRequest, AdminRequestMode, BasisDeserialize, BasisSerialize},
};
use basis_server_admin::{GlobalState, LocomotionPolicy};
use basis_server_resources::DefaultLibrary;
use basis_transport::{DeliveryMethod, PeerId};
use bytes::Bytes;
pub(super) use identity::peer_by_uuid;
pub(super) use moderation::{is_text_muted, is_voice_muted};
use parking_lot::{Mutex, RwLock};
pub(super) use permissions::sync_permission_changes;
use policy::Action;
use settings::Setting;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};
use tracing::warn;
pub(super) use wire::send_admin_text;
use wire::{broadcast_admin_payload, mode_payload, send_admin_payload_to_peer};

#[derive(Debug)]
pub(super) struct AdminRuntime {
    queries: Mutex<HashMap<PeerId, TokenBucket>>,
    permission_retries: Mutex<HashSet<PeerId>>,
    announcing: RwLock<HashSet<PeerId>>,
    shouting: RwLock<HashSet<PeerId>>,
    pub(crate) rejoin_population: RwLock<RejoinPopulation>,
    audio: RwLock<GlobalState>,
    config_edits: tokio::sync::Mutex<()>,
    library: RwLock<DefaultLibrary>,
    library_wire: RwLock<Option<Vec<u8>>>,
    library_path: PathBuf,
}

impl AdminRuntime {
    pub(super) fn load(base_dir: &Path, config: &ServerConfig) -> Result<Self> {
        let library_path = base_dir.join(ServerConfig::DEFAULT_LIBRARY_FOLDER_NAME);
        let library = if config.has_file_support {
            DefaultLibrary::load_xml_dir(&library_path)?
        } else {
            DefaultLibrary::default()
        };
        let wire = match library.encode_library() {
            Ok(wire) => Some(wire),
            Err(error) => {
                warn!("default library loaded but cannot be broadcast: {error:#}; remove entries to fit the client packet limit");
                None
            }
        };
        Ok(Self {
            queries: Mutex::new(HashMap::new()),
            permission_retries: Mutex::new(HashSet::new()),
            announcing: RwLock::new(HashSet::new()),
            shouting: RwLock::new(HashSet::new()),
            // A server started in lockdown already has an empty capture.
            rejoin_population: RwLock::new(RejoinPopulation {
                active: config.basis_user_restriction_mode == BasisUserRestrictionMode::RejoinOnly,
                members: HashSet::new(),
            }),
            audio: RwLock::default(),
            config_edits: tokio::sync::Mutex::new(()),
            library: RwLock::new(library),
            library_wire: RwLock::new(wire),
            library_path,
        })
    }

    pub(super) fn remove_peer(&self, peer: PeerId) {
        self.queries.lock().remove(&peer);
        self.permission_retries.lock().remove(&peer);
        self.announcing.write().remove(&peer);
        self.shouting.write().remove(&peer);
        // The lockdown population deliberately survives disconnects.
    }

    pub(super) fn can_rejoin(&self, uuid: &str) -> bool {
        !uuid.is_empty()
            && self
                .rejoin_population
                .read()
                .members
                .contains(&basis_server_admin::normalize_identity(uuid))
    }

    pub(super) fn is_announcing(&self, peer: PeerId) -> bool {
        self.announcing.read().contains(&peer)
    }
}

#[derive(Debug)]
pub(crate) struct RejoinPopulation {
    // An empty capture is still active. A live refresh must not add late arrivals.
    active: bool,
    members: HashSet<String>,
}

impl RejoinPopulation {
    pub(crate) fn insert(&mut self, identity: impl AsRef<str>) {
        self.members
            .insert(basis_server_admin::normalize_identity(identity.as_ref()));
    }
}

fn update_rejoin_population(state: &ServerState, mode: BasisUserRestrictionMode, recapture: bool) {
    let mut roster = state.admin_runtime.rejoin_population.write();
    let active = mode == BasisUserRestrictionMode::RejoinOnly;
    if active && (recapture || !roster.active) {
        roster.members.clear();
        for peer in state.authenticated_peers.iter() {
            roster.insert(&peer.metadata.player_uuid);
        }
    } else if !active {
        roster.members.clear();
    }
    roster.active = active;
}

pub(super) fn refresh_rejoin_population(state: &ServerState) {
    let config = state.config.read();
    update_rejoin_population(state, config.basis_user_restriction_mode, false);
}

pub(super) async fn broadcast_live_policy(state: &ServerState) {
    let _serial = state.admin_runtime.config_edits.lock().await;
    let policy = {
        let mut config = state.config.write();
        let policy = LocomotionPolicy::from(&*config);
        policy.write_to_config(&mut config);
        policy
    };
    broadcast_admin_payload(state, Setting::Locks.current(state)).await;
    broadcast_admin_payload(state, wire::policy_payload(&policy)).await;
}

pub(super) async fn send_join_state(state: &ServerState, peer: PeerId) -> Result<()> {
    wire::send_initial_admin_state_to_peer(state, peer).await;
    send_admin_payload_to_peer(state, peer, Setting::Locomotion.current(state)).await?;
    if let Some(uuid) = identity::peer_uuid(state, peer) {
        if state.moderation.mute_state(&uuid) != (false, false) {
            moderation::send_mute_to_target(state, &uuid).await?;
        }
    }
    let modes = [
        (
            AdminRequestMode::EnableAnnounceMode,
            state
                .admin_runtime
                .announcing
                .read()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
        ),
        (
            AdminRequestMode::EnableShoutMode,
            state
                .admin_runtime
                .shouting
                .read()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
        ),
    ];
    for (mode, players) in modes {
        for target in players {
            send_admin_payload_to_peer(state, peer, mode_payload(mode, target, target)).await?;
        }
    }
    let wire = state.admin_runtime.library_wire.read().clone();
    if let Some(wire) = wire {
        state
            .transport
            .send(
                peer,
                channels::SERVER_LIBRARY,
                DeliveryMethod::ReliableOrdered,
                &wire,
            )
            .await?;
    }
    Ok(())
}

pub(super) async fn handle_admin_message(
    state: &ServerState,
    peer: PeerId,
    payload: Bytes,
) -> Result<()> {
    if !state.authenticated_peers.contains_key(&peer) {
        return Ok(());
    }
    let mut reader = NetReader::new(&payload);
    let request = AdminRequest::deserialize(&mut reader)?;
    let mode = request.mode;
    let rule = policy::rule(mode);
    if let Some(node) = rule.permission {
        // A player can always stop their own announcement after losing access.
        let releasing_self = matches!(
            mode,
            AdminRequestMode::DisableAnnounceMode | AdminRequestMode::DisableShoutMode
        ) && reader.remaining_slice().starts_with(&peer.to_le_bytes());
        if !releasing_self && !peer_has_permission(state, peer, node) {
            return send_admin_text(state, peer, &format!("No permission: {node}")).await;
        }
    }

    match rule.action {
        Action::Edit(edit) => {
            let body = payload.slice(payload.len() - reader.remaining()..);
            edit.execute(state, peer, body).await?;
        }
        Action::Read(field) => {
            send_admin_payload_to_peer(state, peer, field.current(state)).await?
        }
        Action::Audio(field) => field.update(state, &mut reader).await,
        Action::UserBitrate => settings::set_user_bitrate(state, peer, &mut reader).await,
        Action::Sanction => moderation::sanction(state, peer, mode, &mut reader).await?,
        Action::Mute => moderation::mute(state, peer, mode, &mut reader).await?,
        Action::MuteState => {
            let uuid = reader.get_string()?;
            moderation::send_mute_result(state, peer, &uuid).await?;
        }
        Action::Rename => moderation::handle_rename(state, peer, &mut reader).await?,
        Action::Announce => moderation::announce(state, peer, mode, &mut reader).await?,
        Action::Allowlist => moderation::change_allowlist(state, mode, &mut reader).await?,
        Action::Library => library::handle_library(state, peer, mode, &mut reader).await?,
        Action::QueryPermission => permissions::handle_query(state, peer, &mut reader).await?,
        Action::Permissions => permissions::send_permissions_snapshot(state, peer).await?,
        Action::EditPermissions => permissions::edit(state, peer, mode, &mut reader).await?,
        Action::RequestLogs => logs::send_log_bundle(state, peer).await?,
        Action::DeleteLogs => logs::delete_all_logs(state, peer).await?,
        Action::ForceAvatar => {
            players::handle_force_avatar(
                state,
                peer,
                &mut reader,
                mode == AdminRequestMode::ForceAvatarAll,
            )
            .await?
        }
        Action::LocomotionOverride => {
            players::handle_locomotion_override(
                state,
                peer,
                &mut reader,
                mode == AdminRequestMode::SetLocomotionOverrideAll,
            )
            .await?
        }
        Action::Message => {
            let target = reader.get_u16().unwrap_or(peer);
            let message = reader.get_string().unwrap_or_default();
            send_admin_text(state, target, &message).await?;
        }
        Action::MessageAll => {
            let message = reader.get_string().unwrap_or_default();
            let mut writer = NetWriter::new();
            request.serialize(&mut writer)?;
            writer.put_string(&message)?;
            broadcast_admin_payload(state, writer.into_vec()).await;
        }
        Action::TeleportAll => {
            let target = reader.get_u16().unwrap_or(peer);
            let mut writer = NetWriter::new();
            request.serialize(&mut writer)?;
            writer.put_u16(target);
            state
                .broadcast(
                    channels::ADMIN,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    Some(peer),
                )
                .await;
        }
        Action::TeleportPlayer => {
            let target = reader.get_u16().unwrap_or(peer);
            let mut writer = NetWriter::new();
            request.serialize(&mut writer)?;
            writer.put_u16(peer);
            let _ = state
                .transport
                .send(
                    target,
                    channels::ADMIN,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                )
                .await;
        }
        Action::FullQuality => {
            let target = reader.get_u16().unwrap_or(peer);
            let enabled = reader.get_bool().unwrap_or(false);
            state.avatar_sync.set_bypass_reduction(target, enabled);
            send_admin_text(
                state,
                peer,
                if enabled {
                    "Full-quality broadcast enabled."
                } else {
                    "Full-quality broadcast disabled."
                },
            )
            .await?;
        }

        Action::Reject => warn!("admin mode {mode:?} is not accepted from clients"),
    }
    Ok(())
}
