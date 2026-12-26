//! Player storage wire requests and permission checks.
use super::*;
use basis_protocol::storage::{self, StorageReply, StorageStatus};

pub(super) async fn storage(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let (request, malformed) = match storage::read_request(payload) {
        Some(request) => (request, false),
        None => {
            let Some((op, id)) = storage::read_request_header(payload) else {
                return Ok(());
            };
            (
                storage::StorageRequest {
                    op,
                    id,
                    scope: String::new(),
                    key: String::new(),
                    value: Vec::new(),
                },
                true,
            )
        }
    };
    let Some(peer_info) = state.authenticated_peers.get(&peer) else {
        return Ok(());
    };
    let uuid = peer_info.metadata.player_uuid.clone();
    let session = peer_info.session.clone();
    let identity_verified = peer_info.identity_verified;
    drop(peer_info);
    let (enabled, per_player, max_total, verified) = {
        let config = state.config.read();
        (
            config.storage_enabled,
            if config.storage_max_bytes_per_player > 0 {
                config.storage_max_bytes_per_player as usize
            } else {
                storage::DEFAULT_BYTES_PER_PLAYER
            },
            if config.storage_max_total_megabytes > 0 {
                config.storage_max_total_megabytes as usize * 1024 * 1024
            } else {
                256 * 1024 * 1024
            },
            config.use_auth_identity && identity_verified,
        )
    };
    let status = if !verified
        || !state
            .permissions
            .has(&uuid, basis_server_permissions::nodes::STORAGE_USE)
    {
        Some(StorageStatus::Denied)
    } else if !enabled || state.player_storage.is_none() {
        Some(StorageStatus::Unavailable)
    } else if malformed {
        Some(StorageStatus::Invalid)
    } else {
        None
    };
    let reply = if let Some(status) = status {
        StorageReply {
            op: request.op,
            id: request.id,
            status,
            used: 0,
            limit: per_player.min(storage::MAX_BYTES_PER_PLAYER) as i32,
            value: Vec::new(),
            keys: Vec::new(),
        }
    } else {
        execute_player_storage(state, &uuid, request, per_player, max_total).await
    };
    if let Some(session) = session {
        state
            .transport
            .send_session(
                &session,
                channels::STORAGE,
                DeliveryMethod::ReliableOrdered,
                &storage::write_reply(&reply)?,
            )
            .await?;
    }
    Ok(())
}

/// Dispatch a storage request after the caller validates the backend and owner permissions.
async fn execute_player_storage(
    state: &ServerState,
    owner: &str,
    request: storage::StorageRequest,
    per_player: usize,
    max_total: usize,
) -> StorageReply {
    state
        .player_storage
        .as_ref()
        .expect("storage backend validated")
        .execute(owner, request, per_player, max_total)
        .await
}
