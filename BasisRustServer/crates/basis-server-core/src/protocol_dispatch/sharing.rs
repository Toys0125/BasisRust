//! Content share validation and relay.
use super::*;

pub(super) async fn content_share(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    match reader.get_u8()? {
        channels::CONTENT_SHARE_SUB_DROP => {
            let request = ContentShareMessage::deserialize(&mut reader)?;
            let allowed = state.authenticated_peers.get(&peer).is_some_and(|p| {
                state.permissions.has(
                    &p.metadata.player_uuid,
                    basis_server_permissions::nodes::CONTENT_SHARE_CREATE,
                )
            });
            if !allowed || content_locked(state, request.content_type, peer) {
                return Ok(());
            }
            let Some(nested_types) =
                content_share_validation::validate(request.content_type, &request.content_url)
            else {
                return Ok(());
            };
            if nested_types
                .into_iter()
                .any(|kind| content_locked(state, kind, peer))
            {
                return Ok(());
            }
            let Some(peer_state) = state.authenticated_peers.get(&peer) else {
                return Ok(());
            };
            let max_spheres = {
                let configured = state.config.read().max_content_spheres_per_player;
                if configured < 1 {
                    32usize
                } else {
                    configured.min(4096) as usize
                }
            };
            let sharer_protected = has_protection_permission(state, peer);
            let Some(server_message) = state.content_share.add_with_limit_and_protection(
                peer,
                peer_state.metadata.player_uuid.clone(),
                peer_state.metadata.player_display_name.clone(),
                request,
                max_spheres,
                sharer_protected,
            ) else {
                return Ok(());
            };
            drop(peer_state);
            let mut writer = NetWriter::new();
            writer.put_u8(channels::CONTENT_SHARE_SUB_DROP);
            server_message.serialize(&mut writer)?;
            state
                .broadcast(
                    channels::CONTENT_SHARE,
                    DeliveryMethod::ReliableOrdered,
                    writer.as_slice(),
                    None,
                )
                .await;
        }
        channels::CONTENT_SHARE_SUB_CLEANUP => {
            let request = ContentShareCleanupMessage::deserialize(&mut reader)?;
            let allowed = state.authenticated_peers.get(&peer).is_some_and(|p| {
                state.permissions.has(
                    &p.metadata.player_uuid,
                    basis_server_permissions::nodes::CONTENT_SHARE_DELETE,
                )
            });
            if !allowed {
                return Ok(());
            }
            let moderator = has_protection_permission(state, peer);
            let locked = state.global_state.read().content_removal_locked;
            if let Some(server_message) = state
                .content_share
                .remove_authorized(peer, request, moderator, locked)
            {
                let mut writer = NetWriter::new();
                writer.put_u8(channels::CONTENT_SHARE_SUB_CLEANUP);
                server_message.serialize(&mut writer)?;
                state
                    .broadcast(
                        channels::CONTENT_SHARE,
                        DeliveryMethod::ReliableOrdered,
                        writer.as_slice(),
                        None,
                    )
                    .await;
            }
        }
        _ => {}
    }
    Ok(())
}
