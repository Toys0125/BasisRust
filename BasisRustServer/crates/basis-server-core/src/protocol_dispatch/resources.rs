//! Reliable scene resources, preload barriers and ownership operations.
use super::*;

pub(super) async fn assign_net_id(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = NetIdMessage::deserialize(&mut reader)?;
    if request.player_id.is_empty() {
        return Ok(());
    }
    let max_ids = {
        let configured = state.config.read().max_network_ids_per_player;
        if configured > 0 {
            configured as usize
        } else {
            32_768
        }
    };
    let Some((id, existed)) = state
        .net_ids
        .add_or_find_for_peer(&request.player_id, peer, max_ids)
    else {
        return Ok(());
    };
    let message = ServerNetIdMessage {
        net_id_message: request,
        ushort_unique_id_message: UshortUniqueIdMessage {
            unique_id_ushort: id,
        },
    };
    let mut writer = NetWriter::new();
    message.serialize(&mut writer)?;
    if existed {
        state
            .transport
            .send(
                peer,
                channels::NET_ID_ASSIGN,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
            )
            .await?;
    } else {
        state
            .broadcast(
                channels::NET_ID_ASSIGN,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                None,
            )
            .await;
    }
    Ok(())
}

pub(super) async fn load(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let _resource_operation = state.resource_operations.lock().await;
    let mut reader = NetReader::new(payload);
    let mut resource = LocalLoadResource::deserialize(&mut reader)?;
    let Some(peer_state) = state.authenticated_peers.get(&peer) else {
        return Ok(());
    };
    resource.uuid_of_creator = peer_state.metadata.player_uuid.clone();
    drop(peer_state);
    if resource_locked(state, &resource, peer) {
        return Ok(());
    }
    let max_loaded_resources = {
        let configured = state.config.read().max_loaded_resources_per_player;
        if configured > 0 {
            configured as usize
        } else {
            16_384
        }
    };
    let should_broadcast = if resource.load_strategy == 2 {
        let peers: Vec<u16> = state.authenticated_peers.iter().map(|p| *p.key()).collect();
        state
            .resources
            .start_preload(resource.clone(), &peers, max_loaded_resources)
    } else {
        state
            .resources
            .load_resource_with_limit(resource.clone(), max_loaded_resources)
    };
    if should_broadcast {
        let mut writer = NetWriter::new();
        resource.serialize(&mut writer)?;
        state
            .broadcast(
                channels::LOAD_RESOURCE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                None,
            )
            .await;
    }
    Ok(())
}

pub(super) async fn unload(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let _resource_operation = state.resource_operations.lock().await;
    let mut reader = NetReader::new(payload);
    let request = UnloadResource::deserialize(&mut reader)?;
    let is_moderator = has_protection_permission(state, peer);
    let requester_uuid = state
        .authenticated_peers
        .get(&peer)
        .map(|p| p.metadata.player_uuid.clone())
        .unwrap_or_default();
    let removal_locked = state.global_state.read().content_removal_locked;
    if state
        .resources
        .unload_resource_if(&request.loaded_net_id, |resource| {
            is_moderator
                || (!resource.is_admin_locked
                    && (!removal_locked
                        || (!requester_uuid.is_empty()
                            && requester_uuid == resource.uuid_of_creator)))
        })
        .is_some()
    {
        let mut writer = NetWriter::new();
        request.serialize(&mut writer)?;
        state
            .broadcast(
                channels::UNLOAD_RESOURCE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                None,
            )
            .await;
    }
    Ok(())
}

pub(super) async fn modify(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let _resource_operation = state.resource_operations.lock().await;
    let mut reader = NetReader::new(payload);
    let request = ModifyResource::deserialize(&mut reader)?;
    let is_moderator = has_protection_permission(state, peer);
    let requester_uuid = state
        .authenticated_peers
        .get(&peer)
        .map(|p| p.metadata.player_uuid.clone())
        .unwrap_or_default();
    if let Some(request) = state.resources.modify_resource_if(&request, |resource| {
        let involves_admin_tier = resource.static_admin_locked || request.static_admin_locked;
        let is_creator =
            !resource.uuid_of_creator.is_empty() && requester_uuid == resource.uuid_of_creator;
        is_moderator || (is_creator && !involves_admin_tier)
    }) {
        let mut writer = NetWriter::new();
        request.serialize(&mut writer)?;
        state
            .broadcast(
                channels::MODIFY_RESOURCE,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                None,
            )
            .await;
    }
    Ok(())
}

pub(super) async fn preload_ready(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let ready = PreloadReadyMessage::deserialize(&mut reader)?;
    if let Some(spawn) = state.resources.mark_preload_ready(peer, ready) {
        broadcast_spawn_preloaded(state, spawn).await;
    }
    Ok(())
}

pub(super) async fn get_owner(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = OwnershipTransferMessage::deserialize(&mut reader)?;
    let current_owner = state
        .ownership
        .request_new_or_existing(&request.ownership_id, peer);
    let response = OwnershipTransferMessage {
        player_id: current_owner,
        ownership_id: request.ownership_id,
    };
    let mut writer = NetWriter::new();
    response.serialize(&mut writer)?;
    state
        .transport
        .send(
            peer,
            channels::GET_CURRENT_OWNER_REQUEST,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
        )
        .await?;
    Ok(())
}

pub(super) async fn change_owner(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = OwnershipTransferMessage::deserialize(&mut reader)?;
    let owner = state
        .ownership
        .switch_ownership(&request.ownership_id, peer);
    let response = OwnershipTransferMessage {
        player_id: owner,
        ownership_id: request.ownership_id,
    };
    let mut writer = NetWriter::new();
    response.serialize(&mut writer)?;
    state
        .broadcast(
            channels::CHANGE_CURRENT_OWNER_REQUEST,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
            None,
        )
        .await;
    Ok(())
}

pub(super) async fn remove_owner(state: &ServerState, peer: PeerId, payload: &[u8]) -> Result<()> {
    let mut reader = NetReader::new(payload);
    let request = OwnershipTransferMessage::deserialize(&mut reader)?;
    if state.ownership.remove_if_owner(&request.ownership_id, peer) {
        let mut writer = NetWriter::new();
        request.serialize(&mut writer)?;
        state
            .broadcast(
                channels::REMOVE_CURRENT_OWNER_REQUEST,
                DeliveryMethod::ReliableOrdered,
                writer.as_slice(),
                None,
            )
            .await;
    }
    Ok(())
}
