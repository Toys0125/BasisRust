//! Permission records may use legacy UUID spellings. Peer IDs and transport
//! sessions must still identify the exact connection when aliases are online.
use crate::{has_protection_permission, ConnectedPeer, PeerId, PeerSession, ServerState};
use basis_server_admin::same_identity;

pub(super) fn peer_uuid(state: &ServerState, peer: PeerId) -> Option<String> {
    state
        .authenticated_peers
        .get(&peer)
        .map(|p| p.metadata.player_uuid.clone())
}

fn lookup_peer<T>(
    state: &ServerState,
    identity: &str,
    select: impl Fn(PeerId, &ConnectedPeer) -> Option<T>,
) -> Option<T> {
    if identity.is_empty() {
        return None;
    }
    let mut alias = None;
    for entry in state.authenticated_peers.iter() {
        let stored = &entry.metadata.player_uuid;
        if stored == identity {
            if let Some(exact) = select(*entry.key(), entry.value()) {
                return Some(exact);
            }
        } else if alias.is_none() && same_identity(identity, stored) {
            alias = select(*entry.key(), entry.value());
        }
    }
    alias
}

pub(crate) fn peer_by_uuid(state: &ServerState, identity: &str) -> Option<PeerId> {
    lookup_peer(state, identity, |id, _| Some(id))
}

pub(super) fn peer_session_by_uuid(
    state: &ServerState,
    identity: &str,
) -> Option<(PeerId, PeerSession)> {
    lookup_peer(state, identity, |id, peer| {
        peer.session.clone().map(|session| (id, session))
    })
}

pub(super) fn moderation_target_protected(state: &ServerState, identity: &str) -> bool {
    let protection = basis_server_permissions::nodes::PROTECTION;
    // Online checks use the resolved session's stored permission identity.
    if peer_by_uuid(state, identity).is_some_and(|peer| has_protection_permission(state, peer))
        || state.permissions.has(identity, protection)
    {
        return true;
    }
    if uuid::Uuid::parse_str(identity).is_err() {
        return false;
    }
    // Offline permission records can still contain legacy UUID spellings.
    // Protection from any equivalent record must survive an alias lookup.
    state
        .permissions
        .snapshot()
        .users
        .keys()
        .any(|stored| same_identity(identity, stored) && state.permissions.has(stored, protection))
}

/// Permission keys also follow BasisVR's ordinal case-insensitive comparison.
/// That rule does not apply to targeting a live connection or a moderation list.
pub(super) fn same_permission_identity(left: &str, right: &str) -> bool {
    !left.is_empty()
        && !right.is_empty()
        && (same_identity(left, right)
            || basis_protocol::permissions::ordinal_ignore_case_equal(left, right))
}
