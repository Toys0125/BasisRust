//! Server-side admin request handling.
mod identity;

pub(super) use identity::{
    moderation_target_protected, peer_by_uuid, peer_session_by_uuid, same_permission_identity,
};
