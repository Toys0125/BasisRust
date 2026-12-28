use basis_protocol::messages::{
    ContentShareCleanupMessage, ContentShareMessage, ServerContentShareCleanupMessage,
    ServerContentShareMessage,
};
use parking_lot::RwLock;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug, Clone)]
struct SharedSphere {
    message: ServerContentShareMessage,
    dropped_at: Instant,
    left_at: Option<Instant>,
}

#[derive(Debug, Clone, Default)]
pub struct ContentShareState {
    spheres: Arc<RwLock<HashMap<String, SharedSphere>>>,
}

impl ContentShareState {
    pub fn add(
        &self,
        player_id: u16,
        sharer_uuid: String,
        sharer_display_name: String,
        message: ContentShareMessage,
    ) -> Option<ServerContentShareMessage> {
        self.add_with_limit(
            player_id,
            sharer_uuid,
            sharer_display_name,
            message,
            usize::MAX,
        )
    }

    pub fn add_with_limit(
        &self,
        player_id: u16,
        sharer_uuid: String,
        sharer_display_name: String,
        message: ContentShareMessage,
        max_per_player: usize,
    ) -> Option<ServerContentShareMessage> {
        self.add_with_limit_and_protection(
            player_id,
            sharer_uuid,
            sharer_display_name,
            message,
            max_per_player,
            false,
        )
    }

    pub fn add_with_limit_and_protection(
        &self,
        player_id: u16,
        sharer_uuid: String,
        sharer_display_name: String,
        message: ContentShareMessage,
        max_per_player: usize,
        sharer_protected: bool,
    ) -> Option<ServerContentShareMessage> {
        let server = ServerContentShareMessage {
            player_id,
            sharer_uuid,
            sharer_display_name,
            content_share_message: message,
            sharer_protected,
        };
        let mut spheres = self.spheres.write();
        if spheres.contains_key(&server.content_share_message.sphere_net_id)
            || spheres
                .values()
                .filter(|sphere| sphere.message.player_id == player_id && sphere.left_at.is_none())
                .count()
                >= max_per_player
        {
            return None;
        }
        spheres.insert(
            server.content_share_message.sphere_net_id.clone(),
            SharedSphere {
                message: server.clone(),
                dropped_at: Instant::now(),
                left_at: None,
            },
        );
        Some(server)
    }

    /// Check ownership and protection under the same lock as removal, so concurrent
    /// requests cannot bypass the content-removal policy.
    pub fn remove_authorized(
        &self,
        player_id: u16,
        message: ContentShareCleanupMessage,
        is_moderator: bool,
        content_removal_locked: bool,
    ) -> Option<ServerContentShareCleanupMessage> {
        let mut spheres = self.spheres.write();
        let existing = spheres.get(&message.sphere_net_id)?;
        let is_owner = existing.left_at.is_none() && existing.message.player_id == player_id;
        if !is_owner
            && !is_moderator
            && (existing.message.sharer_protected || content_removal_locked)
        {
            return None;
        }
        spheres.remove(&message.sphere_net_id)?;
        Some(ServerContentShareCleanupMessage {
            player_id,
            content_share_cleanup_message: message,
        })
    }

    pub fn remove_player(&self, player_id: u16) -> Vec<ServerContentShareCleanupMessage> {
        self.remove_player_with_timeout(player_id, 0)
    }

    pub fn remove_player_with_timeout(
        &self,
        player_id: u16,
        leave_timeout_seconds: i32,
    ) -> Vec<ServerContentShareCleanupMessage> {
        let mut spheres = self.spheres.write();
        let now = Instant::now();
        let keys: Vec<_> = spheres
            .iter()
            .filter_map(|(key, value)| {
                (value.message.player_id == player_id && value.left_at.is_none())
                    .then_some(key.clone())
            })
            .collect();
        let mut removed = Vec::new();
        for key in keys {
            if leave_timeout_seconds > 0 {
                if let Some(sphere) = spheres.get_mut(&key) {
                    sphere.left_at = Some(now);
                }
            } else {
                spheres.remove(&key);
                removed.push(ServerContentShareCleanupMessage {
                    player_id,
                    content_share_cleanup_message: ContentShareCleanupMessage {
                        sphere_net_id: key,
                    },
                });
            }
        }
        removed
    }

    pub fn expire_due(
        &self,
        now: Instant,
        leave_timeout_seconds: i32,
        deletion_timer_seconds: i32,
    ) -> Vec<ServerContentShareCleanupMessage> {
        let mut spheres = self.spheres.write();
        let leave_after = Duration::from_secs(leave_timeout_seconds.max(0) as u64);
        let delete_after = Duration::from_secs(deletion_timer_seconds.max(0) as u64);
        let due: Vec<_> = spheres
            .iter()
            .filter_map(|(key, sphere)| {
                let left_expired = sphere
                    .left_at
                    .is_some_and(|left| now.saturating_duration_since(left) >= leave_after);
                let lifetime_expired = deletion_timer_seconds > 0
                    && now.saturating_duration_since(sphere.dropped_at) >= delete_after;
                (left_expired || lifetime_expired)
                    .then_some((key.clone(), sphere.message.player_id))
            })
            .collect();
        due.into_iter()
            .map(|(key, player_id)| {
                spheres.remove(&key);
                ServerContentShareCleanupMessage {
                    player_id,
                    content_share_cleanup_message: ContentShareCleanupMessage {
                        sphere_net_id: key,
                    },
                }
            })
            .collect()
    }

    pub fn all(&self) -> Vec<ServerContentShareMessage> {
        self.spheres
            .read()
            .values()
            .map(|s| s.message.clone())
            .collect()
    }

    pub fn reset(&self) {
        self.spheres.write().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protected_content_cleanup_requires_owner_or_moderator() {
        let state = ContentShareState::default();
        let msg = ContentShareMessage {
            sphere_net_id: "protected".into(),
            content_url: "u".into(),
            unlock_password: String::new(),
            content_type: basis_protocol::messages::ContentShareType::Avatar,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
        };
        state.add_with_limit_and_protection(1, "owner".into(), "name".into(), msg, 10, true);
        let cleanup = || ContentShareCleanupMessage {
            sphere_net_id: "protected".into(),
        };
        assert!(state
            .remove_authorized(2, cleanup(), false, false)
            .is_none());
        assert_eq!(state.all().len(), 1);
        assert!(state.remove_authorized(1, cleanup(), false, true).is_some());
        assert!(state.all().is_empty());
    }

    #[test]
    fn locked_content_cleanup_requires_owner_or_moderator() {
        let state = ContentShareState::default();
        let msg = ContentShareMessage {
            sphere_net_id: "locked".into(),
            content_url: "u".into(),
            unlock_password: String::new(),
            content_type: basis_protocol::messages::ContentShareType::Avatar,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
        };
        state.add(1, "owner".into(), "name".into(), msg);
        let cleanup = || ContentShareCleanupMessage {
            sphere_net_id: "locked".into(),
        };
        assert!(state.remove_authorized(2, cleanup(), false, true).is_none());
        assert!(state.remove_authorized(2, cleanup(), true, true).is_some());
    }

    #[test]
    fn spheres_expire_after_disconnect_or_configured_lifetime() {
        let state = ContentShareState::default();
        let msg = ContentShareMessage {
            sphere_net_id: "later".into(),
            content_url: "u".into(),
            unlock_password: String::new(),
            content_type: basis_protocol::messages::ContentShareType::Avatar,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
        };
        state.add(8, "owner".into(), "name".into(), msg);
        assert!(state.remove_player_with_timeout(8, 60).is_empty());
        assert_eq!(state.all().len(), 1);
        assert!(state.expire_due(Instant::now(), 60, 0).is_empty());
        assert_eq!(
            state
                .expire_due(Instant::now() + Duration::from_secs(61), 60, 0)
                .len(),
            1
        );
        assert!(state.all().is_empty());
    }

    #[test]
    fn content_share_rejects_duplicate_sphere_id() {
        let state = ContentShareState::default();
        let msg = ContentShareMessage {
            sphere_net_id: "s".to_string(),
            content_url: "u".to_string(),
            unlock_password: String::new(),
            content_type: basis_protocol::messages::ContentShareType::Avatar,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
        };
        assert!(state
            .add(1, "uuid".to_string(), "name".to_string(), msg.clone())
            .is_some());
        assert!(state
            .add(1, "uuid".to_string(), "name".to_string(), msg)
            .is_none());
    }
}
