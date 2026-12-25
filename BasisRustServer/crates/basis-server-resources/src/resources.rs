use basis_protocol::messages::{
    LocalLoadResource, ModifyResource, PreloadReadyMessage, ResourceManagementMessage,
    SpawnPreloadedMessage, UnloadResource,
};
use parking_lot::RwLock;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Default)]
pub struct ResourceState {
    resources: Arc<RwLock<HashMap<String, ResourceManagementMessage>>>,
    creator_counts: Arc<RwLock<HashMap<String, usize>>>,
    preload_sessions: Arc<RwLock<HashMap<String, PreloadSession>>>,
}

impl ResourceState {
    pub fn load_resource(&self, message: ResourceManagementMessage) -> bool {
        self.load_resource_with_limit(message, usize::MAX)
    }

    pub fn load_resource_with_limit(
        &self,
        message: ResourceManagementMessage,
        max_per_creator: usize,
    ) -> bool {
        self.insert_resource(&mut self.resources.write(), message, max_per_creator)
    }

    fn insert_resource(
        &self,
        resources: &mut HashMap<String, ResourceManagementMessage>,
        message: ResourceManagementMessage,
        max_per_creator: usize,
    ) -> bool {
        let id = message.loaded_net_id.clone();
        if id.is_empty() {
            return false;
        }
        let creator = message.uuid_of_creator.clone();
        if resources.contains_key(&id) {
            return false;
        }
        if !creator.is_empty() {
            let mut counts = self.creator_counts.write();
            let count = counts.get(&creator).copied().unwrap_or(0);
            if count >= max_per_creator {
                return false;
            }
            counts.insert(creator.clone(), count + 1);
        }
        resources.insert(id, message);
        true
    }

    pub fn unload_resource(&self, id: &str) -> Option<ResourceManagementMessage> {
        self.unload_resource_if(id, |_| true)
    }

    /// Authorize the actual resource under the same lock as removal.
    pub fn unload_resource_if(
        &self,
        id: &str,
        allowed: impl FnOnce(&ResourceManagementMessage) -> bool,
    ) -> Option<ResourceManagementMessage> {
        let mut resources = self.resources.write();
        if !allowed(resources.get(id)?) {
            return None;
        }
        let removed = resources.remove(id)?;
        // Keep the resource lock until cleanup completes so a replacement with
        // the same ID cannot lose its preload session or creator accounting.
        self.preload_sessions.write().remove(id);
        self.note_resource_removed(&removed.uuid_of_creator);
        Some(removed)
    }

    fn note_resource_removed(&self, creator: &str) {
        if creator.is_empty() {
            return;
        }
        let mut counts = self.creator_counts.write();
        match counts.get(creator).copied() {
            Some(0) | None => {}
            Some(1) => {
                counts.remove(creator);
            }
            Some(count) => {
                counts.insert(creator.to_string(), count - 1);
            }
        }
    }

    pub fn modify_resource(&self, message: &ModifyResource) -> bool {
        self.modify_resource_if(message, |resource| resource.mode == message.mode)
            .is_some()
    }

    /// Authorize and update the current resource under one write lock. Returns
    /// the committed message with server-owned mode and normalized static flags.
    pub fn modify_resource_if(
        &self,
        message: &ModifyResource,
        allowed: impl FnOnce(&ResourceManagementMessage) -> bool,
    ) -> Option<ModifyResource> {
        let mut resources = self.resources.write();
        let resource = resources.get_mut(&message.loaded_net_id)?;
        if !allowed(resource) {
            return None;
        }
        let committed = ModifyResource {
            mode: resource.mode,
            loaded_net_id: message.loaded_net_id.clone(),
            static_resource: message.static_resource || message.static_admin_locked,
            static_admin_locked: message.static_admin_locked,
        };
        resource.static_admin_locked = committed.static_admin_locked;
        resource.static_resource = committed.static_resource;
        Some(committed)
    }

    pub fn all_scene_unloads(&self) -> Vec<UnloadResource> {
        self.scene_unloads_except(None)
    }

    /// Complete a scene switch without unloading the scene being spawned.
    /// A stale spawn signal must never clear the current scenes.
    pub fn scene_unloads_except(&self, keep: Option<&str>) -> Vec<UnloadResource> {
        let mut resources = self.resources.write();
        if let Some(id) = keep {
            if resources.get(id).is_none_or(|resource| resource.mode != 1) {
                return Vec::new();
            }
        }
        let scene_ids: Vec<String> = resources
            .iter()
            .filter_map(|(id, resource)| {
                (resource.mode == 1 && Some(id.as_str()) != keep).then_some(id.clone())
            })
            .collect();
        let mut sessions = self.preload_sessions.write();
        scene_ids
            .into_iter()
            .filter_map(|id| {
                resources.remove(&id).map(|resource| {
                    sessions.remove(&id);
                    self.note_resource_removed(&resource.uuid_of_creator);
                    UnloadResource {
                        mode: resource.mode,
                        loaded_net_id: id,
                    }
                })
            })
            .collect()
    }

    pub fn reset_non_persistent(&self) -> Vec<UnloadResource> {
        let ids: Vec<String> = self
            .resources
            .read()
            .iter()
            .filter_map(|(id, resource)| (!resource.persist).then_some(id.clone()))
            .collect();
        let mut resources = self.resources.write();
        ids.into_iter()
            .filter_map(|id| {
                resources.remove(&id).map(|resource| {
                    self.note_resource_removed(&resource.uuid_of_creator);
                    UnloadResource {
                        mode: resource.mode,
                        loaded_net_id: id,
                    }
                })
            })
            .collect()
    }

    pub fn reset(&self) {
        self.resources.write().clear();
        self.creator_counts.write().clear();
        self.preload_sessions.write().clear();
    }

    pub fn all_resources(&self) -> Vec<ResourceManagementMessage> {
        self.resources.read().values().cloned().collect()
    }

    pub fn contains_resource(&self, id: &str) -> bool {
        self.resources.read().contains_key(id)
    }

    pub fn remove_creator_non_persistent(&self, creator: &str) -> Vec<UnloadResource> {
        if creator.is_empty() {
            return Vec::new();
        }
        let ids: Vec<String> = self
            .resources
            .read()
            .iter()
            .filter_map(|(id, resource)| {
                (!resource.persist && resource.uuid_of_creator == creator).then_some(id.clone())
            })
            .collect();
        let mut resources = self.resources.write();
        ids.into_iter()
            .filter_map(|id| {
                resources.remove(&id).map(|resource| {
                    self.preload_sessions.write().remove(&id);
                    self.note_resource_removed(&resource.uuid_of_creator);
                    UnloadResource {
                        mode: resource.mode,
                        loaded_net_id: id,
                    }
                })
            })
            .collect()
    }

    pub fn start_preload(
        &self,
        resource: LocalLoadResource,
        peers: &[u16],
        max_per_creator: usize,
    ) -> bool {
        let mut resources = self.resources.write();
        if !self.insert_resource(&mut resources, resource.clone(), max_per_creator) {
            return false;
        }
        self.preload_sessions.write().insert(
            resource.loaded_net_id.clone(),
            PreloadSession {
                ready_peers: HashSet::new(),
                failed_peers: HashSet::new(),
                total_peer_count: peers.len(),
                started_at: Instant::now(),
            },
        );
        true
    }

    pub fn mark_preload_ready(
        &self,
        peer_id: u16,
        message: PreloadReadyMessage,
    ) -> Option<SpawnPreloadedMessage> {
        let mut sessions = self.preload_sessions.write();
        let session = sessions.get_mut(&message.loaded_net_id)?;
        session.ready_peers.remove(&peer_id);
        session.failed_peers.remove(&peer_id);
        if message.is_ready {
            session.ready_peers.insert(peer_id);
        } else {
            session.failed_peers.insert(peer_id);
        }
        if session.is_complete() {
            sessions.remove(&message.loaded_net_id);
            Some(SpawnPreloadedMessage {
                loaded_net_id: message.loaded_net_id,
            })
        } else {
            None
        }
    }

    pub fn complete_empty_preload(&self, id: &str) -> Option<SpawnPreloadedMessage> {
        let mut sessions = self.preload_sessions.write();
        if sessions.get(id)?.total_peer_count != 0 {
            return None;
        }
        sessions.remove(id);
        Some(SpawnPreloadedMessage {
            loaded_net_id: id.to_owned(),
        })
    }

    pub fn remove_preload_peer(&self, peer_id: u16) -> Vec<SpawnPreloadedMessage> {
        let mut sessions = self.preload_sessions.write();
        let mut completed = Vec::new();
        for (id, session) in sessions.iter_mut() {
            session.ready_peers.remove(&peer_id);
            session.failed_peers.remove(&peer_id);
            session.total_peer_count = session.total_peer_count.saturating_sub(1);
            if session.total_peer_count == 0 || session.is_complete() {
                completed.push(id.clone());
            }
        }
        completed
            .into_iter()
            .filter_map(|id| {
                sessions
                    .remove(&id)
                    .map(|_| SpawnPreloadedMessage { loaded_net_id: id })
            })
            .collect()
    }

    pub fn timed_out_preloads(&self) -> Vec<SpawnPreloadedMessage> {
        const TIMEOUT: Duration = Duration::from_secs(5 * 60);
        let mut sessions = self.preload_sessions.write();
        let ids: Vec<String> = sessions
            .iter()
            .filter_map(|(id, session)| {
                (session.started_at.elapsed() >= TIMEOUT).then_some(id.clone())
            })
            .collect();
        ids.into_iter()
            .filter_map(|id| {
                sessions
                    .remove(&id)
                    .map(|_| SpawnPreloadedMessage { loaded_net_id: id })
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
struct PreloadSession {
    ready_peers: HashSet<u16>,
    failed_peers: HashSet<u16>,
    total_peer_count: usize,
    started_at: Instant,
}

impl PreloadSession {
    fn is_complete(&self) -> bool {
        self.ready_peers.len() + self.failed_peers.len() >= self.total_peer_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resource(id: &str, creator: &str) -> ResourceManagementMessage {
        ResourceManagementMessage {
            mode: 0,
            loaded_net_id: id.into(),
            unlock_password: String::new(),
            combined_url: "https://example.com/resource".into(),
            uuid_of_creator: creator.into(),
            is_admin_locked: true,
            position_x: 0.0,
            position_y: 0.0,
            position_z: 0.0,
            quaternion_x: 0.0,
            quaternion_y: 0.0,
            quaternion_z: 0.0,
            quaternion_w: 1.0,
            scale_x: 1.0,
            scale_y: 1.0,
            scale_z: 1.0,
            persist: false,
            static_resource: false,
            static_admin_locked: false,
            modify_scale: false,
            load_strategy: 0,
        }
    }

    #[test]
    fn authorized_modification_checks_the_current_resource_under_the_write_lock() {
        let state = ResourceState::default();
        assert!(state.load_resource(resource("one", "alice")));
        let request = ModifyResource {
            mode: 99,
            loaded_net_id: "one".into(),
            static_resource: false,
            static_admin_locked: true,
        };
        let committed = state
            .modify_resource_if(&request, |current| {
                assert!(
                    state.resources.try_write().is_none(),
                    "authorization must hold the mutation lock"
                );
                current.uuid_of_creator == "alice"
            })
            .unwrap();
        assert_eq!(committed.mode, 0);
        assert!(committed.static_resource && committed.static_admin_locked);
        state.unload_resource("one").unwrap();
        assert!(state.load_resource(resource("one", "bob")));
        assert!(state
            .modify_resource_if(&request, |current| current.uuid_of_creator == "alice")
            .is_none());
        let current = state.resources.read()["one"].clone();
        assert!(!current.static_resource && !current.static_admin_locked);
        assert!(state
            .modify_resource_if(
                &ModifyResource {
                    loaded_net_id: "missing".into(),
                    ..request.clone()
                },
                |_| panic!("missing IDs must not scan resources")
            )
            .is_none());
        assert!(
            !state.modify_resource(&request),
            "legacy API must still reject mismatched mode"
        );
    }

    #[test]
    fn authorized_unload_preserves_denied_preloads_and_cleans_up_once() {
        let state = ResourceState::default();
        assert!(state.start_preload(resource("one", "alice"), &[1], 1));
        assert!(state
            .unload_resource_if("missing", |_| panic!("missing ID must not scan resources"))
            .is_none());
        assert!(state
            .unload_resource_if("one", |resource| !resource.is_admin_locked)
            .is_none());
        assert!(state.preload_sessions.read().contains_key("one"));
        assert!(!state.load_resource_with_limit(resource("two", "alice"), 1));
        assert!(state
            .unload_resource_if("one", |resource| resource.uuid_of_creator == "alice")
            .is_some());
        assert!(!state.preload_sessions.read().contains_key("one"));
        assert!(state.unload_resource("one").is_none());
        assert!(state.load_resource_with_limit(resource("one", "bob"), 1));
        assert!(state
            .unload_resource_if("one", |resource| resource.uuid_of_creator == "alice")
            .is_none());
        assert!(state.load_resource_with_limit(resource("two", "alice"), 1));
        assert_eq!(state.creator_counts.read().get("bob"), Some(&1));
    }

    #[test]
    fn scene_clear_cancels_preloads_and_switch_keeps_destination() {
        let state = ResourceState::default();
        let scene = |id: &str| LocalLoadResource {
            mode: 1,
            ..resource(id, "server")
        };
        assert!(state.start_preload(scene("old"), &[1], 3));
        assert!(state.start_preload(scene("new"), &[1], 3));
        assert!(state.start_preload(resource("prop", "alice"), &[1], 3));
        assert!(state.scene_unloads_except(Some("missing")).is_empty());
        assert_eq!(
            state.scene_unloads_except(Some("new")),
            vec![UnloadResource {
                loaded_net_id: "old".into(),
                mode: 1
            }]
        );
        assert!(state.preload_sessions.read().contains_key("new"));
        assert!(!state.preload_sessions.read().contains_key("old"));
        assert!(state.preload_sessions.read().contains_key("prop"));
        assert_eq!(state.all_scene_unloads().len(), 1);
        assert!(!state.preload_sessions.read().contains_key("new"));
        assert!(state.preload_sessions.read().contains_key("prop"));
        assert!(state
            .mark_preload_ready(
                1,
                PreloadReadyMessage {
                    loaded_net_id: "prop".into(),
                    is_ready: true
                }
            )
            .is_some());
        assert_eq!(state.all_resources(), vec![resource("prop", "alice")]);
        assert!(
            state.load_resource_with_limit(scene("next"), 1),
            "creator accounting is released"
        );
    }

    #[test]
    fn empty_and_timed_out_preloads_complete_once_and_unloads_cancel_them() {
        let state = ResourceState::default();
        assert!(state.start_preload(resource("empty", "alice"), &[], 3));
        assert!(state.complete_empty_preload("empty").is_some());
        assert!(state.complete_empty_preload("empty").is_none());
        assert!(state.start_preload(resource("timeout", "alice"), &[1], 3));
        assert!(state.complete_empty_preload("timeout").is_none());
        state
            .preload_sessions
            .write()
            .get_mut("timeout")
            .unwrap()
            .started_at = Instant::now() - Duration::from_secs(301);
        let spawns = state.timed_out_preloads();
        assert_eq!(spawns.len(), 1);
        assert_eq!(spawns[0].loaded_net_id, "timeout");
        assert!(state.timed_out_preloads().is_empty());
        assert!(state.start_preload(resource("removed", "alice"), &[1], 3));
        state.unload_resource("removed").unwrap();
        assert!(state
            .mark_preload_ready(
                1,
                PreloadReadyMessage {
                    loaded_net_id: "removed".into(),
                    is_ready: true
                }
            )
            .is_none());
    }
}
