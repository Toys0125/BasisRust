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
    inner: Arc<RwLock<ResourceTable>>,
}

#[derive(Debug, Default)]
struct ResourceTable {
    resources: HashMap<String, ResourceManagementMessage>,
    creator_counts: HashMap<String, usize>,
    preload_sessions: HashMap<String, PreloadSession>,
}

impl ResourceTable {
    fn insert(&mut self, message: ResourceManagementMessage, max_per_creator: usize) -> bool {
        let id = &message.loaded_net_id;
        if id.is_empty() || self.resources.contains_key(id) {
            return false;
        }
        let creator = &message.uuid_of_creator;
        if !creator.is_empty() {
            let count = self.creator_counts.get(creator).copied().unwrap_or(0);
            if count >= max_per_creator {
                return false;
            }
            self.creator_counts.insert(creator.clone(), count + 1);
        }
        self.resources.insert(id.clone(), message);
        true
    }

    fn remove(&mut self, id: &str) -> Option<ResourceManagementMessage> {
        let removed = self.resources.remove(id)?;
        self.preload_sessions.remove(id);
        let creator = &removed.uuid_of_creator;
        if let Some(count) = self.creator_counts.get_mut(creator) {
            *count -= 1;
            if *count == 0 {
                self.creator_counts.remove(creator);
            }
        }
        Some(removed)
    }

    // Selection and cleanup share the caller's write guard. An ID cannot be
    // reused for a different creator or a persistent resource between them.
    fn unload_matching(
        &mut self,
        matches: impl Fn(&ResourceManagementMessage) -> bool,
    ) -> Vec<UnloadResource> {
        let unloads: Vec<_> = self
            .resources
            .values()
            .filter(|resource| matches(resource))
            .map(|resource| UnloadResource {
                mode: resource.mode,
                loaded_net_id: resource.loaded_net_id.clone(),
            })
            .collect();
        for unload in &unloads {
            self.remove(&unload.loaded_net_id);
        }
        unloads
    }

    fn finish_preloads(
        &mut self,
        mut complete: impl FnMut(&mut PreloadSession) -> bool,
    ) -> Vec<SpawnPreloadedMessage> {
        self.preload_sessions
            .extract_if(|_, session| complete(session))
            .map(|(loaded_net_id, _)| SpawnPreloadedMessage { loaded_net_id })
            .collect()
    }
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
        self.inner.write().insert(message, max_per_creator)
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
        let mut table = self.inner.write();
        if !allowed(table.resources.get(id)?) {
            return None;
        }
        table.remove(id)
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
        let mut table = self.inner.write();
        let resource = table.resources.get_mut(&message.loaded_net_id)?;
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
        let mut table = self.inner.write();
        if let Some(id) = keep {
            if table
                .resources
                .get(id)
                .is_none_or(|resource| resource.mode != 1)
            {
                return Vec::new();
            }
        }
        table.unload_matching(|resource| {
            resource.mode == 1 && Some(resource.loaded_net_id.as_str()) != keep
        })
    }

    pub fn reset_non_persistent(&self) -> Vec<UnloadResource> {
        self.inner
            .write()
            .unload_matching(|resource| !resource.persist)
    }

    pub fn reset(&self) {
        *self.inner.write() = ResourceTable::default();
    }

    pub fn all_resources(&self) -> Vec<ResourceManagementMessage> {
        self.inner.read().resources.values().cloned().collect()
    }

    pub fn contains_resource(&self, id: &str) -> bool {
        self.inner.read().resources.contains_key(id)
    }

    pub fn remove_creator_non_persistent(&self, creator: &str) -> Vec<UnloadResource> {
        if creator.is_empty() {
            return Vec::new();
        }
        self.inner
            .write()
            .unload_matching(|resource| !resource.persist && resource.uuid_of_creator == creator)
    }

    pub fn start_preload(
        &self,
        resource: LocalLoadResource,
        peers: &[u16],
        max_per_creator: usize,
    ) -> bool {
        let mut table = self.inner.write();
        let id = resource.loaded_net_id.clone();
        if !table.insert(resource, max_per_creator) {
            return false;
        }
        table.preload_sessions.insert(
            id,
            PreloadSession {
                pending_peers: peers.iter().copied().collect(),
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
        let mut table = self.inner.write();
        let session = table.preload_sessions.get_mut(&message.loaded_net_id)?;
        // Both successful and failed loads count as a response.
        if !session.finish_peer(peer_id) {
            return None;
        }
        table.preload_sessions.remove(&message.loaded_net_id);
        Some(SpawnPreloadedMessage {
            loaded_net_id: message.loaded_net_id,
        })
    }

    pub fn complete_empty_preload(&self, id: &str) -> Option<SpawnPreloadedMessage> {
        let mut table = self.inner.write();
        if !table.preload_sessions.get(id)?.pending_peers.is_empty() {
            return None;
        }
        table.preload_sessions.remove(id);
        Some(SpawnPreloadedMessage {
            loaded_net_id: id.to_owned(),
        })
    }

    pub fn remove_preload_peer(&self, peer_id: u16) -> Vec<SpawnPreloadedMessage> {
        self.inner
            .write()
            .finish_preloads(|session| session.finish_peer(peer_id))
    }

    pub fn timed_out_preloads(&self) -> Vec<SpawnPreloadedMessage> {
        const TIMEOUT: Duration = Duration::from_secs(5 * 60);
        self.inner
            .write()
            .finish_preloads(|session| session.started_at.elapsed() >= TIMEOUT)
    }
}

#[derive(Debug)]
struct PreloadSession {
    pending_peers: HashSet<u16>,
    started_at: Instant,
}

impl PreloadSession {
    // Late joiners, repeated reports and departures after a report cannot
    // satisfy another participant's obligation or complete an empty preload.
    fn finish_peer(&mut self, peer_id: u16) -> bool {
        self.pending_peers.remove(&peer_id) && self.pending_peers.is_empty()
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
                    state.inner.try_write().is_none(),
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
        let current = state.inner.read().resources["one"].clone();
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
        assert!(state.inner.read().preload_sessions.contains_key("one"));
        assert!(!state.load_resource_with_limit(resource("two", "alice"), 1));
        assert!(state
            .unload_resource_if("one", |resource| resource.uuid_of_creator == "alice")
            .is_some());
        assert!(!state.inner.read().preload_sessions.contains_key("one"));
        assert!(state.unload_resource("one").is_none());
        assert!(state.load_resource_with_limit(resource("one", "bob"), 1));
        assert!(state
            .unload_resource_if("one", |resource| resource.uuid_of_creator == "alice")
            .is_none());
        assert!(state.load_resource_with_limit(resource("two", "alice"), 1));
        assert_eq!(state.inner.read().creator_counts.get("bob"), Some(&1));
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
        assert!(state.inner.read().preload_sessions.contains_key("new"));
        assert!(!state.inner.read().preload_sessions.contains_key("old"));
        assert!(state.inner.read().preload_sessions.contains_key("prop"));
        assert_eq!(state.all_scene_unloads().len(), 1);
        assert!(!state.inner.read().preload_sessions.contains_key("new"));
        assert!(state.inner.read().preload_sessions.contains_key("prop"));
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
    fn reset_non_persistent_cancels_only_removed_preloads_before_id_reuse() {
        let state = ResourceState::default();
        let persistent = LocalLoadResource {
            persist: true,
            ..resource("keep", "alice")
        };
        assert!(state.start_preload(persistent, &[1], 2));
        assert!(state.start_preload(resource("reuse", "alice"), &[1], 2));
        assert_eq!(
            state.reset_non_persistent(),
            vec![UnloadResource {
                mode: 0,
                loaded_net_id: "reuse".into(),
            }]
        );
        assert!(state.load_resource_with_limit(resource("reuse", "alice"), 2));
        assert!(!state.load_resource_with_limit(resource("over-limit", "alice"), 2));
        let ready = |id: &str| PreloadReadyMessage {
            loaded_net_id: id.into(),
            is_ready: true,
        };
        assert!(state.mark_preload_ready(1, ready("reuse")).is_none());
        assert!(state.mark_preload_ready(1, ready("keep")).is_some());
        assert!(state.remove_preload_peer(1).is_empty());
    }

    #[test]
    fn cleanup_racing_id_reuse_preserves_persistent_replacements() {
        const COUNT: usize = 128;
        for by_creator in [true, false] {
            let state = ResourceState::default();
            for id in 0..COUNT {
                assert!(state.start_preload(resource(&id.to_string(), "alice"), &[1], COUNT));
            }
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    if by_creator {
                        state.remove_creator_non_persistent("alice");
                    } else {
                        state.reset_non_persistent();
                    }
                });
                start.wait();
                for id in 0..COUNT {
                    let id = id.to_string();
                    state.unload_resource(&id);
                    let replacement = LocalLoadResource {
                        persist: true,
                        ..resource(&id, "bob")
                    };
                    assert!(state.start_preload(replacement, &[2], COUNT));
                }
            });
            assert_eq!(state.all_resources().len(), COUNT);
            assert!(state.remove_preload_peer(1).is_empty());
            assert_eq!(state.remove_preload_peer(2).len(), COUNT);
            assert!(!state.load_resource_with_limit(resource("extra", "bob"), COUNT));
            assert!(state.load_resource_with_limit(resource("extra", "alice"), 1));
            state.reset();
            assert!(state.all_resources().is_empty());
            assert!(state.start_preload(resource("extra", "bob"), &[2], 1));
        }
    }

    #[test]
    fn only_waiting_preload_participants_can_advance_completion() {
        let state = ResourceState::default();
        assert!(state.start_preload(resource("one", "alice"), &[1, 2, 3], 1));
        let reply = |peer_id, is_ready| {
            state.mark_preload_ready(
                peer_id,
                PreloadReadyMessage {
                    loaded_net_id: "one".into(),
                    is_ready,
                },
            )
        };
        assert!(reply(1, true).is_none());
        assert!(reply(1, false).is_none());
        assert!(reply(9, true).is_none());
        assert!(state.remove_preload_peer(9).is_empty());
        assert!(state.remove_preload_peer(1).is_empty());
        assert!(state.remove_preload_peer(2).is_empty());
        assert!(state.remove_preload_peer(2).is_empty());
        assert_eq!(reply(3, false).unwrap().loaded_net_id, "one");
        assert!(reply(3, true).is_none());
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
            .inner
            .write()
            .preload_sessions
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
