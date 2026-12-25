use super::{nodes, same, PermissionManager};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PermissionUser {
    pub uuid: String,
    pub nodes: HashSet<String>,
    pub groups: HashSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PermissionGroup {
    pub name: String,
    pub nodes: HashSet<String>,
    pub parents: HashSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PermissionStore {
    pub users: HashMap<String, PermissionUser>,
    pub groups: HashMap<String, PermissionGroup>,
    pub seeded_defaults: HashMap<String, HashSet<String>>,
}

impl PermissionManager {
    pub fn ensure_defaults(&self) {
        self.mutate(None, |store| {
            let mut changed = seed_legacy_group(
                store,
                "default",
                None,
                basis_protocol::permissions::DEFAULT_GROUP_NODES,
                LEGACY_DEFAULT_GROUP_NODES,
            );
            changed |= seed_legacy_group(
                store,
                "moderator",
                Some("default"),
                basis_protocol::permissions::MODERATOR_GROUP_NODES,
                LEGACY_MODERATOR_GROUP_NODES,
            );
            changed |= seed_legacy_group(
                store,
                "admin",
                Some("moderator"),
                &[nodes::ALL],
                &[nodes::ALL],
            );
            changed
        });
    }

    pub fn snapshot(&self) -> PermissionStore {
        self.store.read().clone()
    }

    /// List operator spellings without copying permission assignments or seed history.
    pub fn user_ids(&self) -> Vec<String> {
        self.store.read().users.keys().cloned().collect()
    }

    pub fn group_names(&self) -> Vec<String> {
        self.store.read().groups.keys().cloned().collect()
    }

    pub fn user(&self, uuid: &str) -> Option<PermissionUser> {
        let store = self.store.read();
        let k = key(&store.users, uuid)?;
        store.users.get(&k).cloned()
    }

    pub fn group(&self, name: &str) -> Option<PermissionGroup> {
        let store = self.store.read();
        let k = key(&store.groups, name)?;
        store.groups.get(&k).cloned()
    }

    pub fn get_or_create_user(&self, uuid: &str) {
        if uuid.trim().is_empty() {
            return;
        }
        self.mutate(Some(uuid), |store| {
            let created = key(&store.users, uuid).is_none();
            user_mut(store, uuid);
            created
        });
    }

    pub fn add_user_node(&self, uuid: &str, node: &str) {
        if uuid.trim().is_empty() || node.trim().is_empty() {
            return;
        }
        self.mutate(Some(uuid), |store| {
            let created = key(&store.users, uuid).is_none();
            insert(&mut user_mut(store, uuid).nodes, node.trim()) | created
        });
    }

    /// Returns true only if a direct assignment was removed.
    pub fn remove_user_node(&self, uuid: &str, node: &str) -> bool {
        self.mutate(Some(uuid), |store| {
            let Some(k) = key(&store.users, uuid) else {
                return false;
            };
            remove(&mut store.users.get_mut(&k).unwrap().nodes, node.trim())
        })
    }

    pub fn add_user_to_group(&self, uuid: &str, group: &str) {
        if uuid.trim().is_empty() || group.trim().is_empty() {
            return;
        }
        self.mutate(Some(uuid), |store| {
            let created = key(&store.users, uuid).is_none();
            insert(&mut user_mut(store, uuid).groups, group.trim()) | created
        });
    }

    /// Returns true only if a direct assignment was removed.
    pub fn remove_user_from_group(&self, uuid: &str, group: &str) -> bool {
        self.mutate(Some(uuid), |store| {
            let Some(k) = key(&store.users, uuid) else {
                return false;
            };
            remove(&mut store.users.get_mut(&k).unwrap().groups, group.trim())
        })
    }

    pub fn get_or_create_group(&self, group: &str) {
        if group.trim().is_empty() {
            return;
        }
        self.mutate(None, |store| {
            let created = key(&store.groups, group.trim()).is_none();
            group_mut(store, group.trim());
            created
        });
    }

    pub fn add_group_node(&self, group: &str, node: &str) {
        if group.trim().is_empty() || node.trim().is_empty() {
            return;
        }
        self.mutate(None, |store| {
            let created = key(&store.groups, group.trim()).is_none();
            insert(&mut group_mut(store, group.trim()).nodes, node.trim()) | created
        });
    }

    /// Returns true only if a direct assignment was removed.
    pub fn remove_group_node(&self, group: &str, node: &str) -> bool {
        self.mutate(None, |store| {
            let Some(k) = key(&store.groups, group.trim()) else {
                return false;
            };
            remove(&mut store.groups.get_mut(&k).unwrap().nodes, node.trim())
        })
    }

    pub fn add_group_parent(&self, group: &str, parent: &str) {
        if group.trim().is_empty() || parent.trim().is_empty() {
            return;
        }
        self.mutate(None, |store| {
            let created = key(&store.groups, group.trim()).is_none();
            insert(&mut group_mut(store, group.trim()).parents, parent.trim()) | created
        });
    }

    /// Returns true only if a direct assignment was removed.
    pub fn remove_group_parent(&self, group: &str, parent: &str) -> bool {
        self.mutate(None, |store| {
            let Some(k) = key(&store.groups, group.trim()) else {
                return false;
            };
            remove(
                &mut store.groups.get_mut(&k).unwrap().parents,
                parent.trim(),
            )
        })
    }

    pub fn delete_group(&self, group: &str) {
        self.mutate(None, |store| {
            let Some(k) = key(&store.groups, group.trim()) else {
                return false;
            };
            store.groups.remove(&k);
            for user in store.users.values_mut() {
                remove(&mut user.groups, &k);
            }
            for group in store.groups.values_mut() {
                remove(&mut group.parents, &k);
            }
            true
        });
    }

    pub fn has(&self, uuid: &str, node: &str) -> bool {
        check_node(&self.effective_decisions(uuid), node)
    }

    pub fn is_in_group(&self, uuid: &str, group: &str) -> bool {
        if uuid.trim().is_empty() || group.trim().is_empty() {
            return false;
        }
        let store = self.store.read();
        let mut visited = HashSet::new();
        if let Some(k) = key(&store.users, uuid) {
            store.users[&k]
                .groups
                .iter()
                .any(|g| inherits_group(g, group.trim(), &store, &mut visited))
        } else {
            inherits_group("default", group.trim(), &store, &mut visited)
        }
    }

    pub fn allowed_rules(&self, uuid: &str) -> Vec<String> {
        self.effective_decisions(uuid)
            .into_iter()
            .filter_map(|(n, allow)| allow.then_some(n))
            .collect()
    }

    pub fn denied_rules(&self, uuid: &str) -> Vec<String> {
        self.effective_decisions(uuid)
            .into_iter()
            .filter_map(|(n, allow)| (!allow).then_some(n))
            .collect()
    }

    fn effective_decisions(&self, uuid: &str) -> HashMap<String, bool> {
        let store = self.store.read();
        let mut decisions = HashMap::new();
        let mut visited = HashSet::new();
        if let Some(k) = key(&store.users, uuid) {
            let user = &store.users[&k];
            for group in &user.groups {
                apply_group(group, &store, &mut visited, &mut decisions);
            }
            apply_raw_nodes(&user.nodes, &mut decisions);
        } else {
            apply_group("default", &store, &mut visited, &mut decisions);
        }
        decisions
    }
}

// Keep operator spellings in public snapshots and XML; compare identities independently.
pub(super) fn key<T>(map: &HashMap<String, T>, wanted: &str) -> Option<String> {
    if map.contains_key(wanted) {
        return Some(wanted.to_string());
    }
    map.keys().find(|k| same(k, wanted)).cloned()
}
fn contains(set: &HashSet<String>, value: &str) -> bool {
    set.contains(value) || set.iter().any(|v| same(v, value))
}
pub(super) fn insert(set: &mut HashSet<String>, value: &str) -> bool {
    if contains(set, value) {
        false
    } else {
        set.insert(value.to_string())
    }
}
fn remove(set: &mut HashSet<String>, value: &str) -> bool {
    if set.remove(value) {
        return true;
    }
    let Some(k) = set.iter().find(|v| same(v, value)).cloned() else {
        return false;
    };
    set.remove(&k)
}

fn user_mut<'a>(store: &'a mut PermissionStore, uuid: &str) -> &'a mut PermissionUser {
    let k = key(&store.users, uuid).unwrap_or_else(|| uuid.to_string());
    store.users.entry(k).or_insert_with(|| PermissionUser {
        uuid: uuid.to_string(),
        groups: HashSet::from(["default".to_string()]),
        ..Default::default()
    })
}
fn group_mut<'a>(store: &'a mut PermissionStore, name: &str) -> &'a mut PermissionGroup {
    let k = key(&store.groups, name).unwrap_or_else(|| name.to_string());
    store.groups.entry(k).or_insert_with(|| PermissionGroup {
        name: name.to_string(),
        ..Default::default()
    })
}
fn seed_group(
    store: &mut PermissionStore,
    name: &str,
    parent: Option<&str>,
    nodes: &[&str],
) -> bool {
    let seeded_key = key(&store.seeded_defaults, name).unwrap_or_else(|| name.to_string());
    let mut changed = !store.seeded_defaults.contains_key(&seeded_key);
    let seeded = store.seeded_defaults.entry(seeded_key).or_default();
    let group_key = key(&store.groups, name).unwrap_or_else(|| name.to_string());
    if !store.groups.contains_key(&group_key) {
        let mut group = PermissionGroup {
            name: name.to_string(),
            ..Default::default()
        };
        if let Some(parent) = parent {
            group.parents.insert(parent.to_string());
        }
        store.groups.insert(group_key.clone(), group);
        seeded.clear();
        changed = true;
    }
    let group = store.groups.get_mut(&group_key).unwrap();
    for node in nodes {
        if insert(seeded, node) {
            changed = true;
            if !contains(&group.nodes, &format!("-{node}")) {
                insert(&mut group.nodes, node);
            }
        }
    }
    changed
}

const LEGACY_DEFAULT_GROUP_NODES: &[&str] = &[
    nodes::HELP,
    nodes::RESOURCE_LOAD_PROP,
    nodes::RESOURCE_UNLOAD_PROP,
    nodes::RESOURCE_LOAD_AVATAR,
    nodes::RESOURCE_UNLOAD_AVATAR,
    nodes::RESOURCE_LOAD_WORLD,
    nodes::RESOURCE_UNLOAD_WORLD,
    nodes::OWNERSHIP_TRANSFER,
    nodes::OWNERSHIP_REMOVE,
    nodes::OWNERSHIP_GET,
    nodes::CONTENT_SHARE_DELETE,
    nodes::CONTENT_SHARE_CREATE,
];
const LEGACY_MODERATOR_GROUP_NODES: &[&str] = &[
    nodes::MODERATION_BAN,
    nodes::MODERATION_KICK,
    nodes::MODERATION_IP_BAN,
    nodes::MODERATION_UNBAN,
    nodes::MODERATION_UNBAN_IP,
    nodes::MODERATION_MESSAGE,
    nodes::MODERATION_MESSAGE_ALL,
    nodes::MODERATION_TELEPORT,
    nodes::MODERATION_ANNOUNCE,
    nodes::MODERATION_GLOBAL_LOCK,
    nodes::MODERATION_HEADLESS_AUDIO,
    nodes::MODERATION_OPUS_BITRATE,
    nodes::PERMISSIONS_VIEW,
    nodes::RESOURCE_LOCK_BYPASS_AVATAR,
    nodes::RESOURCE_LOCK_BYPASS_PROP,
    nodes::RESOURCE_LOCK_BYPASS_WORLD,
    nodes::RESOURCE_LOCK_BYPASS_SERVER,
];

fn seed_legacy_group(
    store: &mut PermissionStore,
    name: &str,
    parent: Option<&str>,
    nodes: &[&str],
    legacy_nodes: &[&str],
) -> bool {
    if key(&store.groups, name).is_none() {
        return seed_group(store, name, parent, nodes);
    }
    let mut history_added = false;
    if key(&store.seeded_defaults, name).is_none() {
        let seeded = store.seeded_defaults.entry(name.to_string()).or_default();
        for node in legacy_nodes {
            history_added |= insert(seeded, node);
        }
    }
    seed_group(store, name, parent, nodes) | history_added
}
fn inherits_group(
    name: &str,
    target: &str,
    store: &PermissionStore,
    visited: &mut HashSet<String>,
) -> bool {
    if same(name, target) {
        return true;
    }
    if !visited.insert(basis_protocol::permissions::ordinal_ignore_case_key(name)) {
        return false;
    }
    key(&store.groups, name).is_some_and(|k| {
        store.groups[&k]
            .parents
            .iter()
            .any(|p| inherits_group(p, target, store, visited))
    })
}
fn apply_group(
    name: &str,
    store: &PermissionStore,
    visited: &mut HashSet<String>,
    decisions: &mut HashMap<String, bool>,
) {
    if !visited.insert(basis_protocol::permissions::ordinal_ignore_case_key(name)) {
        return;
    }
    let Some(k) = key(&store.groups, name) else {
        return;
    };
    let group = &store.groups[&k];
    for parent in &group.parents {
        apply_group(parent, store, visited, decisions);
    }
    apply_raw_nodes(&group.nodes, decisions);
}
fn apply_raw_nodes(raw_nodes: &HashSet<String>, decisions: &mut HashMap<String, bool>) {
    for raw in raw_nodes {
        let raw = raw.trim();
        let (node, allow) = raw
            .strip_prefix('-')
            .map(|n| (n.trim(), false))
            .unwrap_or((raw, true));
        if node.is_empty() {
            continue;
        }
        let node = basis_protocol::permissions::ordinal_ignore_case_key(node);
        if matches!(decisions.get(&node), Some(false)) {
            continue;
        }
        decisions.insert(node, allow);
    }
}
fn check_node(decisions: &HashMap<String, bool>, node: &str) -> bool {
    let node = basis_protocol::permissions::ordinal_ignore_case_key(node.trim());
    if node.is_empty() {
        return false;
    }
    if let Some(value) = decisions.get(&node) {
        return *value;
    }
    let mut current = node.as_str();
    while let Some((prefix, _)) = current.rsplit_once('.') {
        if let Some(value) = decisions.get(&format!("{prefix}.*")) {
            return *value;
        }
        current = prefix;
    }
    decisions.get(nodes::ALL).copied().unwrap_or(false)
}
