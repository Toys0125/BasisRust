use parking_lot::RwLock;
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone, Default)]
pub struct NetIdState {
    by_name: Arc<RwLock<HashMap<String, u16>>>,
    next_id: Arc<RwLock<u32>>,
    per_peer_assigned: Arc<RwLock<HashMap<u16, usize>>>,
    reserved_name: Option<Arc<str>>,
}

impl NetIdState {
    /// Reserve a server-owned shared service before accepting client registrations.
    /// Clients may discover the existing mapping without creating or owning it.
    pub fn with_reserved_name(name: &str) -> Self {
        Self {
            by_name: Arc::new(RwLock::new(HashMap::from([(name.to_owned(), 0)]))),
            next_id: Arc::new(RwLock::new(1)),
            reserved_name: Some(Arc::from(name)),
            ..Self::default()
        }
    }

    pub fn add_or_find_for_peer(
        &self,
        name: &str,
        peer_id: u16,
        max_per_peer: usize,
    ) -> Option<(u16, bool)> {
        if let Some(id) = self.by_name.read().get(name).copied() {
            return Some((id, true));
        }
        let mut by_name = self.by_name.write();
        if let Some(id) = by_name.get(name).copied() {
            return Some((id, true));
        }
        let mut counts = self.per_peer_assigned.write();
        let assigned = counts.get(&peer_id).copied().unwrap_or(0);
        if assigned >= max_per_peer {
            return None;
        }
        let mut next = self.next_id.write();
        if *next > u16::MAX as u32 {
            return None;
        }
        let id = *next as u16;
        *next += 1;
        by_name.insert(name.to_string(), id);
        counts.insert(peer_id, assigned + 1);
        Some((id, false))
    }

    pub fn remove_peer(&self, peer_id: u16) {
        self.per_peer_assigned.write().remove(&peer_id);
    }

    pub fn find(&self, name: &str) -> Option<u16> {
        self.by_name.read().get(name).copied()
    }

    pub fn all(&self) -> Vec<(String, u16)> {
        self.by_name
            .read()
            .iter()
            .map(|(name, id)| (name.clone(), *id))
            .collect()
    }

    pub fn reset(&self) {
        // Match registration's lock order and keep the reserved mapping visible
        // throughout reset; a client must never win a new allocation for it.
        let mut by_name = self.by_name.write();
        let mut counts = self.per_peer_assigned.write();
        let mut next_id = self.next_id.write();
        by_name.clear();
        counts.clear();
        *next_id = if let Some(name) = &self.reserved_name {
            by_name.insert(name.to_string(), 0);
            1
        } else {
            0
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn net_id_namespace_exhausts_gracefully_and_preserves_live_names_until_reset() {
        let state = NetIdState::default();
        for id in 0..=u16::MAX {
            assert_eq!(
                state.add_or_find_for_peer(&format!("name-{id}"), 1, 65536),
                Some((id, false))
            );
        }
        assert_eq!(state.add_or_find_for_peer("overflow", 2, 1), None);
        assert_eq!(
            state.add_or_find_for_peer("name-65535", 2, 0),
            Some((u16::MAX, true))
        );
        state.remove_peer(1);
        assert_eq!(state.find("name-0"), Some(0));
        assert_eq!(state.add_or_find_for_peer("still-overflow", 2, 1), None);
        state.reset();
        assert_eq!(state.find("name-0"), None);
        assert_eq!(
            state.add_or_find_for_peer("new-session", 2, 1),
            Some((0, false))
        );
        assert_eq!(state.add_or_find_for_peer("peer-quota", 2, 1), None);
    }
}
