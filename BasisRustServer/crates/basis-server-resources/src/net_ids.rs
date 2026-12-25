use parking_lot::RwLock;
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone, Default)]
pub struct NetIdState {
    inner: Arc<RwLock<NetIdTable>>,
}

#[derive(Debug, Default)]
struct NetIdTable {
    by_name: HashMap<String, u16>,
    // Keep one past u16::MAX representable so exhaustion cannot wrap to ID zero.
    next_id: u32,
    per_peer_assigned: HashMap<u16, usize>,
    reserved_name: Option<String>,
}

impl NetIdTable {
    fn reset(&mut self) {
        self.by_name.clear();
        self.per_peer_assigned.clear();
        self.next_id = if let Some(name) = &self.reserved_name {
            self.by_name.insert(name.clone(), 0);
            1
        } else {
            0
        };
    }
}

impl NetIdState {
    /// Reserve a server-owned shared service before accepting client registrations.
    /// Clients may discover the existing mapping without creating or owning it.
    pub fn with_reserved_name(name: &str) -> Self {
        let mut table = NetIdTable {
            reserved_name: Some(name.to_owned()),
            ..NetIdTable::default()
        };
        table.reset();
        Self {
            inner: Arc::new(RwLock::new(table)),
        }
    }

    pub fn add_or_find_for_peer(
        &self,
        name: &str,
        peer_id: u16,
        max_per_peer: usize,
    ) -> Option<(u16, bool)> {
        let mut table = self.inner.write();
        if let Some(&id) = table.by_name.get(name) {
            return Some((id, true));
        }
        let assigned = table.per_peer_assigned.get(&peer_id).copied().unwrap_or(0);
        if assigned >= max_per_peer {
            return None;
        }
        let id = u16::try_from(table.next_id).ok()?;
        table.next_id += 1;
        table.by_name.insert(name.to_owned(), id);
        table.per_peer_assigned.insert(peer_id, assigned + 1);
        Some((id, false))
    }

    pub fn remove_peer(&self, peer_id: u16) {
        self.inner.write().per_peer_assigned.remove(&peer_id);
    }

    pub fn find(&self, name: &str) -> Option<u16> {
        self.inner.read().by_name.get(name).copied()
    }

    pub fn all(&self) -> Vec<(String, u16)> {
        self.inner
            .read()
            .by_name
            .iter()
            .map(|(name, id)| (name.clone(), *id))
            .collect()
    }

    pub fn reset(&self) {
        self.inner.write().reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_registration_charges_only_the_winner_and_reset_keeps_the_reservation() {
        let state = NetIdState::with_reserved_name("service");
        let start = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            [1, 2]
                .map(|peer| {
                    let start = &start;
                    let state = state.clone();
                    scope.spawn(move || {
                        start.wait();
                        state.add_or_find_for_peer("shared", peer, 1).unwrap()
                    })
                })
                .map(|worker| worker.join().unwrap())
        });
        assert!(matches!(
            results,
            [(1, false), (1, true)] | [(1, true), (1, false)]
        ));
        let (winner, other) = if results[0].1 { (2, 1) } else { (1, 2) };
        assert_eq!(state.add_or_find_for_peer("extra", winner, 1), None);
        assert_eq!(
            state.add_or_find_for_peer("extra", other, 1),
            Some((2, false))
        );
        state.reset();
        assert_eq!(state.all(), vec![("service".into(), 0)]);
        assert_eq!(
            state.add_or_find_for_peer("service", winner, 0),
            Some((0, true))
        );
        assert_eq!(
            state.add_or_find_for_peer("next", winner, 1),
            Some((1, false))
        );
    }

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
