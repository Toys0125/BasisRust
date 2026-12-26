use basis_protocol::messages::OwnershipTransferMessage;
use parking_lot::RwLock;
use std::{collections::HashMap, sync::Arc};

#[derive(Debug, Clone, Default)]
pub struct OwnershipState {
    by_object: Arc<RwLock<HashMap<String, u16>>>,
}

impl OwnershipState {
    pub fn request_new_or_existing(&self, ownership_id: &str, requester: u16) -> u16 {
        let mut by_object = self.by_object.write();
        *by_object
            .entry(ownership_id.to_string())
            .or_insert(requester)
    }

    pub fn switch_ownership(&self, ownership_id: &str, new_owner: u16) -> u16 {
        self.by_object
            .write()
            .insert(ownership_id.to_string(), new_owner);
        new_owner
    }

    pub fn remove_if_owner(&self, ownership_id: &str, owner: u16) -> bool {
        let mut by_object = self.by_object.write();
        if by_object.get(ownership_id).copied() == Some(owner) {
            by_object.remove(ownership_id);
            true
        } else {
            false
        }
    }

    pub fn remove_player(&self, player_id: u16) -> Vec<OwnershipTransferMessage> {
        let mut by_object = self.by_object.write();
        let keys: Vec<_> = by_object
            .iter()
            .filter_map(|(object, owner)| (*owner == player_id).then_some(object.clone()))
            .collect();
        let mut removed = Vec::with_capacity(keys.len());
        for key in keys {
            by_object.remove(&key);
            removed.push(OwnershipTransferMessage {
                player_id,
                ownership_id: key,
            });
        }
        removed
    }

    pub fn all(&self) -> Vec<OwnershipTransferMessage> {
        self.by_object
            .read()
            .iter()
            .map(|(ownership_id, player_id)| OwnershipTransferMessage {
                player_id: *player_id,
                ownership_id: ownership_id.clone(),
            })
            .collect()
    }

    pub fn reset(&self) {
        self.by_object.write().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_removes_player_owned_objects() {
        let state = OwnershipState::default();
        state.switch_ownership("a", 7);
        state.switch_ownership("b", 8);
        let removed = state.remove_player(7);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].ownership_id, "a");
    }
}
