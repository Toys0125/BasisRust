//! Per-verified-DID Cilbox storage, independent of the server's legacy database.json.
mod domain;
mod file;
mod memory;
mod rate_limit;
#[cfg(test)]
mod tests;

use crate::admin::{StorageAdminAction, StorageAdminReply};
use anyhow::Result;
use basis_protocol::storage::{StorageReply, StorageRequest, DEFAULT_BYTES_PER_PLAYER};
#[cfg(feature = "sql-storage")]
pub(crate) use domain::{apply_request, is_write, quota_allows};
pub(crate) use domain::{reply, valid_owner, PlayerRecord};
use file::FilePlayerStorage;
use memory::MemoryPlayerStorage;
use parking_lot::Mutex;
pub(crate) use rate_limit::RateLimiter;
use std::{path::PathBuf, sync::Arc};

#[derive(Debug)]
enum LocalBackend {
    Memory(Mutex<MemoryPlayerStorage>),
    File(FilePlayerStorage),
}

/// Clones share records, quota accounting and per-owner admission budgets.
#[derive(Debug, Clone)]
pub struct PlayerStorage(Arc<LocalBackend>);

impl PlayerStorage {
    pub fn new(root: Option<PathBuf>) -> Result<Self> {
        let backend = match root {
            Some(root) => LocalBackend::File(FilePlayerStorage::new(root)?),
            None => LocalBackend::Memory(Mutex::default()),
        };
        Ok(Self(Arc::new(backend)))
    }

    pub fn execute(
        &self,
        owner: &str,
        request: StorageRequest,
        per_player_limit: usize,
        total_limit: usize,
    ) -> StorageReply {
        match self.0.as_ref() {
            LocalBackend::Memory(storage) => {
                storage
                    .lock()
                    .execute(owner, request, per_player_limit, total_limit)
            }
            LocalBackend::File(storage) => {
                storage.execute(owner, request, per_player_limit, total_limit)
            }
        }
    }

    /// Operator-only access, serialized with client requests and accounting.
    pub fn admin(&self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        action.validate()?;
        match self.0.as_ref() {
            LocalBackend::Memory(storage) => storage.lock().admin(action),
            LocalBackend::File(storage) => storage.admin(action),
        }
    }

    pub fn default_limit() -> usize {
        DEFAULT_BYTES_PER_PLAYER
    }
}
