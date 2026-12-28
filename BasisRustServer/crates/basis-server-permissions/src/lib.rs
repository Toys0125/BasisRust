mod store;
mod xml;

#[cfg(test)]
mod tests;

use anyhow::Result;
use basis_protocol::permissions::ordinal_ignore_case_equal as same;
use parking_lot::{Mutex, RwLock};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use xml::{load_permissions, save_permissions};

pub use basis_protocol::permissions::nodes;
pub use store::{PermissionGroup, PermissionStore, PermissionUser};

#[derive(Debug)]
struct Pending {
    file_support: bool,
    dirty_since: Option<Instant>,
    changes: Vec<Option<String>>,
}

#[derive(Debug, Clone)]
pub struct PermissionManager {
    path: Arc<RwLock<PathBuf>>,
    store: Arc<RwLock<PermissionStore>>,
    pending: Arc<Mutex<Pending>>,
}

impl Default for PermissionManager {
    fn default() -> Self {
        Self {
            path: Arc::new(RwLock::new(PathBuf::from("permissions.xml"))),
            store: Arc::new(RwLock::new(PermissionStore::default())),
            pending: Arc::new(Mutex::new(Pending {
                file_support: true,
                dirty_since: None,
                changes: Vec::new(),
            })),
        }
    }
}

impl PermissionManager {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let manager = Self::default();
        manager.set_xml_path(path);
        manager
    }

    pub fn get_xml_path(&self) -> PathBuf {
        self.path.read().clone()
    }
    pub fn set_xml_path(&self, path: impl Into<PathBuf>) {
        *self.path.write() = path.into();
    }

    /// Memory-only operation also skips imports, matching BasisVR's disk-disabled startup.
    pub fn set_file_support(&self, enabled: bool) {
        self.pending.lock().file_support = enabled;
    }

    pub fn load_from_xml(&self) -> Result<()> {
        self.load_from_xml_path(self.get_xml_path())
    }

    pub fn load_from_xml_path(&self, path: impl Into<PathBuf>) -> Result<()> {
        if !self.pending.lock().file_support {
            return Ok(());
        }
        let path = path.into();
        let loaded = load_permissions(&path)?;
        let mut store = self.store.write();
        let changed = *store != loaded;
        *store = loaded;
        let mut pending = self.pending.lock();
        pending.dirty_since = None;
        if changed {
            enqueue(&mut pending.changes, None);
        }
        self.set_xml_path(path);
        Ok(())
    }

    pub fn save_to_xml(&self) -> Result<()> {
        self.save_to_xml_path(self.get_xml_path())
    }

    pub fn save_to_xml_path(&self, path: impl AsRef<Path>) -> Result<()> {
        // Holding the store read lock prevents a concurrent edit being marked clean by this save.
        let store = self.store.read();
        let mut pending = self.pending.lock();
        if !pending.file_support {
            return Ok(());
        }
        let is_primary_path = path.as_ref() == self.get_xml_path().as_path();
        save_permissions(path.as_ref(), &store)?;
        if is_primary_path {
            pending.dirty_since = None;
        }
        Ok(())
    }

    pub fn flush_pending_save(&self) -> Result<()> {
        self.save_pending(false)
    }

    /// The server tick drives the same 750 ms trailing-edge debounce as BasisVR.
    pub fn save_if_due(&self) -> Result<()> {
        self.save_pending(true)
    }

    fn save_pending(&self, require_due: bool) -> Result<()> {
        let store = self.store.read();
        let mut pending = self.pending.lock();
        let Some(since) = pending.dirty_since else {
            return Ok(());
        };
        if !pending.file_support || (require_due && since.elapsed() < Duration::from_millis(750)) {
            return Ok(());
        }
        save_permissions(&self.get_xml_path(), &store)?;
        pending.dirty_since = None;
        Ok(())
    }

    /// None means refresh all players; Some(uuid) means refresh that player.
    pub fn take_changes(&self) -> Vec<Option<String>> {
        std::mem::take(&mut self.pending.lock().changes)
    }

    fn mutate(&self, uuid: Option<&str>, f: impl FnOnce(&mut PermissionStore) -> bool) -> bool {
        let mut store = self.store.write();
        let changed = f(&mut store);
        if changed {
            let mut pending = self.pending.lock();
            pending.dirty_since = Some(Instant::now());
            enqueue(&mut pending.changes, uuid.map(str::to_string));
        }
        changed
    }
}

fn enqueue(changes: &mut Vec<Option<String>>, change: Option<String>) {
    if changes.iter().any(|old| match (old, &change) {
        (None, None) => true,
        (Some(a), Some(b)) => same(a, b),
        _ => false,
    }) {
        return;
    }
    changes.push(change);
}
