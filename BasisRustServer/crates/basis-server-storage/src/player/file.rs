//! Directory-locked player records and a recoverable serialized-byte ledger.
use super::{
    domain::{apply_request, quota_allows, reply, PlayerRecord},
    RateLimiter,
};
use crate::{
    admin::{StorageAdminAction, StorageAdminReply},
    atomic_write_with, sync_directory,
};
use anyhow::{Context, Result};
use basis_protocol::storage::{StorageReply, StorageRequest, StorageStatus};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, path::PathBuf};

#[derive(Debug)]
pub(super) struct FilePlayerStorage {
    root: PathBuf,
    limits: Mutex<RateLimiter>,
    directory: Mutex<fs::File>,
}

#[derive(Serialize, Deserialize)]
struct FileUsage {
    used: usize,
    dirty: bool,
}

struct PlayerFileGuard<'a>(MutexGuard<'a, fs::File>);

impl Drop for PlayerFileGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

#[derive(Debug)]
struct PlayerStorageQuotaExceeded;

impl std::fmt::Display for PlayerStorageQuotaExceeded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("global player storage quota exceeded")
    }
}

impl std::error::Error for PlayerStorageQuotaExceeded {}

impl FilePlayerStorage {
    pub(super) fn new(root: PathBuf) -> Result<Self> {
        fs::create_dir_all(&root)
            .with_context(|| format!("creating player storage {}", root.display()))?;
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".lock"))?;
        let storage = Self {
            root,
            limits: Mutex::default(),
            directory: Mutex::new(file),
        };
        {
            let _guard = storage.lock_files()?;
            storage.reconcile_files()?;
        }
        Ok(storage)
    }

    fn lock_files(&self) -> Result<PlayerFileGuard<'_>> {
        // Serialize clones before locking their shared handle. The OS lock then
        // excludes independently opened stores until this entire operation ends.
        let file = self.directory.lock();
        file.lock().context("locking player storage directory")?;
        Ok(PlayerFileGuard(file))
    }

    fn write_file_usage(&self, used: usize, dirty: bool) -> Result<()> {
        let path = self.root.join(".usage");
        let bytes = serde_json::to_vec(&FileUsage { used, dirty })?;
        atomic_write_with(&path, |file| file.write_all(&bytes), sync_directory)
    }

    /// Reconcile once at startup, or recover an interrupted record/ledger update.
    /// Callers hold the directory's OS lock throughout reconciliation and writes.
    fn reconcile_files(&self) -> Result<usize> {
        let root = &self.root;
        let mut used = 0usize;
        for entry in fs::read_dir(root)? {
            let path = entry?.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            let bytes = fs::read(&path)?;
            if let Ok(record) = serde_json::from_slice::<PlayerRecord>(&bytes) {
                if record.scopes.is_empty() && self.file_for(&record.owner) == path {
                    fs::remove_file(&path)?;
                    continue;
                }
            }
            used = used
                .checked_add(bytes.len())
                .context("player storage size overflow")?;
        }
        sync_directory(root)?;
        self.write_file_usage(used, false)?;
        Ok(used)
    }

    fn file_usage(&self) -> Result<usize> {
        let path = self.root.join(".usage");
        match fs::read(path) {
            Ok(bytes) => {
                if let Ok(FileUsage { used, dirty: false }) = serde_json::from_slice(&bytes) {
                    return Ok(used);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.reconcile_files()
    }

    fn file_for(&self, owner: &str) -> PathBuf {
        let digest = Sha256::digest(owner.as_bytes());
        self.root.join(format!("{digest:x}.json"))
    }

    fn read_account(&self, owner: &str) -> Result<PlayerRecord> {
        match fs::read(self.file_for(owner)) {
            Ok(bytes) => PlayerRecord::decode(owner, Some(&bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                PlayerRecord::decode(owner, None)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn save_account(
        &self,
        owner: &str,
        record: &PlayerRecord,
        max_total_bytes: usize,
    ) -> Result<()> {
        let path = self.file_for(owner);
        let bytes = record.payload()?;
        let used = self.file_usage()?;
        let old = match fs::metadata(&path) {
            Ok(metadata) => usize::try_from(metadata.len())?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        let next = used
            .checked_sub(old)
            .context("player storage accounting mismatch")?
            .checked_add(bytes.len())
            .context("player storage size overflow")?;
        if !quota_allows(used, next, max_total_bytes) {
            return Err(PlayerStorageQuotaExceeded.into());
        }
        // Persist the recovery marker before changing data. If any step fails or
        // the process exits, the next operation rebuilds the ledger from files.
        self.write_file_usage(used, true)?;
        if bytes.is_empty() {
            match fs::remove_file(&path) {
                Ok(()) => sync_directory(&self.root)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        } else {
            atomic_write_with(&path, |file| file.write_all(&bytes), sync_directory)?;
        }
        self.write_file_usage(next, false)
    }

    pub(super) fn execute(
        &self,
        owner: &str,
        request: StorageRequest,
        per_player_limit: usize,
        total_limit: usize,
    ) -> StorageReply {
        // Admission ends before waiting for either directory lock or doing I/O.
        let admission = self.limits.lock().admit(owner, &request, per_player_limit);
        let limit = match admission {
            Ok(limit) => limit,
            Err(reply) => return reply,
        };
        let Ok(_guard) = self.lock_files() else {
            return reply(&request, limit, StorageStatus::Unavailable);
        };
        let Ok(record) = self.read_account(owner) else {
            return reply(&request, limit, StorageStatus::Unavailable);
        };
        let (mut reply, updated) = apply_request(&record, request, limit);
        if let Some(next) = updated {
            if let Err(error) = self.save_account(owner, &next, total_limit) {
                reply.status = if error.downcast_ref::<PlayerStorageQuotaExceeded>().is_some() {
                    StorageStatus::Full
                } else {
                    tracing::warn!(%owner, error = %error, "player storage save failed");
                    StorageStatus::Unavailable
                };
                reply.used = record.used() as i32;
            }
        }
        reply
    }

    pub(super) fn admin(&self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        let _guard = self.lock_files()?;
        match action {
            StorageAdminAction::Statistics => {
                let bytes = self.file_usage()? as u64;
                let mut records = 0;
                for entry in fs::read_dir(&self.root)? {
                    let entry = entry?;
                    if entry.path().extension().is_some_and(|ext| ext == "json")
                        && entry.file_type()?.is_file()
                    {
                        records += 1;
                    }
                }
                Ok(StorageAdminReply::Statistics {
                    backend: "file",
                    records,
                    bytes,
                })
            }
            StorageAdminAction::Inspect(owner) => {
                let record = self.read_account(&owner)?;
                Ok(StorageAdminReply::Inspection {
                    owner,
                    record: record.into(),
                })
            }
            StorageAdminAction::Wipe(owner) => {
                // Do not decode the old record: operators can wipe corrupt saves.
                self.save_account(&owner, &PlayerRecord::default(), 0)?;
                Ok(StorageAdminReply::Wiped { owner })
            }
            StorageAdminAction::RepairAccounting => {
                anyhow::bail!("accounting repair is supported only by SQL storage")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::player::tests::request;
    use basis_protocol::storage::StorageOp;
    use std::{sync::Arc, time::Duration};

    fn disk_bytes(storage: &FilePlayerStorage) -> usize {
        fs::read_dir(&storage.root)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .map(|path| fs::metadata(path).unwrap().len() as usize)
            .sum()
    }

    #[test]
    fn file_accounting_serializes_independent_instances_and_removes_empty_accounts() {
        let dir = tempfile::tempdir().unwrap();
        let first = Arc::new(FilePlayerStorage::new(dir.path().to_path_buf()).unwrap());
        assert_eq!(
            first
                .execute("alice", request(StorageOp::Set, "one", 64), 1024, 0)
                .status,
            StorageStatus::Ok
        );
        let size = disk_bytes(&first);
        assert_eq!(
            first
                .execute("alice", request(StorageOp::Clear, "one", 0), 1024, 0)
                .status,
            StorageStatus::Ok
        );
        assert!(!first.file_for("alice").exists());
        assert_eq!(first.file_usage().unwrap(), 0);
        let second = Arc::new(FilePlayerStorage::new(dir.path().to_path_buf()).unwrap());
        let a = first.clone();
        let b = second.clone();
        let one = std::thread::spawn(move || {
            a.execute("alice", request(StorageOp::Set, "one", 64), 1024, size)
        });
        let two = std::thread::spawn(move || {
            b.execute("bobby", request(StorageOp::Set, "one", 64), 1024, size)
        });
        let statuses = [one.join().unwrap().status, two.join().unwrap().status];
        assert_eq!(
            statuses.iter().filter(|s| **s == StorageStatus::Ok).count(),
            1
        );
        assert_eq!(
            statuses
                .iter()
                .filter(|s| **s == StorageStatus::Full)
                .count(),
            1
        );
        assert_eq!(first.file_usage().unwrap(), size);
        assert_eq!(disk_bytes(&first), size);
        for owner in ["alice", "bobby"] {
            first.execute(owner, request(StorageOp::Clear, "one", 0), 1024, 0);
        }
        assert_eq!(disk_bytes(&first), 0);
        assert_eq!(second.file_usage().unwrap(), 0);
    }

    #[test]
    fn file_ledger_recovers_interrupted_updates_and_cleans_legacy_empty_records() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(FilePlayerStorage::new(dir.path().to_path_buf()).unwrap());
        storage.execute("alice", request(StorageOp::Set, "one", 64), 1024, 0);
        storage
            .write_file_usage(storage.file_usage().unwrap(), true)
            .unwrap();
        fs::remove_file(storage.file_for("alice")).unwrap();
        assert_eq!(
            storage
                .execute("bobby", request(StorageOp::Set, "one", 16), 1024, 1000)
                .status,
            StorageStatus::Ok
        );
        assert_eq!(storage.file_usage().unwrap(), disk_bytes(&storage));
        let empty = PlayerRecord {
            owner: "legacy".into(),
            ..Default::default()
        };
        fs::write(
            storage.file_for("legacy"),
            serde_json::to_vec(&empty).unwrap(),
        )
        .unwrap();
        let restarted = Arc::new(FilePlayerStorage::new(dir.path().to_path_buf()).unwrap());
        assert!(!restarted.file_for("legacy").exists());
        assert_eq!(restarted.file_usage().unwrap(), disk_bytes(&restarted));
        assert_eq!(
            restarted
                .execute("bobby", request(StorageOp::Get, "one", 0), 1024, 1000)
                .value,
            vec![1; 16]
        );
    }

    #[test]
    fn operator_can_wipe_a_corrupt_record_without_decoding_it() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FilePlayerStorage::new(dir.path().to_path_buf()).unwrap();
        fs::write(storage.file_for("corrupt"), b"not JSON").unwrap();
        storage.write_file_usage(8, false).unwrap();
        assert!(storage
            .admin(StorageAdminAction::Inspect("corrupt".into()))
            .is_err());
        storage
            .admin(StorageAdminAction::Wipe("corrupt".into()))
            .unwrap();
        assert!(matches!(
            storage.admin(StorageAdminAction::Statistics).unwrap(),
            StorageAdminReply::Statistics {
                records: 0,
                bytes: 0,
                ..
            }
        ));
    }

    #[test]
    fn rate_limited_requests_finish_while_a_file_transaction_is_blocked() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FilePlayerStorage::new(dir.path().to_path_buf()).unwrap();
        std::thread::scope(|scope| {
            let guard = storage.lock_files().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            for _ in 0..2 {
                let tx = tx.clone();
                let storage = &storage;
                scope.spawn(move || {
                    // One oversized write from a full bucket is admitted. The
                    // other must be rejected while the first waits on the lock.
                    let reply = storage.execute("alice", request(StorageOp::Set, "one", 100), 1, 0);
                    tx.send(reply.status).unwrap();
                });
            }
            let rejected = rx.recv_timeout(Duration::from_secs(5));
            drop(guard);
            assert_eq!(rejected.unwrap(), StorageStatus::RateLimited);
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                StorageStatus::Full
            );
        });
    }
}
