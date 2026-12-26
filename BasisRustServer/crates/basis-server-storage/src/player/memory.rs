//! In-memory accounts and their cached logical and serialized sizes.
use super::{
    domain::{apply_request_with_usage, is_write, quota_allows, PlayerRecord},
    RateLimiter,
};
use crate::admin::{StorageAdminAction, StorageAdminReply};
use anyhow::Result;
use basis_protocol::storage::{StorageReply, StorageRequest, StorageStatus};
use std::{borrow::Cow, collections::HashMap};

#[derive(Debug, Default)]
pub(super) struct MemoryPlayerStorage {
    records: HashMap<String, MemoryEntry>,
    memory_bytes: usize,
    budgets: RateLimiter,
}

#[derive(Debug)]
struct MemoryEntry {
    record: PlayerRecord,
    serialized_bytes: usize,
    logical_bytes: usize,
}

impl MemoryEntry {
    fn new(record: PlayerRecord, logical_bytes: usize) -> Self {
        let serialized_bytes = if record.scopes.is_empty() {
            0
        } else {
            let mut writer = CountingWriter::default();
            serde_json::to_writer(&mut writer, &record)
                .expect("player record contains only strings and bytes");
            writer.0
        };
        Self {
            record,
            serialized_bytes,
            logical_bytes,
        }
    }
}

#[derive(Default)]
struct CountingWriter(usize);

impl std::io::Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl MemoryPlayerStorage {
    pub(super) fn execute(
        &mut self,
        owner: &str,
        request: StorageRequest,
        per_player_limit: usize,
        total_limit: usize,
    ) -> StorageReply {
        let limit = match self.budgets.admit(owner, &request, per_player_limit) {
            Ok(limit) => limit,
            Err(reply) => return reply,
        };
        let (old_bytes, old_used, record) = match self.records.get(owner) {
            Some(entry) => (
                entry.serialized_bytes,
                entry.logical_bytes,
                Cow::Borrowed(&entry.record),
            ),
            None => (
                0,
                0,
                Cow::Owned(PlayerRecord {
                    owner: if is_write(request.op) {
                        owner.to_owned()
                    } else {
                        String::new()
                    },
                    ..Default::default()
                }),
            ),
        };
        let (mut reply, updated) = apply_request_with_usage(&record, request, limit, old_used);
        if let Some(next) = updated {
            let entry = MemoryEntry::new(next, reply.used as usize);
            let next_bytes = self
                .memory_bytes
                .saturating_sub(old_bytes)
                .saturating_add(entry.serialized_bytes);
            if !quota_allows(self.memory_bytes, next_bytes, total_limit) {
                reply.status = StorageStatus::Full;
                reply.used = old_used as i32;
                return reply;
            }
            self.memory_bytes = next_bytes;
            if entry.record.scopes.is_empty() {
                self.records.remove(owner);
            } else {
                self.records.insert(owner.to_owned(), entry);
            }
        }
        reply
    }

    pub(super) fn admin(&mut self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        match action {
            StorageAdminAction::Statistics => Ok(StorageAdminReply::Statistics {
                backend: "memory",
                records: self.records.len() as u64,
                bytes: self.memory_bytes as u64,
            }),
            StorageAdminAction::Inspect(owner) => {
                let record = self
                    .records
                    .get(&owner)
                    .map(|entry| entry.record.clone())
                    .unwrap_or_default();
                Ok(StorageAdminReply::Inspection {
                    owner,
                    record: record.into(),
                })
            }
            StorageAdminAction::Wipe(owner) => {
                if let Some(entry) = self.records.remove(&owner) {
                    self.memory_bytes -= entry.serialized_bytes;
                }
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

    #[test]
    fn memory_global_quota_preserves_data_and_reclaims_cleared_accounts() {
        let mut storage = MemoryPlayerStorage::default();
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Set, "one", 64), 1024, 0)
                .status,
            StorageStatus::Ok
        );
        let total = storage.memory_bytes;
        let full = storage.execute("bob", request(StorageOp::Set, "one", 64), 1024, total);
        assert_eq!(full.status, StorageStatus::Full);
        assert_eq!(full.used, 0);
        assert_eq!(storage.records.len(), 1);
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Get, "one", 0), 1024, total)
                .value,
            vec![1; 64]
        );
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Clear, "one", 0), 1024, total)
                .status,
            StorageStatus::Ok
        );
        assert_eq!(storage.memory_bytes, 0);
        assert!(storage.records.is_empty());
        assert_eq!(
            storage
                .execute("bob", request(StorageOp::Set, "one", 64), 1024, total)
                .status,
            StorageStatus::Ok
        );
    }

    #[test]
    fn memory_entry_caches_exact_serialized_and_logical_sizes() {
        let mut storage = MemoryPlayerStorage::default();
        let owner = "did:key:alice";
        let mut set = request(StorageOp::Set, "line\n\u{263a}", 255);
        set.key = r#"score"\世界"#.into();
        let reply = storage.execute(owner, set, 1024, 0);
        assert_eq!(reply.status, StorageStatus::Ok);
        let entry = &storage.records[owner];
        assert_eq!(
            entry.serialized_bytes,
            serde_json::to_vec(&entry.record).unwrap().len()
        );
        assert_eq!(entry.logical_bytes, entry.record.used());
        assert_eq!(entry.logical_bytes, reply.used as usize);
    }
}
