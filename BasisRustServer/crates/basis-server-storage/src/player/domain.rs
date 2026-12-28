//! Shared record format, quota policy and protocol operations for all built-in stores.
use anyhow::Result;
use basis_protocol::storage::{StorageOp, StorageReply, StorageRequest, StorageStatus};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct PlayerRecord {
    pub(crate) owner: String,
    pub(crate) scopes: BTreeMap<String, BTreeMap<String, Vec<u8>>>,
}

impl PlayerRecord {
    pub(crate) fn decode(owner: &str, data: Option<&[u8]>) -> Result<Self> {
        let Some(bytes) = data else {
            return Ok(Self {
                owner: owner.to_owned(),
                ..Self::default()
            });
        };
        let record: Self = serde_json::from_slice(bytes)?;
        anyhow::ensure!(record.owner == owner, "player storage DID mismatch");
        Ok(record)
    }

    /// An empty account is removed and consumes no serialized quota.
    pub(crate) fn payload(&self) -> Result<Vec<u8>> {
        if self.scopes.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(serde_json::to_vec(self)?)
        }
    }

    pub(crate) fn used(&self) -> usize {
        self.scopes
            .iter()
            .map(|(scope, entries)| {
                3 + scope.len()
                    + entries
                        .iter()
                        .map(|(key, value)| 3 + key.len() + value.len())
                        .sum::<usize>()
            })
            .sum()
    }

    fn entry_count(&self) -> usize {
        self.scopes.values().map(BTreeMap::len).sum()
    }
}

/// Existing over-quota accounts can recover by reducing their usage.
pub(crate) fn quota_allows(current: usize, next: usize, limit: usize) -> bool {
    limit == 0 || next <= limit || next < current
}

pub(crate) fn valid_owner(owner: &str) -> bool {
    !owner.is_empty() && owner.len() <= 4096
}

pub(crate) fn is_write(op: StorageOp) -> bool {
    matches!(op, StorageOp::Set | StorageOp::Delete | StorageOp::Clear)
}

pub(crate) fn reply(request: &StorageRequest, limit: usize, status: StorageStatus) -> StorageReply {
    StorageReply {
        op: request.op,
        id: request.id,
        status,
        used: 0,
        limit: limit as i32,
        value: Vec::new(),
        keys: Vec::new(),
    }
}

pub(crate) fn apply_request(
    record: &PlayerRecord,
    request: StorageRequest,
    limit: usize,
) -> (StorageReply, Option<PlayerRecord>) {
    apply_request_with_usage(record, request, limit, record.used())
}

pub(super) fn apply_request_with_usage(
    record: &PlayerRecord,
    request: StorageRequest,
    limit: usize,
    used: usize,
) -> (StorageReply, Option<PlayerRecord>) {
    let mut reply = reply(&request, limit, StorageStatus::Ok);
    reply.used = used as i32;
    match request.op {
        StorageOp::Get => {
            if let Some(value) = record
                .scopes
                .get(&request.scope)
                .and_then(|s| s.get(&request.key))
            {
                reply.value = value.clone();
            } else {
                reply.status = StorageStatus::NotFound;
            }
            return (reply, None);
        }
        StorageOp::Keys => {
            reply.keys = record
                .scopes
                .get(&request.scope)
                .map(|s| s.keys().cloned().collect())
                .unwrap_or_default();
            return (reply, None);
        }
        StorageOp::Usage => return (reply, None),
        _ => {}
    }
    let mut next = record.clone();
    match request.op {
        StorageOp::Set => {
            if !next.scopes.contains_key(&request.scope) && next.scopes.len() >= 64 {
                reply.status = StorageStatus::Full;
                return (reply, None);
            }
            if !next
                .scopes
                .get(&request.scope)
                .is_some_and(|s| s.contains_key(&request.key))
                && next.entry_count() >= 1024
            {
                reply.status = StorageStatus::Full;
                return (reply, None);
            }
            next.scopes
                .entry(request.scope)
                .or_default()
                .insert(request.key, request.value);
        }
        StorageOp::Delete => {
            let Some(entries) = next.scopes.get_mut(&request.scope) else {
                reply.status = StorageStatus::NotFound;
                return (reply, None);
            };
            if entries.remove(&request.key).is_none() {
                reply.status = StorageStatus::NotFound;
                return (reply, None);
            }
            if entries.is_empty() {
                next.scopes.remove(&request.scope);
            }
        }
        StorageOp::Clear => {
            if next.scopes.remove(&request.scope).is_none() {
                return (reply, None);
            }
        }
        _ => unreachable!(),
    }
    let next_used = next.used();
    if !quota_allows(used, next_used, limit) {
        reply.status = StorageStatus::Full;
        return (reply, None);
    }
    reply.used = next_used as i32;
    (reply, Some(next))
}
