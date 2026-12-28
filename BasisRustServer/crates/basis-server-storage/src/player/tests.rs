use super::*;
use crate::admin::{StorageAdminAction as Action, StorageAdminReply as Reply};
use basis_protocol::storage::{StorageOp, StorageStatus};

pub(super) fn request(op: StorageOp, scope: &str, bytes: usize) -> StorageRequest {
    StorageRequest {
        op,
        id: 1,
        scope: scope.into(),
        key: "key".into(),
        value: vec![1; bytes],
    }
}

#[test]
fn byte_limited_overwrites_and_admin_operations_cover_memory_and_files() {
    let dir = tempfile::tempdir().unwrap();
    for root in [None, Some(dir.path().to_path_buf())] {
        let storage = PlayerStorage::new(root).unwrap();
        for _ in 0..2 {
            assert_eq!(
                storage
                    .execute("alice", request(StorageOp::Set, "one", 16_300), 16_384, 0)
                    .status,
                StorageStatus::Ok
            );
        }
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Set, "one", 16_300), 16_384, 0)
                .status,
            StorageStatus::RateLimited
        );
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Get, "one", 0), 16_384, 0)
                .value,
            vec![1; 16_300]
        );
        assert_eq!(
            storage
                .execute("bobby", request(StorageOp::Set, "other", 16), 16_384, 0)
                .status,
            StorageStatus::Ok
        );
        let Reply::Inspection { record, .. } =
            storage.admin(Action::Inspect("alice".into())).unwrap()
        else {
            panic!()
        };
        assert_eq!(record.scopes["one"]["key"], 16_300);
        assert!(matches!(
            storage.admin(Action::Statistics).unwrap(),
            Reply::Statistics { records: 2, .. }
        ));
        storage.admin(Action::Wipe("alice".into())).unwrap();
        assert!(matches!(
            storage.admin(Action::Statistics).unwrap(),
            Reply::Statistics { records: 1, .. }
        ));
        assert_eq!(
            storage
                .execute("bobby", request(StorageOp::Get, "other", 0), 16_384, 0)
                .value,
            vec![1; 16]
        );
        storage.admin(Action::Wipe("bobby".into())).unwrap();
        assert!(matches!(
            storage.admin(Action::Statistics).unwrap(),
            Reply::Statistics {
                records: 0,
                bytes: 0,
                ..
            }
        ));
        assert_eq!(
            storage
                .execute("alice", request(StorageOp::Set, "one", 16_300), 16_384, 0)
                .status,
            StorageStatus::RateLimited,
            "operator wipe must not reset client budgets"
        );
        assert_eq!(
            storage
                .execute("shrinking", request(StorageOp::Set, "one", 128), 1024, 0)
                .status,
            StorageStatus::Ok
        );
        assert_eq!(
            storage
                .execute("shrinking", request(StorageOp::Set, "one", 64), 8, 0)
                .status,
            StorageStatus::Ok,
            "an above-burst shrinking write must remain possible after a quota reduction"
        );
        assert_eq!(
            storage
                .execute("shrinking", request(StorageOp::Clear, "one", 0), 8, 0)
                .status,
            StorageStatus::Ok
        );
        assert!(storage.admin(Action::Wipe(String::new())).is_err());
    }
}

#[test]
fn lower_player_quota_allows_delete_clear_and_smaller_sets() {
    let dir = tempfile::tempdir().unwrap();
    for root in [None, Some(dir.path().to_path_buf())] {
        let storage = PlayerStorage::new(root).unwrap();
        for op in [StorageOp::Delete, StorageOp::Clear, StorageOp::Set] {
            let owner = format!("{op:?}");
            for scope in ["one", "two"] {
                assert_eq!(
                    storage
                        .execute(&owner, request(StorageOp::Set, scope, 64), 1024, 0)
                        .status,
                    StorageStatus::Ok
                );
            }
            let reduced = storage.execute(&owner, request(op, "one", 16), 8, 0);
            assert_eq!(reduced.status, StorageStatus::Ok);
            assert!(reduced.used > 8, "cleanup must work while still over quota");
            let denied = storage.execute(&owner, request(StorageOp::Set, "three", 0), 8, 0);
            assert_eq!(denied.status, StorageStatus::Full);
            assert_eq!(denied.used, reduced.used);
            assert_eq!(
                storage
                    .execute(&owner, request(StorageOp::Get, "two", 0), 8, 0)
                    .value,
                vec![1; 64]
            );
        }
    }
}

#[test]
fn lower_global_quota_allows_cleanup_without_allowing_growth() {
    let dir = tempfile::tempdir().unwrap();
    for root in [None, Some(dir.path().to_path_buf())] {
        let storage = PlayerStorage::new(root).unwrap();
        for op in [StorageOp::Delete, StorageOp::Clear, StorageOp::Set] {
            let owner = format!("{op:?}");
            for scope in ["one", "two"] {
                assert_eq!(
                    storage
                        .execute(&owner, request(StorageOp::Set, scope, 64), 1024, 0)
                        .status,
                    StorageStatus::Ok
                );
            }
            let reduced = storage.execute(&owner, request(op, "one", 16), 1024, 1);
            assert_eq!(reduced.status, StorageStatus::Ok);
            let denied = storage.execute(&owner, request(StorageOp::Set, "two", 128), 1024, 1);
            assert_eq!(denied.status, StorageStatus::Full);
            assert_eq!(denied.used, reduced.used);
            assert_eq!(
                storage
                    .execute(&owner, request(StorageOp::Get, "two", 0), 1024, 1)
                    .value,
                vec![1; 64]
            );
        }
    }
}

#[test]
fn reads_do_not_retain_accounts_and_files_are_loaded_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    for root in [None, Some(dir.path().to_path_buf())] {
        let storage = PlayerStorage::new(root).unwrap();
        for owner in 0..64 {
            assert_eq!(
                storage
                    .execute(
                        &owner.to_string(),
                        request(StorageOp::Get, "one", 0),
                        1024,
                        0
                    )
                    .status,
                StorageStatus::NotFound
            );
        }
        assert!(matches!(
            storage.admin(Action::Statistics).unwrap(),
            Reply::Statistics {
                records: 0,
                bytes: 0,
                ..
            }
        ));
    }
    let first = PlayerStorage::new(Some(dir.path().to_path_buf())).unwrap();
    let second = PlayerStorage::new(Some(dir.path().to_path_buf())).unwrap();
    assert_eq!(
        first
            .execute("alice", request(StorageOp::Set, "one", 16), 1024, 0)
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        second
            .execute("alice", request(StorageOp::Get, "one", 0), 1024, 0)
            .value,
        vec![1; 16]
    );
    assert_eq!(
        first
            .execute("alice", request(StorageOp::Set, "one", 32), 1024, 0)
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        second
            .execute("alice", request(StorageOp::Get, "one", 0), 1024, 0)
            .value,
        vec![1; 32]
    );
}

#[test]
fn per_did_isolation_and_file_restart() {
    let dir = tempfile::tempdir().unwrap();
    let storage = PlayerStorage::new(Some(dir.path().to_path_buf())).unwrap();
    let req = |op, value| StorageRequest {
        op,
        id: 1,
        scope: "level".into(),
        key: "score".into(),
        value,
    };
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![1, 2, 3]), 16384, 100000)
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("bob", req(StorageOp::Get, Vec::new()), 16384, 100000)
            .status,
        StorageStatus::NotFound
    );
    let second = PlayerStorage::new(Some(dir.path().to_path_buf())).unwrap();
    assert_eq!(
        second
            .execute("alice", req(StorageOp::Get, Vec::new()), 16384, 100000)
            .value,
        [1, 2, 3]
    );
    assert_eq!(
        second
            .execute("alice", req(StorageOp::Clear, Vec::new()), 16384, 100000)
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        second
            .execute("alice", req(StorageOp::Keys, Vec::new()), 16384, 100000)
            .keys
            .len(),
        0
    );
}
#[test]
fn quota_does_not_mutate_existing_record() {
    let storage = PlayerStorage::new(None).unwrap();
    let request = StorageRequest {
        op: StorageOp::Set,
        id: 9,
        scope: "scope".into(),
        key: "key".into(),
        value: vec![0; 100],
    };
    assert_eq!(
        storage.execute("alice", request, 16, 0).status,
        StorageStatus::Full
    );
    let keys = StorageRequest {
        op: StorageOp::Keys,
        id: 10,
        scope: "scope".into(),
        key: String::new(),
        value: vec![],
    };
    assert!(storage.execute("alice", keys, 16, 0).keys.is_empty());
}

#[test]
fn concurrent_clones_do_not_lose_updates_or_double_count_bytes() {
    let dir = tempfile::tempdir().unwrap();
    for root in [None, Some(dir.path().to_path_buf())] {
        let storage = PlayerStorage::new(root).unwrap();
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for index in 0..8 {
                let start = &start;
                let storage = storage.clone();
                scope.spawn(move || {
                    start.wait();
                    let set = request(StorageOp::Set, &index.to_string(), index + 1);
                    assert_eq!(
                        storage.execute("alice", set, 1024, 0).status,
                        StorageStatus::Ok
                    );
                });
            }
        });
        let mut expected = PlayerRecord {
            owner: "alice".into(),
            ..Default::default()
        };
        for index in 0..8 {
            expected
                .scopes
                .entry(index.to_string())
                .or_default()
                .insert("key".into(), vec![1; index + 1]);
        }
        let serialized = serde_json::to_vec(&expected).unwrap().len() as u64;
        assert_eq!(
            storage.admin(Action::Inspect("alice".into())).unwrap(),
            Reply::Inspection {
                owner: "alice".into(),
                record: expected.into()
            }
        );
        assert!(matches!(
            storage.admin(Action::Statistics).unwrap(),
            Reply::Statistics { records: 1, bytes, .. } if bytes == serialized
        ));
    }
}

#[test]
fn file_storage_reads_existing_hashed_json_and_preserves_serialized_accounting() {
    let dir = tempfile::tempdir().unwrap();
    // SHA-256 of the original owner bytes (alice), encoded as lowercase hex.
    let path = dir
        .path()
        .join("2bd806c97f0e00af1a1fc3328fa763a9269723c8db8fac4f93af71db186d6e90.json");
    let original = br#"{ "owner": "alice", "scopes": { "level": { "key": [7, 0, 255] } } }"#;
    std::fs::write(&path, original).unwrap();
    let storage = PlayerStorage::new(Some(dir.path().to_path_buf())).unwrap();
    let result = storage.execute("alice", request(StorageOp::Get, "level", 0), 1024, 0);
    assert_eq!(result.status, StorageStatus::Ok);
    assert_eq!(result.value, [7, 0, 255]);
    assert_eq!(result.used, 17);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(
        storage.admin(Action::Statistics).unwrap(),
        Reply::Statistics {
            backend: "file",
            records: 1,
            bytes: original.len() as u64
        }
    );

    // The first mutation must subtract the original on-disk size, including whitespace.
    let result = storage.execute("alice", request(StorageOp::Set, "level", 2), 1024, 0);
    assert_eq!(result.status, StorageStatus::Ok);
    assert_eq!(
        storage.admin(Action::Statistics).unwrap(),
        Reply::Statistics {
            backend: "file",
            records: 1,
            bytes: std::fs::metadata(&path).unwrap().len(),
        }
    );

    std::fs::write(&path, br#"{"owner":"bob","scopes":{}}"#).unwrap();
    let result = storage.execute("alice", request(StorageOp::Get, "level", 0), 1024, 0);
    assert_eq!(result.status, StorageStatus::Unavailable);
    assert!(storage.admin(Action::Inspect("alice".into())).is_err());
}
