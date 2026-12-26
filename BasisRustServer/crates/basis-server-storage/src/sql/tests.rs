use super::*;
use super::{
    prepared::table_lock_keys,
    transaction::{commit_with_deadline, lock_legacy_compatible, LEGACY_LOCK_KEY},
};
use crate::player::PlayerRecord;
use basis_protocol::storage::StorageOp;

pub(super) async fn sqlite_usage(storage: &SqlPlayerStorage) -> (i64, i64, i64) {
    let Store::Sqlite(store) = &storage.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    let used: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT used FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    let sum: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(SUM(length(payload)),0) FROM {}",
        store.sql.table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {}",
        store.sql.table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    (used, sum, count)
}

#[tokio::test]
async fn precommit_timeout_rolls_back_before_commit() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query("CREATE TABLE timeout_probe (value INTEGER NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO timeout_probe VALUES (1)")
        .execute(&mut *tx)
        .await
        .unwrap();
    let error = commit_with_deadline(Duration::from_millis(5), async move {
        std::future::pending::<()>().await;
        Ok((Some(tx), ()))
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("timed out before commit"));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM timeout_probe")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn commit_wait_reports_unknown_outcome_when_a_reader_blocks_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(2)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("commit.db"))
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Delete)
                .busy_timeout(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    sqlx::query("CREATE TABLE probe (value INTEGER)")
        .execute(&pool)
        .await
        .unwrap();
    let mut reader = pool.begin().await.unwrap();
    let _: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM probe")
        .fetch_one(&mut *reader)
        .await
        .unwrap();
    let mut writer = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO probe VALUES (1)")
        .execute(&mut *writer)
        .await
        .unwrap();

    // A rollback-journal writer needs the read lock released before COMMIT can finish.
    let error = commit_with_deadline(
        Duration::from_millis(50),
        async move { Ok((Some(writer), ())) },
    )
    .await
    .unwrap_err();
    assert_eq!(sql_failure_class(&error), "commit_outcome_unknown");
    reader.rollback().await.unwrap();
    pool.close().await;
}

#[tokio::test]
async fn in_memory_sqlite_survives_cancelled_checkout() {
    let (storage, _) = SqlPlayerStorage::connect("", None, "basis_storage")
        .await
        .unwrap();
    let Store::Sqlite(store) = &storage.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    sqlx::query("CREATE TABLE keepalive (value INTEGER NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO keepalive VALUES (7)")
        .execute(pool)
        .await
        .unwrap();
    let held = pool.acquire().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(5), pool.acquire())
            .await
            .is_err()
    );
    drop(held);
    let value: i64 = sqlx::query_scalar("SELECT value FROM keepalive")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(value, 7);
}

#[test]
fn sql_diagnostics_classify_failures_without_exposing_error_text() {
    let pool_timeout: anyhow::Error = sqlx::Error::PoolTimedOut.into();
    assert_eq!(sql_failure_class(&pool_timeout), "pool_timeout");
    let unknown_commit = anyhow::anyhow!("private detail").context(CommitOutcomeUnknown);
    assert_eq!(sql_failure_class(&unknown_commit), "commit_outcome_unknown");
}

#[tokio::test]
async fn diagnostics_are_shared_by_clones_and_independent_across_stores() {
    let (first, _) = SqlPlayerStorage::connect("", None, "basis_storage")
        .await
        .unwrap();
    let (second, _) = SqlPlayerStorage::connect("", None, "basis_storage")
        .await
        .unwrap();
    let clone = first.clone();
    assert!(first.state.admit_diagnostic(20_000));
    assert!(!clone.state.admit_diagnostic(29_999));
    assert!(second.state.admit_diagnostic(20_000));
    assert!(clone.state.admit_diagnostic(30_000));
    assert!(!first.state.admit_diagnostic(30_000));
}

#[tokio::test]
async fn sqlite_counters_cover_concurrent_pools_deletion_and_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let (first, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(
        first
            .execute("alice", req(StorageOp::Set, vec![1; 64]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    let size = sqlite_usage(&first).await.0;
    assert_eq!(
        first
            .execute("alice", req(StorageOp::Delete, vec![]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(sqlite_usage(&first).await, (0, 0, 0));
    let (second, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        first.execute(
            "alice",
            req(StorageOp::Set, vec![1; 64]),
            1024,
            size as usize
        ),
        second.execute(
            "bobby",
            req(StorageOp::Set, vec![1; 64]),
            1024,
            size as usize
        )
    );
    assert_eq!(
        [a.status, b.status]
            .iter()
            .filter(|s| **s == StorageStatus::Ok)
            .count(),
        1
    );
    assert_eq!(
        [a.status, b.status]
            .iter()
            .filter(|s| **s == StorageStatus::Full)
            .count(),
        1
    );
    assert_eq!(sqlite_usage(&first).await, (size, size, 1));
    let Store::Sqlite(store) = &first.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    let empty = serde_json::to_vec(&PlayerRecord {
        owner: "legacy".into(),
        ..Default::default()
    })
    .unwrap();
    sqlx::query("INSERT INTO basis_storage VALUES ('legacy',?1)")
        .bind(&empty)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        sqlite_usage(&first).await,
        (size + empty.len() as i64, size + empty.len() as i64, 2)
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET used=999999 WHERE id=1",
        store.sql.usage_table
    )))
    .execute(pool)
    .await
    .unwrap();
    let (restarted, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(
        sqlite_usage(&restarted).await,
        (size + empty.len() as i64, size + empty.len() as i64, 2)
    );
    assert!(matches!(
        restarted
            .admin(crate::admin::StorageAdminAction::RepairAccounting)
            .await
            .unwrap(),
        crate::admin::StorageAdminReply::Repaired { removed_empty: 1 }
    ));
    assert_eq!(sqlite_usage(&restarted).await, (size, size, 1));
    for owner in ["alice", "bobby"] {
        restarted
            .execute(owner, req(StorageOp::Clear, vec![]), 1024, 0)
            .await;
    }
    assert_eq!(sqlite_usage(&restarted).await, (0, 0, 0));
}

#[tokio::test]
async fn sqlite_empty_cleanup_is_versioned_and_admin_repair_is_repeatable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cleanup-version.db");
    let (storage, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    let Store::Sqlite(store) = &storage.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    let empty = serde_json::to_vec(&PlayerRecord {
        owner: "empty-owner".into(),
        ..Default::default()
    })
    .unwrap();
    sqlx::query("INSERT INTO basis_storage VALUES ('empty-owner', ?1)")
        .bind(&empty)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET cleanup_version=0 WHERE id=1",
        store.sql.usage_table
    )))
    .execute(pool)
    .await
    .unwrap();
    let (upgraded, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(sqlite_usage(&upgraded).await, (0, 0, 0));

    let Store::Sqlite(store) = &upgraded.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    sqlx::query("INSERT INTO basis_storage VALUES ('empty-owner', ?1)")
        .bind(&empty)
        .execute(pool)
        .await
        .unwrap();
    let (current, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(
        sqlite_usage(&current).await,
        (empty.len() as i64, empty.len() as i64, 1)
    );
    assert!(matches!(
        current
            .admin(crate::admin::StorageAdminAction::RepairAccounting)
            .await
            .unwrap(),
        crate::admin::StorageAdminReply::Repaired { removed_empty: 1 }
    ));
    assert_eq!(sqlite_usage(&current).await, (0, 0, 0));
}

#[tokio::test]
async fn sqlite_restart_restores_missing_triggers_and_counter_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing-accounting.db");
    let table = "basis_storage";
    let (storage, _) = SqlPlayerStorage::connect("", Some(&path), table)
        .await
        .unwrap();
    let Store::Sqlite(store) = &storage.state.store else {
        unreachable!()
    };
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![7]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    let (before, _, _) = sqlite_usage(&storage).await;
    // A matching counter alone cannot establish that future writes will be accounted for.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {}_update",
        store.sql.usage_table
    )))
    .execute(&store.pool)
    .await
    .unwrap();
    let (restarted, _) = SqlPlayerStorage::connect("", Some(&path), table)
        .await
        .unwrap();
    assert_eq!(
        restarted
            .execute("alice", req(StorageOp::Set, vec![7; 64]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    let (used, actual, records) = sqlite_usage(&restarted).await;
    assert!(used > before);
    assert_eq!((used, records), (actual, 1));

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .execute(&store.pool)
    .await
    .unwrap();
    let (recovered, _) = SqlPlayerStorage::connect("", Some(&path), table)
        .await
        .unwrap();
    assert_eq!(sqlite_usage(&recovered).await, (actual, actual, 1));
}

#[tokio::test]
async fn sqlite_upgrades_old_accounting_and_cleans_multiple_pages_without_data_loss() {
    // Reproduce a pre-cleanup schema with a stale zero counter. Recounting
    // must precede any trigger-driven deletes.
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let table = "Legacy_Players";
    let usage = prepared::usage_table(table);
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("CREATE TABLE Legacy_Players (owner TEXT PRIMARY KEY, payload BLOB NOT NULL)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {usage} (id INTEGER PRIMARY KEY, used INTEGER NOT NULL CHECK (used>=0))"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {usage} VALUES (1,0)"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    for index in 0..257 {
        let owner = format!("empty-{index:03}");
        let payload = serde_json::to_vec(&PlayerRecord {
            owner: owner.clone(),
            ..Default::default()
        })
        .unwrap();
        sqlx::query("INSERT INTO Legacy_Players VALUES (?1,?2)")
            .bind(owner)
            .bind(payload)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let retained = [
        ("corrupt", b"broken".as_slice()),
        (
            "mismatch",
            br#"{"owner":"someone-else","scopes":{}}"#.as_slice(),
        ),
        (
            "O'Connor",
            br#"{"owner":"O'Connor","scopes":{"level":{"score":[1,2,3]}}}"#.as_slice(),
        ),
    ];
    for (owner, payload) in retained {
        sqlx::query("INSERT INTO Legacy_Players VALUES (?1,?2)")
            .bind(owner)
            .bind(payload)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let store = SqlStore::initialize(pool, TableName::new(table).unwrap())
        .await
        .unwrap();
    let version: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT cleanup_version FROM {usage} WHERE id=1"
    )))
    .fetch_one(&store.pool)
    .await
    .unwrap();
    assert_eq!(version, 1);
    let expected = retained.iter().map(|(_, bytes)| bytes.len() as u64).sum();
    assert_eq!(
        store.admin(StorageAdminAction::Statistics).await.unwrap(),
        StorageAdminReply::Statistics {
            backend: "sqlite",
            records: 3,
            bytes: expected
        }
    );
    assert_eq!(store.repair().await.unwrap(), 0);
    for (owner, payload) in retained {
        let bytes: Vec<u8> =
            sqlx::query_scalar("SELECT payload FROM Legacy_Players WHERE owner=?1")
                .bind(owner)
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(bytes, payload);
    }
    let reply = store
        .execute("O'Connor", req(StorageOp::Get, vec![]), 1024, 0)
        .await
        .unwrap();
    assert_eq!(reply.value, [1, 2, 3]);
}

#[tokio::test]
#[ignore = "requires BASIS_TEST_POSTGRES_URL; run by SQL CI job"]
async fn postgres_integration_accounting_concurrency_and_empty_cleanup() {
    let url = std::env::var("BASIS_TEST_POSTGRES_URL").expect("BASIS_TEST_POSTGRES_URL required");
    let table = format!(
        "storage_test_{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    // PostgreSQL mode must never read legacy .bsr files or open SQLite.
    let migration_dir = tempfile::tempdir().unwrap();
    let legacy = migration_dir.path().join("players/aa");
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(
        legacy.join(format!("aa{}.bsr", "0".repeat(62))),
        b"invalid legacy data",
    )
    .unwrap();
    let sqlite_path = migration_dir.path().join("players.sqlite3");
    let (first, backend) = SqlPlayerStorage::connect(&url, Some(&sqlite_path), &table)
        .await
        .unwrap();
    assert_eq!(first.legacy_import_report().imported, 0);
    assert!(!sqlite_path.exists());
    assert_eq!(
        backend,
        SqlBackend::PostgreSql,
        "integration test must not silently use fallback"
    );
    let Store::Postgres(store) = &first.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    // GUCs belong to each transaction. Both operator repair and player writes
    // must exclude old writers using the same shared-then-exclusive lock order.
    use super::transaction::{Access, Driver};
    for (access, lock_timeout, statement_timeout) in [
        (Access::Read, "2s", "4s"),
        (Access::Write, "2s", "4s"),
        (Access::Maintenance, "30s", "30s"),
    ] {
        let mut tx = Postgres::begin(store, access).await.unwrap();
        let settings: (String, String) = sqlx::query_as(
            "SELECT current_setting('lock_timeout'), current_setting('statement_timeout')",
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(settings, (lock_timeout.into(), statement_timeout.into()));
        let mut probe = pool.begin().await.unwrap();
        for (key1, key2) in [LEGACY_LOCK_KEY, table_lock_keys(&table)] {
            let available: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1,$2)")
                .bind(key1)
                .bind(key2)
                .fetch_one(&mut *probe)
                .await
                .unwrap();
            assert_eq!(available, access == Access::Read);
        }
        probe.rollback().await.unwrap();
        tx.rollback().await.unwrap();
    }
    let other_table = format!("{table}_other");
    let other_usage = prepared::usage_table(&other_table);
    let (other_storage, _) = SqlPlayerStorage::connect(&url, None, &other_table)
        .await
        .unwrap();
    // The old release's global exclusive lock must drain before either
    // new-release writer acquires its shared compatibility lock.
    let mut legacy_writer = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(LEGACY_LOCK_KEY.0)
        .bind(LEGACY_LOCK_KEY.1)
        .execute(&mut *legacy_writer)
        .await
        .unwrap();
    let mut new_writer = pool.begin().await.unwrap();
    assert!(tokio::time::timeout(
        Duration::from_millis(25),
        lock_legacy_compatible(&mut new_writer)
    )
    .await
    .is_err());
    legacy_writer.rollback().await.unwrap();
    lock_legacy_compatible(&mut new_writer).await.unwrap();
    let mut parallel_writer = pool.begin().await.unwrap();
    lock_legacy_compatible(&mut parallel_writer).await.unwrap();
    let (table_key1, table_key2) = table_lock_keys(&table);
    let (other_key1, other_key2) = table_lock_keys(&other_table);
    for (tx, key1, key2) in [
        (&mut new_writer, table_key1, table_key2),
        (&mut parallel_writer, other_key1, other_key2),
    ] {
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(key1)
            .bind(key2)
            .execute(&mut **tx)
            .await
            .unwrap();
    }
    new_writer.rollback().await.unwrap();
    parallel_writer.rollback().await.unwrap();
    let (lock1, lock2) = table_lock_keys(&table);
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(lock1)
        .bind(lock2)
        .execute(&mut *held)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    assert_eq!(
        other_storage
            .execute("separate-table", req(StorageOp::Set, vec![1]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok,
        "a held table lock must not block a different table"
    );
    assert_eq!(
        first
            .execute("same-table", req(StorageOp::Set, vec![1]), 1024, 0)
            .await
            .status,
        StorageStatus::Unavailable,
        "a same-table lock wait must fail within its server-side budget"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    held.rollback().await.unwrap();
    assert_eq!(
        first
            .execute("same-table", req(StorageOp::Set, vec![1]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok,
        "the request should recover after the conflicting lock is released"
    );
    assert_eq!(
        first
            .execute("same-table", req(StorageOp::Clear, vec![]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    check_byte_limits_and_admin(&first).await;
    assert_eq!(
        first
            .execute("alice", req(StorageOp::Set, vec![1; 64]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    let size: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT used FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    first
        .execute("alice", req(StorageOp::Clear, vec![]), 1024, 0)
        .await;
    let (second, backend) = SqlPlayerStorage::connect(&url, None, &table).await.unwrap();
    assert_eq!(backend, SqlBackend::PostgreSql);
    let (a, b) = tokio::join!(
        first.execute(
            "alice",
            req(StorageOp::Set, vec![1; 64]),
            1024,
            size as usize
        ),
        second.execute(
            "bobby",
            req(StorageOp::Set, vec![1; 64]),
            1024,
            size as usize
        )
    );
    assert_eq!(
        [a.status, b.status]
            .iter()
            .filter(|s| **s == StorageStatus::Ok)
            .count(),
        1
    );
    assert_eq!(
        [a.status, b.status]
            .iter()
            .filter(|s| **s == StorageStatus::Full)
            .count(),
        1
    );
    let empty = serde_json::to_vec(&PlayerRecord {
        owner: "legacy".into(),
        ..Default::default()
    })
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} VALUES ('legacy',$1)"
    )))
    .bind(&empty)
    .execute(pool)
    .await
    .unwrap();
    let (restarted, backend) = SqlPlayerStorage::connect(&url, None, &table).await.unwrap();
    assert_eq!(backend, SqlBackend::PostgreSql);
    let used: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT used FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    let sum: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(SUM(octet_length(payload)),0)::BIGINT FROM {table}"
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        (used, sum),
        (size + empty.len() as i64, size + empty.len() as i64)
    );
    assert!(matches!(
        restarted
            .admin(crate::admin::StorageAdminAction::RepairAccounting)
            .await
            .unwrap(),
        crate::admin::StorageAdminReply::Repaired { removed_empty: 1 }
    ));
    let used: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT used FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    let sum: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COALESCE(SUM(octet_length(payload)),0)::BIGINT FROM {table}"
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!((used, sum), (size, size));
    for owner in ["alice", "bobby"] {
        restarted
            .execute(owner, req(StorageOp::Delete, vec![]), 1024, 0)
            .await;
    }
    let used: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT used FROM {} WHERE id=1",
        store.sql.usage_table
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    let count: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!((used, count), (0, 0));
    // A connected database with an unusable schema must not silently select
    // SQLite and expose an unrelated empty dataset.
    let view = format!("{table}_view");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE VIEW {view} AS SELECT owner,payload FROM {table}"
    )))
    .execute(pool)
    .await
    .unwrap();
    let fallback_dir = tempfile::tempdir().unwrap();
    let fallback_path = fallback_dir.path().join("must-not-be-created.sqlite3");
    for allow_fallback in [false, true] {
        let error = SqlPlayerStorage::connect_with_fallback(
            &url,
            Some(&fallback_path),
            &view,
            allow_fallback,
        )
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("accounting initialization failed"));
        assert!(
            !fallback_path.exists(),
            "schema errors must never create SQLite, even with fallback enabled"
        );
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP VIEW {view}")))
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE {other_table} CASCADE"
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION {}_fn()",
        other_usage
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {}", other_usage)))
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table} CASCADE")))
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION {}_fn()",
        store.sql.usage_table
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE {}",
        store.sql.usage_table
    )))
    .execute(pool)
    .await
    .unwrap();
}
fn req(op: StorageOp, value: Vec<u8>) -> StorageRequest {
    StorageRequest {
        op,
        id: 1,
        scope: "level".into(),
        key: "score".into(),
        value,
    }
}

async fn check_byte_limits_and_admin(storage: &SqlPlayerStorage) {
    use crate::admin::{StorageAdminAction as Action, StorageAdminReply as Reply};
    for _ in 0..2 {
        assert_eq!(
            storage
                .execute(
                    "byte-owner",
                    req(StorageOp::Set, vec![3; 16_300]),
                    16_384,
                    0
                )
                .await
                .status,
            StorageStatus::Ok
        );
    }
    assert_eq!(
        storage
            .execute(
                "byte-owner",
                req(StorageOp::Set, vec![4; 16_300]),
                16_384,
                0
            )
            .await
            .status,
        StorageStatus::RateLimited
    );
    assert_eq!(
        storage
            .execute("byte-owner", req(StorageOp::Get, vec![]), 16_384, 0)
            .await
            .value,
        vec![3; 16_300]
    );
    let inspection = storage
        .admin(Action::Inspect("byte-owner".into()))
        .await
        .unwrap();
    let Reply::Inspection { record, .. } = inspection else {
        panic!()
    };
    assert_eq!(record.scopes["level"]["score"], 16_300);
    assert!(matches!(
        storage.admin(Action::Statistics).await.unwrap(),
        Reply::Statistics { records: 1, .. }
    ));
    storage
        .admin(Action::Wipe("byte-owner".into()))
        .await
        .unwrap();
    assert!(matches!(
        storage.admin(Action::Statistics).await.unwrap(),
        Reply::Statistics {
            records: 0,
            bytes: 0,
            ..
        }
    ));
    assert_eq!(
        storage
            .execute("shrinking", req(StorageOp::Set, vec![1; 128]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("shrinking", req(StorageOp::Set, vec![1; 64]), 8, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("shrinking", req(StorageOp::Clear, vec![]), 8, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    // A corrupt SQL row must be removable without deserializing its payload.
    match &storage.state.store {
        Store::Postgres(store) => {
            let pool = &store.pool;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {} (owner,payload) VALUES ('corrupt',$1)",
                store.sql.table
            )))
            .bind(b"bad".to_vec())
            .execute(pool)
            .await
            .unwrap();
        }
        Store::Sqlite(store) => {
            let pool = &store.pool;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {} (owner,payload) VALUES ('corrupt',?1)",
                store.sql.table
            )))
            .bind(b"bad".to_vec())
            .execute(pool)
            .await
            .unwrap();
        }
    }
    assert!(storage
        .admin(Action::Inspect("corrupt".into()))
        .await
        .is_err());
    storage.admin(Action::Wipe("corrupt".into())).await.unwrap();
    assert!(matches!(
        storage.admin(Action::Statistics).await.unwrap(),
        Reply::Statistics {
            records: 0,
            bytes: 0,
            ..
        }
    ));
}

#[tokio::test]
async fn sqlite_byte_limits_and_operator_recovery() {
    let dir = tempfile::tempdir().unwrap();
    for path in [None, Some(dir.path().join("admin.db"))] {
        let (storage, _) = SqlPlayerStorage::connect("", path.as_deref(), "basis_storage")
            .await
            .unwrap();
        check_byte_limits_and_admin(&storage).await;
    }
}

#[tokio::test]
async fn in_memory_sqlite_keeps_its_only_connection_alive() {
    let (storage, _) = SqlPlayerStorage::connect("", None, "basis_storage")
        .await
        .unwrap();
    let Store::Sqlite(store) = &storage.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    assert_eq!(pool.options().get_min_connections(), 1);
    assert_eq!(pool.options().get_idle_timeout(), None);
    assert_eq!(pool.options().get_max_lifetime(), None);
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![7]), 1024, 0)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Get, vec![]), 1024, 0)
            .await
            .value,
        vec![7]
    );

    let dir = tempfile::tempdir().unwrap();
    let (disk, _) =
        SqlPlayerStorage::connect("", Some(&dir.path().join("store.db")), "basis_storage")
            .await
            .unwrap();
    let Store::Sqlite(store) = &disk.state.store else {
        unreachable!()
    };
    let pool = &store.pool;
    assert!(pool.options().get_idle_timeout().is_some());
    assert!(pool.options().get_max_lifetime().is_some());
}

#[tokio::test]
async fn lower_quotas_allow_sqlite_cleanup_without_allowing_growth() {
    let dir = tempfile::tempdir().unwrap();
    for path in [None, Some(dir.path().join("quota.db"))] {
        let (storage, _) = SqlPlayerStorage::connect("", path.as_deref(), "basis_storage")
            .await
            .unwrap();
        for global in [false, true] {
            let (per_player, total) = if global { (1024, 1) } else { (8, 0) };
            for op in [StorageOp::Delete, StorageOp::Clear, StorageOp::Set] {
                let owner = format!("{global}-{op:?}");
                for scope in ["one", "two"] {
                    let mut request = req(StorageOp::Set, vec![1; 64]);
                    request.scope = scope.into();
                    assert_eq!(
                        storage.execute(&owner, request, 1024, 0).await.status,
                        StorageStatus::Ok
                    );
                }
                let mut request = req(op, vec![1; 16]);
                request.scope = "one".into();
                let reduced = storage.execute(&owner, request, per_player, total).await;
                assert_eq!(reduced.status, StorageStatus::Ok);
                assert!(reduced.used > 8);
                let mut request = req(StorageOp::Set, vec![]);
                request.scope = "three".into();
                let denied = storage.execute(&owner, request, per_player, total).await;
                assert_eq!(denied.status, StorageStatus::Full);
                assert_eq!(denied.used, reduced.used);
                let mut request = req(StorageOp::Get, vec![]);
                request.scope = "two".into();
                assert_eq!(
                    storage
                        .execute(&owner, request, per_player, total)
                        .await
                        .value,
                    vec![1; 64]
                );
            }
        }
    }
}

#[tokio::test]
async fn sqlite_fallback_is_persistent_and_scoped_to_did() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("storage.sqlite3");
    let (storage, backend) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(backend, SqlBackend::Sqlite);
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![5, 8]), 16384, 262144)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("bob", req(StorageOp::Get, vec![]), 16384, 262144)
            .await
            .status,
        StorageStatus::NotFound
    );
    drop(storage);
    let (storage, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
        .await
        .unwrap();
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Get, vec![]), 16384, 262144)
            .await
            .value,
        vec![5, 8]
    );
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Delete, vec![]), 16384, 262144)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Keys, vec![]), 16384, 262144)
            .await
            .keys,
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn unreachable_remote_fails_without_explicit_fallback() {
    let result = SqlPlayerStorage::connect(
        "postgres://user:secret@127.0.0.1:1/db",
        None,
        "basis_storage",
    )
    .await;
    assert!(result.is_err());
    assert!(format!("{:#}", result.unwrap_err()).contains("connecting to configured PostgreSQL"));
}

#[tokio::test]
async fn unreachable_remote_uses_sqlite_only_with_explicit_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.sqlite3");
    let (storage, backend) = SqlPlayerStorage::connect_with_fallback(
        "postgres://user:secret@127.0.0.1:1/db",
        Some(&path),
        "basis_storage",
        true,
    )
    .await
    .unwrap();
    assert_eq!(backend, SqlBackend::Sqlite);
    assert_eq!(storage.backend(), SqlBackend::Sqlite);
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![1]), 16384, 262144)
            .await
            .status,
        StorageStatus::Ok
    );
    assert!(matches!(
        storage
            .admin(crate::admin::StorageAdminAction::Statistics)
            .await
            .unwrap(),
        crate::admin::StorageAdminReply::Statistics {
            backend: "sqlite",
            records: 1,
            bytes
        } if bytes > 0
    ));
}

#[tokio::test]
async fn invalid_nonempty_connection_url_does_not_select_sqlite() {
    let result = SqlPlayerStorage::connect("mysql://127.0.0.1/db", None, "basis_storage").await;
    assert!(result.is_err());
    assert!(format!("{:#}", result.unwrap_err()).contains("unsupported SQL storage"));
}

#[tokio::test]
async fn invalid_table_name_is_rejected() {
    assert!(SqlPlayerStorage::connect("", None, "a; DROP TABLE users")
        .await
        .is_err());
}

#[tokio::test]
async fn quotas_prevent_writing_and_preserve_old_data() {
    let (storage, _) = SqlPlayerStorage::connect("", None, "basis_storage")
        .await
        .unwrap();
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![2, 3]), 16384, 262144)
            .await
            .status,
        StorageStatus::Ok
    );
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Set, vec![8; 100]), 32, 262144)
            .await
            .status,
        StorageStatus::Full
    );
    assert_eq!(
        storage
            .execute("alice", req(StorageOp::Get, vec![]), 16384, 262144)
            .await
            .value,
        vec![2, 3]
    );
}
