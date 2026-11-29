//! Optional SQL player storage: PostgreSQL remote, persistent SQLite fallback.
//! A remote connection is attempted only at startup; an in-flight outage returns
//! Unavailable rather than silently switching databases and losing read-your-writes.
mod accounting;
mod legacy;
pub use legacy::LegacyImportReport;

use crate::player::{apply_request, quota_allows, PlayerRecord, RateLimiter};
use anyhow::{Context, Result};
use basis_protocol::storage::{
    StorageOp, StorageReply, StorageRequest, StorageStatus, MAX_BYTES_PER_PLAYER,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use sqlx::{
    postgres::{PgConnectOptions, PgPool, PgPoolOptions},
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions},
    Row,
};
use std::{
    future::Future,
    path::Path,
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

static LAST_SQL_DIAGNOSTIC_MS: AtomicU64 = AtomicU64::new(0);

fn warn_sql_diagnostic(event: &'static str, class: &'static str) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let previous = LAST_SQL_DIAGNOSTIC_MS.load(Ordering::Relaxed);
    if now.saturating_sub(previous) >= 10_000
        && LAST_SQL_DIAGNOSTIC_MS
            .compare_exchange(previous, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::warn!(event, class, "player storage SQL diagnostic");
    }
}

#[derive(Debug)]
struct CommitOutcomeUnknown;

impl std::fmt::Display for CommitOutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage commit outcome is unknown")
    }
}
impl std::error::Error for CommitOutcomeUnknown {}

fn sql_failure_class(error: &anyhow::Error) -> &'static str {
    if error.downcast_ref::<CommitOutcomeUnknown>().is_some() {
        return "commit_outcome_unknown";
    }
    if error
        .downcast_ref::<tokio::time::error::Elapsed>()
        .is_some()
    {
        return "operation_timeout";
    }
    for cause in error.chain() {
        if let Some(error) = cause.downcast_ref::<sqlx::Error>() {
            match error {
                sqlx::Error::PoolTimedOut => return "pool_timeout",
                sqlx::Error::Io(_) => return "io_error",
                sqlx::Error::Database(database) => match database.code().as_deref() {
                    Some("55P03") => return "lock_timeout",
                    Some("57014") => return "statement_timeout",
                    _ => return "database_error",
                },
                _ => return "sqlx_error",
            }
        }
    }
    "operation_error"
}

pub(super) fn table_lock_keys(table: &str) -> (i32, i32) {
    let digest = Sha256::digest(format!(
        "basis-player-storage:{}",
        table.to_ascii_lowercase()
    ));
    (
        i32::from_be_bytes(digest[..4].try_into().expect("fixed digest")),
        i32::from_be_bytes(digest[4..8].try_into().expect("fixed digest")),
    )
}

pub(super) const LEGACY_LOCK_KEY: (i32, i32) = (813411, 20261025);
pub(super) async fn lock_legacy_compatible(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1, $2)")
        .bind(LEGACY_LOCK_KEY.0)
        .bind(LEGACY_LOCK_KEY.1)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn commit_with_deadline<DB, T>(
    deadline: Duration,
    operation: impl Future<Output = Result<(Option<sqlx::Transaction<'static, DB>>, T)>>,
) -> Result<T>
where
    DB: sqlx::Database,
{
    let (transaction, value) = tokio::time::timeout(deadline, operation)
        .await
        .context("storage operation timed out before commit")??;
    if let Some(transaction) = transaction {
        tokio::time::timeout(deadline, transaction.commit())
            .await
            .map_err(|_| anyhow::Error::new(CommitOutcomeUnknown))?
            .context(CommitOutcomeUnknown)?;
    }
    Ok(value)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlBackend {
    PostgreSql,
    Sqlite,
}

#[derive(Clone, Debug)]
enum Pool {
    Postgres(PgPool),
    Sqlite(SqlitePool),
}

#[derive(Clone, Debug)]
pub struct SqlPlayerStorage {
    pool: Pool,
    table: String,
    usage_table: String,
    limits: Arc<Mutex<RateLimiter>>,
    legacy_import: LegacyImportReport,
}

impl SqlPlayerStorage {
    /// Remote postgres:// / postgresql:// URLs use TLS-capable sqlx. An empty
    /// connection string selects the durable local SQLite database.
    pub async fn connect(
        connection_string: &str,
        sqlite_path: Option<&Path>,
        table: &str,
    ) -> Result<(Self, SqlBackend)> {
        Self::connect_with_fallback(connection_string, sqlite_path, table, false).await
    }

    /// Connect to the configured SQL backend, optionally falling back to
    /// SQLite only when a recognized remote URL cannot be reached. Schema and
    /// accounting initialization failures always remain fatal.
    pub async fn connect_with_fallback(
        connection_string: &str,
        sqlite_path: Option<&Path>,
        table: &str,
        allow_sqlite_fallback: bool,
    ) -> Result<(Self, SqlBackend)> {
        // Dynamic SQL interpolates this identifier, derived schema names and fixed SQL
        // fragments. Account identifiers and payloads are passed as bound parameters.
        anyhow::ensure!(
            !table.is_empty() && table.len() <= 63 &&
            table.as_bytes().first().is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_') &&
            table.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "StorageSqlTable must be a SQL identifier containing only letters, numbers and underscores"
        );
        let connection_string = connection_string.trim();
        if !connection_string.is_empty() {
            anyhow::ensure!(
                connection_string.starts_with("postgres://")
                    || connection_string.starts_with("postgresql://"),
                "unsupported SQL storage connection URL; expected postgres:// or postgresql://"
            );
            // Do not send server GUCs in the startup packet: PgBouncer and
            // other proxies may reject unknown startup parameters.
            let options = PgConnectOptions::from_str(connection_string)?;
            let pool = PgPoolOptions::new()
                .max_connections(5)
                .acquire_timeout(Duration::from_secs(3))
                .connect_with(options)
                .await;
            match pool {
                Ok(pool) => {
                    accounting::init_postgres(&pool, table).await.context(
                    "PostgreSQL connected, but player-storage accounting initialization failed; verify table, function, and trigger permissions"
                )?;
                    return Ok((
                        Self {
                            pool: Pool::Postgres(pool),
                            table: table.to_owned(),
                            usage_table: accounting::usage_table(table),
                            limits: Arc::new(Mutex::new(RateLimiter::default())),
                            legacy_import: LegacyImportReport::default(),
                        },
                        SqlBackend::PostgreSql,
                    ));
                }
                Err(error) if !allow_sqlite_fallback => {
                    return Err(error)
                        .context("connecting to configured PostgreSQL player storage");
                }
                Err(_) => {
                    tracing::warn!("PostgreSQL connection failed; operator enabled local SQLite fallback (data is separate)");
                }
            }
        }

        let options = if let Some(path) = sqlite_path {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).with_context(|| {
                    format!("creating SQLite storage directory {}", parent.display())
                })?;
            }
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
        } else {
            SqliteConnectOptions::from_str("sqlite::memory:")?
        }
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(5));
        // One connection serializes writes (and prevents SQLite in-memory DB
        // inconsistency); SQLite's file locks cover multi-process access.
        let mut pool_options = SqlitePoolOptions::new().max_connections(1);
        if sqlite_path.is_none() {
            // Closing the last connection destroys an in-memory SQLite database.
            pool_options = pool_options
                .min_connections(1)
                .test_before_acquire(false)
                .idle_timeout(None)
                .max_lifetime(None);
        }
        let pool = pool_options.connect_with(options).await?;
        accounting::init_sqlite(&pool, table).await?;
        let legacy_import = if let Some(parent) = sqlite_path.and_then(Path::parent) {
            legacy::import(&pool, table, parent.join("players"))
                .await
                .context("SQLite legacy BSTR migration failed; source files were left unchanged")?
        } else {
            LegacyImportReport::default()
        };
        Ok((
            Self {
                pool: Pool::Sqlite(pool),
                table: table.to_owned(),
                usage_table: accounting::usage_table(table),
                limits: Arc::new(Mutex::new(RateLimiter::default())),
                legacy_import,
            },
            SqlBackend::Sqlite,
        ))
    }

    pub fn legacy_import_report(&self) -> LegacyImportReport {
        self.legacy_import
    }

    /// Local operator access; mutations use the same locks and accounting as writes.
    pub async fn admin(
        &self,
        action: crate::admin::StorageAdminAction,
    ) -> Result<crate::admin::StorageAdminReply> {
        let mutating = matches!(
            action,
            crate::admin::StorageAdminAction::Wipe(_)
                | crate::admin::StorageAdminAction::RepairAccounting
        );
        let operation = self.admin_inner(action);
        let result = if mutating {
            operation.await
        } else {
            tokio::time::timeout(Duration::from_secs(5), operation)
                .await
                .map_err(anyhow::Error::from)
                .and_then(|result| result)
        };
        if let Err(error) = &result {
            warn_sql_diagnostic("admin operation failed", sql_failure_class(error));
        }
        result
    }

    async fn admin_inner(
        &self,
        action: crate::admin::StorageAdminAction,
    ) -> Result<crate::admin::StorageAdminReply> {
        use crate::admin::{StorageAdminAction, StorageAdminReply};
        action.validate()?;
        match action {
            StorageAdminAction::Statistics => {
                // One statement gives the count and counter a consistent snapshot.
                let query = format!(
                    "SELECT COUNT(*) AS records, (SELECT used FROM {} WHERE id=1) AS bytes FROM {}",
                    self.usage_table, self.table
                );
                let (backend, records, bytes): (&'static str, i64, i64) = match &self.pool {
                    Pool::Postgres(pool) => {
                        let mut tx = pool.begin().await?;
                        accounting::set_player_timeouts(&mut tx).await?;
                        let row = sqlx::query(sqlx::AssertSqlSafe(query))
                            .fetch_one(&mut *tx)
                            .await?;
                        tx.commit().await?;
                        ("postgresql", row.try_get("records")?, row.try_get("bytes")?)
                    }
                    Pool::Sqlite(pool) => {
                        let row = sqlx::query(sqlx::AssertSqlSafe(query))
                            .fetch_one(pool)
                            .await?;
                        ("sqlite", row.try_get("records")?, row.try_get("bytes")?)
                    }
                };
                Ok(StorageAdminReply::Statistics {
                    backend,
                    records: records.try_into()?,
                    bytes: bytes.try_into()?,
                })
            }
            StorageAdminAction::Inspect(owner) => {
                let data: Option<Vec<u8>> = match &self.pool {
                    Pool::Postgres(pool) => {
                        let mut tx = pool.begin().await?;
                        accounting::set_player_timeouts(&mut tx).await?;
                        let data = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT payload FROM {} WHERE owner=$1",
                            self.table
                        )))
                        .bind(&owner)
                        .fetch_optional(&mut *tx)
                        .await?;
                        tx.commit().await?;
                        data
                    }
                    Pool::Sqlite(pool) => {
                        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT payload FROM {} WHERE owner=?1",
                            self.table
                        )))
                        .bind(&owner)
                        .fetch_optional(pool)
                        .await?
                    }
                };
                let record = decode_record(data, &owner)?;
                Ok(StorageAdminReply::Inspection {
                    owner,
                    record: record.into(),
                })
            }
            StorageAdminAction::RepairAccounting => {
                let removed_empty = match &self.pool {
                    Pool::Postgres(pool) => accounting::repair_postgres(pool, &self.table).await?,
                    Pool::Sqlite(pool) => accounting::repair_sqlite(pool, &self.table).await?,
                };
                tracing::info!(removed_empty, table = %self.table, "player storage accounting repaired");
                Ok(StorageAdminReply::Repaired { removed_empty })
            }
            StorageAdminAction::Wipe(owner) => {
                // Delete without decoding, so corrupt data can also be removed.
                match &self.pool {
                    Pool::Postgres(pool) => {
                        let (key1, key2) = table_lock_keys(&self.table);
                        commit_with_deadline(Duration::from_secs(5), async {
                            let mut tx = pool.begin().await?;
                            accounting::set_player_timeouts(&mut tx).await?;
                            lock_legacy_compatible(&mut tx).await?;
                            sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
                                .bind(key1)
                                .bind(key2)
                                .execute(&mut *tx)
                                .await?;
                            sqlx::query(sqlx::AssertSqlSafe(format!(
                                "DELETE FROM {} WHERE owner=$1",
                                self.table
                            )))
                            .bind(&owner)
                            .execute(&mut *tx)
                            .await?;
                            Ok((Some(tx), ()))
                        })
                        .await?;
                    }
                    Pool::Sqlite(pool) => {
                        commit_with_deadline(Duration::from_secs(5), async {
                            let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
                            sqlx::query(sqlx::AssertSqlSafe(format!(
                                "DELETE FROM {} WHERE owner=?1",
                                self.table
                            )))
                            .bind(&owner)
                            .execute(&mut *tx)
                            .await?;
                            Ok((Some(tx), ()))
                        })
                        .await?;
                    }
                }
                Ok(StorageAdminReply::Wiped { owner })
            }
        }
    }

    pub async fn execute(
        &self,
        owner: &str,
        request: StorageRequest,
        per_player_limit: usize,
        total_limit: usize,
    ) -> StorageReply {
        let limit = per_player_limit.clamp(1, MAX_BYTES_PER_PLAYER);
        let fail = |status| StorageReply {
            op: request.op,
            id: request.id,
            status,
            used: 0,
            limit: limit as i32,
            value: Vec::new(),
            keys: Vec::new(),
        };
        if owner.is_empty() || owner.len() > 4096 {
            return fail(StorageStatus::Denied);
        }
        {
            let mut limits = self.limits.lock();
            let write = matches!(
                request.op,
                StorageOp::Set | StorageOp::Delete | StorageOp::Clear
            );
            let bytes = if request.op == StorageOp::Set {
                request.value.len()
            } else {
                0
            };
            if !limits.consume(owner, write, bytes, limit) {
                return fail(StorageStatus::RateLimited);
            }
        }
        let result = match &self.pool {
            Pool::Postgres(pool) => {
                self.postgres_operation(pool, owner, request.clone(), limit, total_limit)
                    .await
            }
            Pool::Sqlite(pool) => {
                self.sqlite_operation(pool, owner, request.clone(), limit, total_limit)
                    .await
            }
        };
        match result {
            Ok(reply) => reply,
            Err(error) => {
                warn_sql_diagnostic("player operation failed", sql_failure_class(&error));
                fail(StorageStatus::Unavailable)
            }
        }
    }

    async fn postgres_operation(
        &self,
        pool: &PgPool,
        owner: &str,
        request: StorageRequest,
        limit: usize,
        total_limit: usize,
    ) -> Result<StorageReply> {
        commit_with_deadline(Duration::from_secs(5), async {
        let mut tx = pool.begin().await?;
        accounting::set_player_timeouts(&mut tx).await?;
        // Protect global quota and avoid lost updates across multiple server
        // instances sharing one PostgreSQL table.
        let writing = matches!(
            request.op,
            StorageOp::Set | StorageOp::Delete | StorageOp::Clear
        );
        if writing {
            lock_legacy_compatible(&mut tx).await?;
            let (key1, key2) = table_lock_keys(&self.table);
            sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
                .bind(key1)
                .bind(key2)
                .execute(&mut *tx)
                .await?;
        }
        let select = if writing {
            format!(
                "SELECT payload FROM {} WHERE owner = $1 FOR UPDATE",
                self.table
            )
        } else {
            format!("SELECT payload FROM {} WHERE owner = $1", self.table)
        };
        let data: Option<Vec<u8>> = sqlx::query(sqlx::AssertSqlSafe(select))
            .bind(owner)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| row.try_get("payload"))
            .transpose()?;
        let existing_size = data.as_ref().map_or(0, Vec::len);
        let record = decode_record(data, owner)?;
        let (mut reply, updated) = apply_request(&record, request, limit);
        if let Some(updated) = updated {
            let payload = if updated.scopes.is_empty() {
                Vec::new()
            } else {
                serde_json::to_vec(&updated)?
            };
            let query_total = format!(
                "SELECT used FROM {} WHERE id=1 FOR UPDATE",
                self.usage_table
            );
            let global_used: i64 = sqlx::query(sqlx::AssertSqlSafe(query_total))
                .fetch_one(&mut *tx)
                .await?
                .try_get("used")?;
            if !quota_allows(
                global_used as usize,
                (global_used as usize)
                    .saturating_sub(existing_size)
                    .saturating_add(payload.len()),
                total_limit,
            ) {
                reply.status = StorageStatus::Full;
                reply.used = record.used() as i32;
                // No mutation was issued; no commit result is needed.
                return Ok((None, reply));
            }
            if payload.is_empty() {
                sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {} WHERE owner=$1", self.table)))
                    .bind(owner)
                    .execute(&mut *tx)
                    .await?;
            } else {
                let upsert = format!("INSERT INTO {} (owner, payload) VALUES ($1, $2) ON CONFLICT(owner) DO UPDATE SET payload = EXCLUDED.payload", self.table);
                sqlx::query(sqlx::AssertSqlSafe(upsert))
                    .bind(owner)
                    .bind(payload)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        Ok((Some(tx), reply))
        }).await
    }

    async fn sqlite_operation(
        &self,
        pool: &SqlitePool,
        owner: &str,
        request: StorageRequest,
        limit: usize,
        total_limit: usize,
    ) -> Result<StorageReply> {
        commit_with_deadline(Duration::from_secs(5), async {
        let writing = matches!(
            request.op,
            StorageOp::Set | StorageOp::Delete | StorageOp::Clear
        );
        let mut tx = if writing {
            pool.begin_with("BEGIN IMMEDIATE").await?
        } else {
            pool.begin().await?
        };
        let select = format!("SELECT payload FROM {} WHERE owner = ?1", self.table);
        let data: Option<Vec<u8>> = sqlx::query(sqlx::AssertSqlSafe(select))
            .bind(owner)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| row.try_get("payload"))
            .transpose()?;
        let previous_size = data.as_ref().map_or(0, Vec::len);
        let record = decode_record(data, owner)?;
        let (mut reply, updated) = apply_request(&record, request, limit);
        if let Some(updated) = updated {
            let payload = if updated.scopes.is_empty() {
                Vec::new()
            } else {
                serde_json::to_vec(&updated)?
            };
            let query_total = format!("SELECT used FROM {} WHERE id=1", self.usage_table);
            let global_used: i64 = sqlx::query(sqlx::AssertSqlSafe(query_total))
                .fetch_one(&mut *tx)
                .await?
                .try_get("used")?;
            if !quota_allows(
                global_used as usize,
                (global_used as usize)
                    .saturating_sub(previous_size)
                    .saturating_add(payload.len()),
                total_limit,
            ) {
                reply.status = StorageStatus::Full;
                reply.used = record.used() as i32;
                return Ok((None, reply));
            }
            if payload.is_empty() {
                sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {} WHERE owner=?1", self.table)))
                    .bind(owner)
                    .execute(&mut *tx)
                    .await?;
            } else {
                let upsert = format!("INSERT INTO {} (owner, payload) VALUES (?1, ?2) ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload", self.table);
                sqlx::query(sqlx::AssertSqlSafe(upsert))
                    .bind(owner)
                    .bind(payload)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        Ok((Some(tx), reply))
        }).await
    }

    pub fn backend(&self) -> SqlBackend {
        match self.pool {
            Pool::Postgres(_) => SqlBackend::PostgreSql,
            Pool::Sqlite(_) => SqlBackend::Sqlite,
        }
    }
}

fn decode_record(data: Option<Vec<u8>>, owner: &str) -> Result<PlayerRecord> {
    if let Some(bytes) = data {
        let record: PlayerRecord = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(record.owner == owner, "player storage DID mismatch");
        Ok(record)
    } else {
        Ok(PlayerRecord {
            owner: owner.to_owned(),
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) async fn sqlite_usage(storage: &SqlPlayerStorage) -> (i64, i64, i64) {
        let Pool::Sqlite(pool) = &storage.pool else {
            unreachable!()
        };
        let used: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT used FROM {} WHERE id=1",
            storage.usage_table
        )))
        .fetch_one(pool)
        .await
        .unwrap();
        let sum: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COALESCE(SUM(length(payload)),0) FROM {}",
            storage.table
        )))
        .fetch_one(pool)
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {}",
            storage.table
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
        let error =
            commit_with_deadline(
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
        let Pool::Sqlite(pool) = &storage.pool else {
            panic!("expected in-memory SQLite")
        };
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
        let Pool::Sqlite(pool) = &first.pool else {
            unreachable!()
        };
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
            first.usage_table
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
        let Pool::Sqlite(pool) = &storage.pool else {
            unreachable!()
        };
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
            storage.usage_table
        )))
        .execute(pool)
        .await
        .unwrap();
        let (upgraded, _) = SqlPlayerStorage::connect("", Some(&path), "basis_storage")
            .await
            .unwrap();
        assert_eq!(sqlite_usage(&upgraded).await, (0, 0, 0));

        let Pool::Sqlite(pool) = &upgraded.pool else {
            unreachable!()
        };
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
    #[ignore = "requires BASIS_TEST_POSTGRES_URL; run by SQL CI job"]
    async fn postgres_integration_accounting_concurrency_and_empty_cleanup() {
        let url =
            std::env::var("BASIS_TEST_POSTGRES_URL").expect("BASIS_TEST_POSTGRES_URL required");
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
        let Pool::Postgres(pool) = &first.pool else {
            unreachable!()
        };
        let other_table = format!("{table}_other");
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
            first.usage_table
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
            first.usage_table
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
            first.usage_table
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
            first.usage_table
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
            other_storage.usage_table
        )))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE {}",
            other_storage.usage_table
        )))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table} CASCADE")))
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP FUNCTION {}_fn()",
            first.usage_table
        )))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP TABLE {}",
            first.usage_table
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
        match &storage.pool {
            Pool::Postgres(pool) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO {} (owner,payload) VALUES ('corrupt',$1)",
                    storage.table
                )))
                .bind(b"bad".to_vec())
                .execute(pool)
                .await
                .unwrap();
            }
            Pool::Sqlite(pool) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO {} (owner,payload) VALUES ('corrupt',?1)",
                    storage.table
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
        let Pool::Sqlite(pool) = &storage.pool else {
            unreachable!()
        };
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
        let Pool::Sqlite(pool) = &disk.pool else {
            unreachable!()
        };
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
        assert!(
            format!("{:#}", result.unwrap_err()).contains("connecting to configured PostgreSQL")
        );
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
}
