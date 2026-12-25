//! Optional SQL player storage: PostgreSQL remote, persistent SQLite fallback.
//! A remote connection is attempted only at startup; an in-flight outage returns
//! Unavailable rather than silently switching databases and losing read-your-writes.
mod accounting;
mod legacy;
#[cfg(test)]
mod tests;
pub use legacy::LegacyImportReport;

use crate::player::{apply_request, is_write, quota_allows, reply, PlayerRecord, RateLimiter};
use anyhow::{Context, Result};
use basis_protocol::storage::{StorageReply, StorageRequest, StorageStatus};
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
    state: Arc<SqlState>,
    legacy_import: LegacyImportReport,
}

#[derive(Debug, Default)]
struct SqlState {
    limits: Mutex<RateLimiter>,
    last_diagnostic_ms: AtomicU64,
}

impl SqlState {
    fn admit_diagnostic(&self, now: u64) -> bool {
        let previous = self.last_diagnostic_ms.load(Ordering::Relaxed);
        now.saturating_sub(previous) >= 10_000
            && self
                .last_diagnostic_ms
                .compare_exchange(previous, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    fn warn_sql_diagnostic(&self, event: &'static str, error: &anyhow::Error) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        if self.admit_diagnostic(now) {
            let class = sql_failure_class(error);
            tracing::warn!(event, class, "player storage SQL diagnostic");
        }
    }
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
                            state: Arc::default(),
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
                state: Arc::default(),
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
            self.state
                .warn_sql_diagnostic("admin operation failed", error);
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
                let record = PlayerRecord::decode(&owner, data.as_deref())?;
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
        let admission = self
            .state
            .limits
            .lock()
            .admit(owner, &request, per_player_limit);
        let limit = match admission {
            Ok(limit) => limit,
            Err(reply) => return reply,
        };
        let unavailable = reply(&request, limit, StorageStatus::Unavailable);
        let result = match &self.pool {
            Pool::Postgres(pool) => {
                self.postgres_operation(pool, owner, request, limit, total_limit)
                    .await
            }
            Pool::Sqlite(pool) => {
                self.sqlite_operation(pool, owner, request, limit, total_limit)
                    .await
            }
        };
        match result {
            Ok(reply) => reply,
            Err(error) => {
                self.state
                    .warn_sql_diagnostic("player operation failed", &error);
                unavailable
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
        let writing = is_write(request.op);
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
        let record = PlayerRecord::decode(owner, data.as_deref())?;
        let (mut reply, updated) = apply_request(&record, request, limit);
        if let Some(updated) = updated {
            let payload = updated.payload()?;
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
        let writing = is_write(request.op);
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
        let record = PlayerRecord::decode(owner, data.as_deref())?;
        let (mut reply, updated) = apply_request(&record, request, limit);
        if let Some(updated) = updated {
            let payload = updated.payload()?;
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
