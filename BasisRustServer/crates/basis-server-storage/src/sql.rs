//! Optional SQL player storage: PostgreSQL remote, persistent SQLite fallback.
//! A remote connection is attempted only at startup; an in-flight outage returns
//! Unavailable rather than silently switching databases and losing read-your-writes.
mod accounting;
mod legacy;
mod operations;
mod prepared;
#[cfg(test)]
mod tests;
mod transaction;

pub use legacy::LegacyImportReport;
use prepared::TableName;
use transaction::{CommitOutcomeUnknown, SqlStore, PLAYER_DEADLINE};

use crate::{
    admin::{StorageAdminAction, StorageAdminReply},
    player::{reply, RateLimiter},
};
use anyhow::{Context, Result};
use basis_protocol::storage::{StorageReply, StorageRequest, StorageStatus};
use parking_lot::Mutex;
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
    Postgres, Sqlite,
};
use std::{
    path::Path,
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlBackend {
    PostgreSql,
    Sqlite,
}

#[derive(Debug)]
enum Store {
    Postgres(SqlStore<Postgres>),
    Sqlite(SqlStore<Sqlite>),
}

#[derive(Clone, Debug)]
pub struct SqlPlayerStorage {
    state: Arc<SqlState>,
}

#[derive(Debug)]
struct SqlState {
    store: Store,
    legacy_import: LegacyImportReport,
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
        let table = TableName::new(table)?;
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
                    let store = SqlStore::initialize(pool, table).await.context(
                        "PostgreSQL connected, but player-storage accounting initialization failed; verify table, function, and trigger permissions"
                    )?;
                    return Ok(Self::connected(
                        Store::Postgres(store),
                        LegacyImportReport::default(),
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
        let store = SqlStore::initialize(pool, table).await?;
        let legacy_import = if let Some(parent) = sqlite_path.and_then(Path::parent) {
            legacy::import(&store.pool, &store.sql, parent.join("players"))
                .await
                .context("SQLite legacy BSTR migration failed; source files were left unchanged")?
        } else {
            LegacyImportReport::default()
        };
        Ok(Self::connected(Store::Sqlite(store), legacy_import))
    }

    fn connected(store: Store, legacy_import: LegacyImportReport) -> (Self, SqlBackend) {
        let storage = Self {
            state: Arc::new(SqlState {
                store,
                legacy_import,
                limits: Mutex::default(),
                last_diagnostic_ms: AtomicU64::new(0),
            }),
        };
        let backend = storage.backend();
        (storage, backend)
    }

    pub fn legacy_import_report(&self) -> LegacyImportReport {
        self.state.legacy_import
    }

    pub fn backend(&self) -> SqlBackend {
        match self.state.store {
            Store::Postgres(_) => SqlBackend::PostgreSql,
            Store::Sqlite(_) => SqlBackend::Sqlite,
        }
    }

    /// Local operator access. Mutations use the same locks and accounting as writes.
    pub async fn admin(&self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        let mutating = matches!(
            action,
            StorageAdminAction::Wipe(_) | StorageAdminAction::RepairAccounting
        );
        let operation = async {
            action.validate()?;
            match &self.state.store {
                Store::Postgres(store) => store.admin(action).await,
                Store::Sqlite(store) => store.admin(action).await,
            }
        };
        let result = if mutating {
            operation.await
        } else {
            tokio::time::timeout(PLAYER_DEADLINE, operation)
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
        let result = match &self.state.store {
            Store::Postgres(store) => store.execute(owner, request, limit, total_limit).await,
            Store::Sqlite(store) => store.execute(owner, request, limit, total_limit).await,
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
}
