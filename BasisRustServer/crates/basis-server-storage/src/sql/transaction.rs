//! Driver-specific transaction setup and shared commit semantics.
use super::{prepared::PreparedSql, SqlBackend};
use anyhow::{Context, Result};
use sqlx::{Database, Pool, Postgres, Sqlite, Transaction};
use std::{future::Future, time::Duration};

pub(super) const PLAYER_DEADLINE: Duration = Duration::from_secs(5);
pub(super) const MAINTENANCE_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(super) struct SqlStore<DB: Database> {
    pub(super) pool: Pool<DB>,
    pub(super) sql: PreparedSql,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
    Maintenance,
}

pub(super) trait Driver: Database {
    const BACKEND: SqlBackend;
    const LABEL: &'static str;

    async fn begin(store: &SqlStore<Self>, access: Access) -> Result<Transaction<'static, Self>>;

    fn rows_affected(result: Self::QueryResult) -> u64;
}

impl Driver for Postgres {
    const BACKEND: SqlBackend = SqlBackend::PostgreSql;
    const LABEL: &'static str = "postgresql";

    async fn begin(store: &SqlStore<Self>, access: Access) -> Result<Transaction<'static, Self>> {
        let mut tx = store.pool.begin().await?;
        // Apply GUCs only inside this transaction, including behind PgBouncer.
        let (lock_timeout, statement_timeout) = match access {
            Access::Read | Access::Write => (
                "SET LOCAL lock_timeout = '2s'",
                "SET LOCAL statement_timeout = '4s'",
            ),
            Access::Maintenance => (
                "SET LOCAL lock_timeout = '30s'",
                "SET LOCAL statement_timeout = '30s'",
            ),
        };
        sqlx::query(lock_timeout).execute(&mut *tx).await?;
        sqlx::query(statement_timeout).execute(&mut *tx).await?;
        if access != Access::Read {
            // Keep this order in sync with migrate_player_storage.py. Drain old
            // exclusive writers before serializing mutations of this table.
            lock_legacy_compatible(&mut tx).await?;
            let (key1, key2) = store.sql.lock_keys;
            sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
                .bind(key1)
                .bind(key2)
                .execute(&mut *tx)
                .await?;
        }
        Ok(tx)
    }

    fn rows_affected(result: Self::QueryResult) -> u64 {
        result.rows_affected()
    }
}

impl Driver for Sqlite {
    const BACKEND: SqlBackend = SqlBackend::Sqlite;
    const LABEL: &'static str = "sqlite";

    async fn begin(store: &SqlStore<Self>, access: Access) -> Result<Transaction<'static, Self>> {
        Ok(match access {
            Access::Read => store.pool.begin().await?,
            Access::Write | Access::Maintenance => store.pool.begin_with("BEGIN IMMEDIATE").await?,
        })
    }

    fn rows_affected(result: Self::QueryResult) -> u64 {
        result.rows_affected()
    }
}

#[derive(Debug)]
pub(super) struct CommitOutcomeUnknown;

impl std::fmt::Display for CommitOutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("storage commit outcome is unknown")
    }
}
impl std::error::Error for CommitOutcomeUnknown {}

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
