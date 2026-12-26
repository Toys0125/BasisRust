//! Reconcile on startup. Row triggers keep usage exact for later mutations.
use super::{
    prepared::{PreparedSql, TableName},
    transaction::{commit_with_deadline, Access, Driver, SqlStore, MAINTENANCE_DEADLINE},
    SqlBackend,
};
use crate::player::PlayerRecord;
use anyhow::{Context, Result};
use sqlx::{Encode, Executor, FromRow, IntoArguments, Pool, Transaction, Type};

impl<DB: Driver> SqlStore<DB>
where
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
    DB::Arguments: IntoArguments<DB>,
    for<'q> &'q str: Encode<'q, DB> + Type<DB>,
    (String, Vec<u8>): for<'r> FromRow<'r, DB::Row>,
{
    pub(super) async fn initialize(pool: Pool<DB>, table: TableName<'_>) -> Result<Self>
    where
        (bool,): for<'r> FromRow<'r, DB::Row>,
    {
        let store = Self {
            pool,
            sql: PreparedSql::new(table, DB::BACKEND),
        };
        let schema = store.sql.schema();
        let mut tx = DB::begin(&store, Access::Maintenance).await?;
        sqlx::query(schema.create_players).execute(&mut *tx).await?;
        store.lock_players(&mut tx).await?;
        sqlx::query(schema.create_usage).execute(&mut *tx).await?;

        // PostgreSQL supports ADD COLUMN IF NOT EXISTS. SQLite needs a probe
        // for accounting tables written before cleanup_version was introduced.
        let add_version = match DB::BACKEND {
            SqlBackend::PostgreSql => true,
            SqlBackend::Sqlite => sqlx::query_scalar(
                "SELECT NOT EXISTS (SELECT 1 FROM pragma_table_info($1) WHERE name='cleanup_version')"
            )
            .bind(store.sql.usage_table.as_str())
            .fetch_one(&mut *tx)
            .await?,
        };
        if add_version {
            sqlx::query(schema.add_cleanup_version)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(schema.seed_usage).execute(&mut *tx).await?;
        for statement in schema.triggers {
            sqlx::query(statement).execute(&mut *tx).await?;
        }
        let cleanup: bool = sqlx::query_scalar(schema.needs_cleanup)
            .fetch_one(&mut *tx)
            .await?;
        store.reconcile(&mut tx, cleanup).await?;
        tx.commit()
            .await
            .context("accounting initialization commit outcome is unknown")?;
        Ok(store)
    }

    pub(super) async fn repair(&self) -> Result<u64> {
        commit_with_deadline(MAINTENANCE_DEADLINE, async {
            let mut tx = DB::begin(self, Access::Maintenance).await?;
            self.lock_players(&mut tx).await?;
            let removed = self.reconcile(&mut tx, true).await?;
            Ok((Some(tx), removed))
        })
        .await
    }

    async fn lock_players(&self, tx: &mut Transaction<'_, DB>) -> Result<()> {
        // Exclude external writes during reconciliation. SQLite already holds
        // its write reservation from BEGIN IMMEDIATE.
        if DB::BACKEND == SqlBackend::PostgreSql {
            sqlx::query(self.sql.lock_table.clone())
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    async fn reconcile(&self, tx: &mut Transaction<'_, DB>, cleanup: bool) -> Result<u64> {
        sqlx::query(self.sql.recount.clone())
            .execute(&mut **tx)
            .await?;
        if !cleanup {
            return Ok(0);
        }

        // Reset the counter before deleting rows so the triggers can subtract
        // each removed payload, even when repairing a stale or zero counter.
        let mut cursor = String::new();
        let mut removed = 0;
        loop {
            let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(self.sql.cleanup_page.clone())
                .bind(cursor.as_str())
                .fetch_all(&mut **tx)
                .await?;
            if rows.is_empty() {
                break;
            }
            for (owner, payload) in rows {
                if is_empty(&owner, &payload) {
                    removed += self.delete(tx, &owner).await?;
                }
                cursor = owner;
            }
        }
        sqlx::query(self.sql.mark_cleanup.clone())
            .execute(&mut **tx)
            .await?;
        Ok(removed)
    }

    pub(super) async fn delete(&self, tx: &mut Transaction<'_, DB>, owner: &str) -> Result<u64> {
        let result = sqlx::query(self.sql.delete.clone())
            .bind(owner)
            .execute(&mut **tx)
            .await?;
        Ok(DB::rows_affected(result))
    }
}

fn is_empty(owner: &str, bytes: &[u8]) -> bool {
    serde_json::from_slice::<PlayerRecord>(bytes)
        .is_ok_and(|record| record.owner == owner && record.scopes.is_empty())
}
