//! Reconcile on startup; row triggers keep usage exact for every later mutation.
use crate::player::PlayerRecord;
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Sqlite, SqlitePool, Transaction};
use std::time::Duration;

const CLEANUP_SCHEMA_VERSION: i64 = 1;

pub(super) fn usage_table(table: &str) -> String {
    // Unquoted SQL identifiers are case-insensitive. Hashing also keeps names
    // below PostgreSQL's identifier limit even for long configured table names.
    let digest = Sha256::digest(table.to_ascii_lowercase().as_bytes());
    let suffix: String = digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("basis_storage_usage_{suffix}")
}

pub(super) async fn init_postgres(pool: &PgPool, table: &str) -> Result<()> {
    let usage = usage_table(table);
    let mut tx = pool.begin().await?;
    set_startup_timeouts(&mut tx).await?;
    super::lock_legacy_compatible(&mut tx).await?;
    let (key1, key2) = super::table_lock_keys(table);
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(key1)
        .bind(key2)
        .execute(&mut *tx)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {table} (owner TEXT PRIMARY KEY, payload BYTEA NOT NULL)"
    )))
    .execute(&mut *tx)
    .await?;
    // Block outside writers until the counter and its triggers are installed.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE IF NOT EXISTS {usage} (id INTEGER PRIMARY KEY CHECK (id=1), used BIGINT NOT NULL CHECK (used>=0), cleanup_version INTEGER NOT NULL DEFAULT 0)"))).execute(&mut *tx).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {usage} ADD COLUMN IF NOT EXISTS cleanup_version INTEGER NOT NULL DEFAULT 0"
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {usage} (id, used, cleanup_version) VALUES (1, 0, 0) ON CONFLICT(id) DO NOTHING"))).execute(&mut *tx).await?;
    let function = format!("{usage}_fn");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE delta BIGINT;
        BEGIN
            IF TG_OP='INSERT' THEN delta := octet_length(NEW.payload);
            ELSIF TG_OP='DELETE' THEN delta := -octet_length(OLD.payload);
            ELSE delta := octet_length(NEW.payload)-octet_length(OLD.payload);
            END IF;
            UPDATE {usage} SET used=used+delta WHERE id=1;
            RETURN NULL;
        END $$
    "#
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER IF EXISTS {usage}_tr ON {table}"
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TRIGGER {usage}_tr AFTER INSERT OR UPDATE OR DELETE ON {table} FOR EACH ROW EXECUTE FUNCTION {function}()"))).execute(&mut *tx).await?;

    let version: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT cleanup_version FROM {usage} WHERE id=1"
    )))
    .fetch_one(&mut *tx)
    .await?;
    let needs_cleanup = version < CLEANUP_SCHEMA_VERSION as i32;
    reconcile_postgres(&mut tx, table, &usage, needs_cleanup).await?;
    if needs_cleanup {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {usage} SET cleanup_version={CLEANUP_SCHEMA_VERSION} WHERE id=1"
        )))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit()
        .await
        .context("accounting initialization commit outcome is unknown")?;
    Ok(())
}

pub(super) async fn init_sqlite(pool: &SqlitePool, table: &str) -> Result<()> {
    let usage = usage_table(table);
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {table} (owner TEXT PRIMARY KEY, payload BLOB NOT NULL)"
    )))
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE IF NOT EXISTS {usage} (id INTEGER PRIMARY KEY CHECK (id=1), used INTEGER NOT NULL CHECK (used>=0), cleanup_version INTEGER NOT NULL DEFAULT 0)"))).execute(&mut *tx).await?;
    let columns = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({usage})")))
        .fetch_all(&mut *tx)
        .await?;
    if !columns.iter().any(|row| {
        row.try_get::<String, _>("name")
            .is_ok_and(|name| name == "cleanup_version")
    }) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {usage} ADD COLUMN cleanup_version INTEGER NOT NULL DEFAULT 0"
        )))
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {usage} (id, used, cleanup_version) VALUES (1, 0, 0) ON CONFLICT(id) DO NOTHING")))
        .execute(&mut *tx).await?;
    for (event, delta) in [
        ("insert", "length(NEW.payload)"),
        ("update", "length(NEW.payload)-length(OLD.payload)"),
        ("delete", "-length(OLD.payload)"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TRIGGER IF NOT EXISTS {usage}_{event} AFTER {event} ON {table} BEGIN UPDATE {usage} SET used=used+({delta}) WHERE id=1; END"))).execute(&mut *tx).await?;
    }
    let version: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT cleanup_version FROM {usage} WHERE id=1"
    )))
    .fetch_one(&mut *tx)
    .await?;
    let needs_cleanup = version < CLEANUP_SCHEMA_VERSION as i32;
    reconcile_sqlite(&mut tx, table, &usage, needs_cleanup).await?;
    if needs_cleanup {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {usage} SET cleanup_version={CLEANUP_SCHEMA_VERSION} WHERE id=1"
        )))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit()
        .await
        .context("accounting initialization commit outcome is unknown")?;
    Ok(())
}

pub(super) async fn repair_postgres(pool: &PgPool, table: &str) -> Result<u64> {
    let usage = usage_table(table);
    let (key1, key2) = super::table_lock_keys(table);
    super::commit_with_deadline(Duration::from_secs(30), async {
        let mut tx = pool.begin().await?;
        set_startup_timeouts(&mut tx).await?;
        super::lock_legacy_compatible(&mut tx).await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
            .bind(key1)
            .bind(key2)
            .execute(&mut *tx)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"
        )))
        .execute(&mut *tx)
        .await?;
        let removed = reconcile_postgres(&mut tx, table, &usage, true).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {usage} SET cleanup_version={CLEANUP_SCHEMA_VERSION} WHERE id=1"
        )))
        .execute(&mut *tx)
        .await?;
        Ok((Some(tx), removed))
    })
    .await
}

pub(super) async fn repair_sqlite(pool: &SqlitePool, table: &str) -> Result<u64> {
    let usage = usage_table(table);
    super::commit_with_deadline(Duration::from_secs(30), async {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let removed = reconcile_sqlite(&mut tx, table, &usage, true).await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {usage} SET cleanup_version={CLEANUP_SCHEMA_VERSION} WHERE id=1"
        )))
        .execute(&mut *tx)
        .await?;
        Ok((Some(tx), removed))
    })
    .await
}

async fn reconcile_postgres(
    tx: &mut Transaction<'_, Postgres>,
    table: &str,
    usage: &str,
    cleanup: bool,
) -> Result<u64> {
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {usage} SET used=(SELECT COALESCE(SUM(octet_length(payload)),0) FROM {table}) WHERE id=1")))
        .execute(&mut **tx).await?;
    if !cleanup {
        return Ok(0);
    }
    let mut cursor = String::new();
    let mut removed = 0;
    loop {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT owner,payload FROM {table} WHERE owner>$1 ORDER BY owner LIMIT 128"
        )))
        .bind(&cursor)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let owner: String = row.try_get("owner")?;
            let payload: Vec<u8> = row.try_get("payload")?;
            if is_empty(&owner, &payload) {
                removed += sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE owner=$1"
                )))
                .bind(&owner)
                .execute(&mut **tx)
                .await?
                .rows_affected();
            }
            cursor = owner;
        }
    }
    Ok(removed)
}

async fn reconcile_sqlite(
    tx: &mut Transaction<'_, Sqlite>,
    table: &str,
    usage: &str,
    cleanup: bool,
) -> Result<u64> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {usage} SET used=(SELECT COALESCE(SUM(length(payload)),0) FROM {table}) WHERE id=1"
    )))
    .execute(&mut **tx)
    .await?;
    if !cleanup {
        return Ok(0);
    }
    let mut cursor = String::new();
    let mut removed = 0;
    loop {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT owner,payload FROM {table} WHERE owner>?1 ORDER BY owner LIMIT 128"
        )))
        .bind(&cursor)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let owner: String = row.try_get("owner")?;
            let payload: Vec<u8> = row.try_get("payload")?;
            if is_empty(&owner, &payload) {
                removed += sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE owner=?1"
                )))
                .bind(&owner)
                .execute(&mut **tx)
                .await?
                .rows_affected();
            }
            cursor = owner;
        }
    }
    Ok(removed)
}

fn is_empty(owner: &str, bytes: &[u8]) -> bool {
    serde_json::from_slice::<PlayerRecord>(bytes)
        .is_ok_and(|record| record.owner == owner && record.scopes.is_empty())
}

async fn set_startup_timeouts(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SET LOCAL lock_timeout = '30s'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '30s'")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) async fn set_player_timeouts(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SET LOCAL lock_timeout = '2s'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '4s'")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accounting_names_match_the_postgres_migration_script() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/accounting-names.json"))
                .unwrap();
        for case in cases {
            assert_eq!(
                usage_table(case["table"].as_str().unwrap()),
                case["usage"].as_str().unwrap()
            );
        }
    }

    #[test]
    fn postgres_lock_keys_are_table_local_and_case_insensitive() {
        assert_eq!(
            super::super::table_lock_keys("basis_storage"),
            (1_896_896_394, 838_215_977)
        );
        assert_eq!(
            super::super::table_lock_keys("basis_storage"),
            super::super::table_lock_keys("BASIS_STORAGE")
        );
        assert_ne!(
            super::super::table_lock_keys("basis_storage"),
            super::super::table_lock_keys("other_storage")
        );
    }
}
