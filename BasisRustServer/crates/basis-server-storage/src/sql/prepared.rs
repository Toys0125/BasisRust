//! SQL is constructed only from a checked identifier, its derived schema names,
//! and fixed fragments. Each operation binds the owner and payload separately.
use super::SqlBackend;
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, SqlSafeStr, SqlStr};
use std::sync::Arc;

const CLEANUP_SCHEMA_VERSION: i32 = 1;

#[derive(Clone, Copy)]
pub(super) struct TableName<'a>(&'a str);

impl<'a> TableName<'a> {
    pub(super) fn new(table: &'a str) -> Result<Self> {
        ensure!(
            table.len() <= 63
                && table.as_bytes().first().is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
                && table.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "StorageSqlTable must be a SQL identifier containing only letters, numbers and underscores"
        );
        Ok(Self(table))
    }
}

// SQLx consumes a SqlStr per query. Back it with Arc<str> so clones share the
// original allocation, including across cleanup pages and player operations.
fn statement(sql: String) -> SqlStr {
    AssertSqlSafe(Arc::<str>::from(sql)).into_sql_str()
}

#[derive(Debug)]
pub(super) struct PreparedSql {
    pub(super) table: String,
    pub(super) usage_table: String,
    pub(super) lock_keys: (i32, i32),
    pub(super) select: SqlStr,
    pub(super) select_for_write: SqlStr,
    pub(super) used_for_write: SqlStr,
    pub(super) delete: SqlStr,
    pub(super) upsert: SqlStr,
    pub(super) statistics: SqlStr,
    pub(super) lock_table: SqlStr,
    pub(super) recount: SqlStr,
    pub(super) cleanup_page: SqlStr,
    pub(super) mark_cleanup: SqlStr,
    backend: SqlBackend,
}

// DDL and migration SQL are only needed at startup.
pub(super) struct SchemaSql {
    pub(super) create_players: SqlStr,
    pub(super) create_usage: SqlStr,
    pub(super) add_cleanup_version: SqlStr,
    pub(super) seed_usage: SqlStr,
    pub(super) triggers: [SqlStr; 3],
    pub(super) needs_cleanup: SqlStr,
}

pub(super) struct LegacySql {
    pub(super) create_ledger: SqlStr,
    pub(super) ledger: String,
    pub(super) known_keys: SqlStr,
    pub(super) insert: SqlStr,
    pub(super) claim: SqlStr,
}

impl PreparedSql {
    pub(super) fn new(TableName(table): TableName<'_>, backend: SqlBackend) -> Self {
        let usage = usage_table(table);
        let lock = match backend {
            SqlBackend::PostgreSql => " FOR UPDATE",
            SqlBackend::Sqlite => "",
        };
        let total = payload_sum(table, backend);
        // Both SQLx drivers support the numbered $N bind syntax.
        let select = statement(format!("SELECT payload FROM {table} WHERE owner=$1"));
        let select_for_write = match backend {
            SqlBackend::PostgreSql => statement(format!("{}{lock}", select.as_str())),
            SqlBackend::Sqlite => select.clone(),
        };
        Self {
            table: table.to_owned(),
            lock_keys: table_lock_keys(table),
            backend,
            select,
            select_for_write,
            used_for_write: statement(format!("SELECT used FROM {usage} WHERE id=1{lock}")),
            delete: statement(format!("DELETE FROM {table} WHERE owner=$1")),
            upsert: statement(format!(
                "INSERT INTO {table} (owner, payload) VALUES ($1, $2) \
                 ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload"
            )),
            statistics: statement(format!(
                "SELECT COUNT(*) AS records, (SELECT used FROM {usage} WHERE id=1) AS bytes FROM {table}"
            )),
            lock_table: statement(format!("LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE")),
            recount: statement(format!(
                "UPDATE {usage} SET used=({total}) WHERE id=1"
            )),
            cleanup_page: statement(format!(
                "SELECT owner,payload FROM {table} WHERE owner>$1 ORDER BY owner LIMIT 128"
            )),
            mark_cleanup: statement(format!(
                "UPDATE {usage} SET cleanup_version={CLEANUP_SCHEMA_VERSION} WHERE id=1"
            )),
            usage_table: usage,
        }
    }

    pub(super) fn sqlite_usage_is_current(&self) -> SqlStr {
        let usage = &self.usage_table;
        let total = payload_sum(&self.table, self.backend);
        statement(format!(
            "SELECT EXISTS (SELECT 1 FROM {usage} WHERE id=1 \
             AND cleanup_version >= {CLEANUP_SCHEMA_VERSION} AND used=({total}))"
        ))
    }

    pub(super) fn schema(&self) -> SchemaSql {
        let table = &self.table;
        let usage = &self.usage_table;
        let (blob, counter, if_missing, triggers) = match self.backend {
            SqlBackend::PostgreSql => (
                "BYTEA",
                "BIGINT",
                "IF NOT EXISTS ",
                self.postgres_triggers(),
            ),
            SqlBackend::Sqlite => ("BLOB", "INTEGER", "", self.sqlite_triggers()),
        };
        SchemaSql {
            create_players: statement(format!(
                "CREATE TABLE IF NOT EXISTS {table} (owner TEXT PRIMARY KEY, payload {blob} NOT NULL)"
            )),
            create_usage: statement(format!(
                "CREATE TABLE IF NOT EXISTS {usage} (id INTEGER PRIMARY KEY CHECK (id=1), \
                 used {counter} NOT NULL CHECK (used>=0), cleanup_version INTEGER NOT NULL DEFAULT 0)"
            )),
            add_cleanup_version: statement(format!(
                "ALTER TABLE {usage} ADD COLUMN {if_missing}cleanup_version INTEGER NOT NULL DEFAULT 0"
            )),
            seed_usage: statement(format!(
                "INSERT INTO {usage} (id, used, cleanup_version) VALUES (1, 0, 0) ON CONFLICT(id) DO NOTHING"
            )),
            triggers,
            needs_cleanup: statement(format!(
                "SELECT cleanup_version < {CLEANUP_SCHEMA_VERSION} FROM {usage} WHERE id=1"
            )),
        }
    }

    fn postgres_triggers(&self) -> [SqlStr; 3] {
        let table = &self.table;
        let usage = &self.usage_table;
        [
            statement(format!(
                r#"CREATE OR REPLACE FUNCTION {usage}_fn() RETURNS trigger LANGUAGE plpgsql AS $$
                DECLARE delta BIGINT;
                BEGIN
                    IF TG_OP='INSERT' THEN delta := octet_length(NEW.payload);
                    ELSIF TG_OP='DELETE' THEN delta := -octet_length(OLD.payload);
                    ELSE delta := octet_length(NEW.payload)-octet_length(OLD.payload);
                    END IF;
                    UPDATE {usage} SET used=used+delta WHERE id=1;
                    RETURN NULL;
                END $$"#
            )),
            statement(format!("DROP TRIGGER IF EXISTS {usage}_tr ON {table}")),
            statement(format!(
                "CREATE TRIGGER {usage}_tr AFTER INSERT OR UPDATE OR DELETE ON {table} \
                 FOR EACH ROW EXECUTE FUNCTION {usage}_fn()"
            )),
        ]
    }

    fn sqlite_triggers(&self) -> [SqlStr; 3] {
        let table = &self.table;
        let usage = &self.usage_table;
        [
            ("insert", "length(NEW.payload)"),
            ("update", "length(NEW.payload)-length(OLD.payload)"),
            ("delete", "-length(OLD.payload)"),
        ]
        .map(|(event, delta)| {
            statement(format!(
                "CREATE TRIGGER IF NOT EXISTS {usage}_{event} AFTER {event} ON {table} \
             BEGIN UPDATE {usage} SET used=used+({delta}) WHERE id=1; END"
            ))
        })
    }

    pub(super) fn legacy(&self) -> LegacySql {
        let table = &self.table;
        let ledger = format!("{}_legacy", self.usage_table);
        LegacySql {
            create_ledger: statement(format!(
                "CREATE TABLE IF NOT EXISTS {ledger} (owner_key TEXT PRIMARY KEY NOT NULL)"
            )),
            known_keys: statement(format!(
                "SELECT owner_key FROM {ledger} WHERE owner_key COLLATE BINARY >= $1 \
                 ORDER BY owner_key COLLATE BINARY LIMIT 128"
            )),
            insert: statement(format!(
                "INSERT INTO {table} (owner,payload) VALUES ($1,$2) ON CONFLICT(owner) DO NOTHING"
            )),
            claim: statement(format!(
                "INSERT INTO {ledger} (owner_key) VALUES ($1) ON CONFLICT(owner_key) DO NOTHING"
            )),
            ledger,
        }
    }
}

fn payload_sum(table: &str, backend: SqlBackend) -> String {
    let length = match backend {
        SqlBackend::PostgreSql => "octet_length",
        SqlBackend::Sqlite => "length",
    };
    format!("SELECT COALESCE(SUM({length}(payload)),0) FROM {table}")
}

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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prepared_sql_keeps_bind_values_separate_and_reuses_shared_statements() {
        for invalid in [
            "",
            "9table",
            "a.b",
            "a b",
            "a-",
            "é",
            "a\0",
            &"a".repeat(64),
        ] {
            assert!(TableName::new(invalid).is_err(), "accepted {invalid:?}");
        }
        let table = "_MixedCase1".repeat(5);
        let name = TableName::new(&table).unwrap();
        let pg = PreparedSql::new(name, SqlBackend::PostgreSql);
        let sqlite = PreparedSql::new(name, SqlBackend::Sqlite);
        assert_eq!(pg.usage_table, sqlite.usage_table);
        assert_eq!(pg.lock_keys, table_lock_keys(&table));
        assert_eq!(pg.select, sqlite.select);
        assert!(pg.select_for_write.as_str().ends_with(" FOR UPDATE"));
        assert!(pg.used_for_write.as_str().ends_with(" FOR UPDATE"));
        assert_eq!(sqlite.select, sqlite.select_for_write);
        assert!(!sqlite.used_for_write.as_str().contains("FOR UPDATE"));
        assert!(pg.upsert.as_str().contains("VALUES ($1, $2)"));
        assert_eq!(pg.upsert, sqlite.upsert);
        let shared = pg.upsert.clone();
        assert!(std::ptr::eq(shared.as_str(), pg.upsert.as_str()));
    }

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
            table_lock_keys("basis_storage"),
            (1_896_896_394, 838_215_977)
        );
        assert_eq!(
            table_lock_keys("basis_storage"),
            table_lock_keys("BASIS_STORAGE")
        );
        assert_ne!(
            table_lock_keys("basis_storage"),
            table_lock_keys("other_storage")
        );
    }
}
