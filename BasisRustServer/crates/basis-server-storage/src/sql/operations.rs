//! Shared player and operator operations for both SQL drivers.
use super::transaction::{commit_with_deadline, Access, Driver, SqlStore, PLAYER_DEADLINE};
use crate::{
    admin::{StorageAdminAction, StorageAdminReply},
    player::{apply_request, is_write, quota_allows, PlayerRecord},
};
use anyhow::Result;
use basis_protocol::storage::{StorageReply, StorageRequest, StorageStatus};
use sqlx::{Encode, Executor, FromRow, IntoArguments, Transaction, Type};

impl<DB: Driver> SqlStore<DB>
where
    for<'c> &'c mut DB::Connection: Executor<'c, Database = DB>,
    DB::Arguments: IntoArguments<DB>,
    for<'q> &'q str: Encode<'q, DB> + Type<DB>,
    Vec<u8>: for<'q> Encode<'q, DB> + Type<DB>,
    (Vec<u8>,): for<'r> FromRow<'r, DB::Row>,
    (i64,): for<'r> FromRow<'r, DB::Row>,
    (i64, i64): for<'r> FromRow<'r, DB::Row>,
    (String, Vec<u8>): for<'r> FromRow<'r, DB::Row>,
{
    async fn load(
        &self,
        tx: &mut Transaction<'_, DB>,
        owner: &str,
        access: Access,
    ) -> Result<(PlayerRecord, usize)> {
        let select = if access == Access::Write {
            &self.sql.select_for_write
        } else {
            &self.sql.select
        };
        let data: Option<Vec<u8>> = sqlx::query_scalar(select.clone())
            .bind(owner)
            .fetch_optional(&mut **tx)
            .await?;
        let size = data.as_ref().map_or(0, Vec::len);
        Ok((PlayerRecord::decode(owner, data.as_deref())?, size))
    }

    pub(super) async fn execute(
        &self,
        owner: &str,
        request: StorageRequest,
        limit: usize,
        total_limit: usize,
    ) -> Result<StorageReply> {
        commit_with_deadline(PLAYER_DEADLINE, async {
            let access = if is_write(request.op) {
                Access::Write
            } else {
                Access::Read
            };
            let mut tx = DB::begin(self, access).await?;
            let (record, previous_size) = self.load(&mut tx, owner, access).await?;
            let (mut reply, updated) = apply_request(&record, request, limit);
            if let Some(updated) = updated {
                let payload = updated.payload()?;
                let used: i64 = sqlx::query_scalar(self.sql.used_for_write.clone())
                    .fetch_one(&mut *tx)
                    .await?;
                let used = usize::try_from(used)?;
                let next = used
                    .saturating_sub(previous_size)
                    .saturating_add(payload.len());
                if !quota_allows(used, next, total_limit) {
                    reply.status = StorageStatus::Full;
                    reply.used = record.used() as i32;
                    // There was no mutation. Release the locks by rollback.
                    return Ok((None, reply));
                }
                if payload.is_empty() {
                    self.delete(&mut tx, owner).await?;
                } else {
                    sqlx::query(self.sql.upsert.clone())
                        .bind(owner)
                        .bind(payload)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            Ok((Some(tx), reply))
        })
        .await
    }

    pub(super) async fn admin(&self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        match action {
            StorageAdminAction::Statistics => {
                // One statement gives the count and counter a consistent snapshot.
                let mut tx = DB::begin(self, Access::Read).await?;
                let (records, bytes): (i64, i64) = sqlx::query_as(self.sql.statistics.clone())
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(StorageAdminReply::Statistics {
                    backend: DB::LABEL,
                    records: records.try_into()?,
                    bytes: bytes.try_into()?,
                })
            }
            StorageAdminAction::Inspect(owner) => {
                let mut tx = DB::begin(self, Access::Read).await?;
                let (record, _) = self.load(&mut tx, &owner, Access::Read).await?;
                tx.commit().await?;
                Ok(StorageAdminReply::Inspection {
                    owner,
                    record: record.into(),
                })
            }
            StorageAdminAction::Wipe(owner) => {
                // Delete without decoding, so corrupt data can also be removed.
                commit_with_deadline(PLAYER_DEADLINE, async {
                    let mut tx = DB::begin(self, Access::Write).await?;
                    self.delete(&mut tx, &owner).await?;
                    Ok((Some(tx), ()))
                })
                .await?;
                Ok(StorageAdminReply::Wiped { owner })
            }
            StorageAdminAction::RepairAccounting => {
                let removed_empty = self.repair().await?;
                tracing::info!(removed_empty, table = %self.sql.table, "player storage accounting repaired");
                Ok(StorageAdminReply::Repaired { removed_empty })
            }
        }
    }
}
