//! All KV writers lock the plugin row first. Quotas use database equality and
//! the final state of a batch, including overwrites and space freed by deletes.
use crate::{
    Store,
    database::{DatabaseKind, DatabaseTransaction},
    plugin_budget::{PluginLimits, Quota},
};
use sqlx::Row;
use std::collections::BTreeMap;

#[derive(Debug, thiserror::Error)]
pub(crate) enum KvWriteError {
    #[error("kv_key_too_large")]
    KeySize,
    #[error("kv_value_too_large")]
    ValueSize,
    #[error("kv_rows_exceeded")]
    Rows,
    #[error("kv_bytes_exceeded")]
    Bytes,
    #[error("kv_plugin_missing")]
    Missing,
    #[error("kv_store_failed")]
    Storage(#[from] sqlx::Error),
}

pub(crate) async fn write_one(
    store: &Store,
    id: &str,
    key: &str,
    value: Option<&str>,
) -> Result<(), KvWriteError> {
    let kind = store.pool.kind();
    let writes = BTreeMap::from([(key.to_owned(), value.map(str::to_owned))]);
    let mut tx = store.pool.begin_with("BEGIN IMMEDIATE").await?;
    let sql = match kind {
        DatabaseKind::Sqlite => "SELECT id FROM plugins WHERE id = ?",
        _ => "SELECT id FROM plugins WHERE id = ? FOR UPDATE",
    };
    let parent: Option<String> = sqlx::query_scalar(sql)
        .bind(id)
        .fetch_optional(&mut tx)
        .await?;
    if parent.as_deref() != Some(id) {
        return Err(KvWriteError::Missing);
    }
    if let Err(error) =
        apply_kv_writes_tx(&mut tx, kind, id, &writes, &PluginLimits::default()).await
    {
        tx.rollback().await?;
        return Err(error);
    }
    tx.commit().await?;
    Ok(())
}

async fn usage(
    tx: &mut DatabaseTransaction<'_>,
    kind: DatabaseKind,
    id: &str,
) -> Result<Quota, sqlx::Error> {
    let sql = match kind {
        DatabaseKind::Sqlite => {
            "SELECT COUNT(*) AS n, COALESCE(SUM(length(CAST(key AS BLOB)) + length(CAST(value AS BLOB))), 0) AS used_bytes FROM plugin_kv WHERE plugin_id = ?"
        }
        DatabaseKind::Postgres => {
            "SELECT COUNT(*) AS n, CAST(COALESCE(SUM(OCTET_LENGTH(key) + OCTET_LENGTH(value)), 0) AS BIGINT) AS used_bytes FROM plugin_kv WHERE plugin_id = ?"
        }
        DatabaseKind::MySql => {
            "SELECT CAST(COUNT(*) AS SIGNED) AS n, CAST(COALESCE(SUM(OCTET_LENGTH(key) + OCTET_LENGTH(value)), 0) AS SIGNED) AS used_bytes FROM plugin_kv WHERE plugin_id = ?"
        }
    };
    let row = sqlx::query(sql).bind(id).fetch_one(&mut *tx).await?;
    let read = |column: &str| {
        usize::try_from(row.try_get::<i64, _>(column)?)
            .map_err(|_| sqlx::Error::Protocol("invalid plugin KV usage".into()))
    };
    Ok(Quota {
        count: read("n")?,
        bytes: read("used_bytes")?,
    })
}

/// Requires the parent lock. The caller must roll back on any error.
pub(crate) async fn apply_kv_writes_tx(
    tx: &mut DatabaseTransaction<'_>,
    kind: DatabaseKind,
    id: &str,
    writes: &BTreeMap<String, Option<String>>,
    limits: &PluginLimits,
) -> Result<(), KvWriteError> {
    let mut has_sets = false;
    for (key, value) in writes {
        let Some(value) = value else { continue };
        has_sets = true;
        if key.len() > limits.kv_key {
            return Err(KvWriteError::KeySize);
        }
        if value.len() > limits.kv_value {
            let sql = match kind {
                DatabaseKind::Sqlite => {
                    "SELECT 1 FROM plugin_kv WHERE plugin_id = ? AND key = ? AND length(CAST(value AS BLOB)) > ?"
                }
                _ => {
                    "SELECT 1 FROM plugin_kv WHERE plugin_id = ? AND key = ? AND OCTET_LENGTH(value) > ?"
                }
            };
            let shrinking = sqlx::query(sql)
                .bind(id)
                .bind(key)
                .bind(value.len() as i64)
                .fetch_optional(&mut *tx)
                .await?;
            if shrinking.is_none() {
                return Err(KvWriteError::ValueSize);
            }
        }
    }
    let before = if has_sets {
        Some(usage(tx, kind, id).await?)
    } else {
        None
    };
    for (key, value) in writes {
        if value.is_none() {
            sqlx::query("DELETE FROM plugin_kv WHERE plugin_id = ? AND key = ?")
                .bind(id)
                .bind(key)
                .execute(&mut *tx)
                .await?;
        }
    }
    if let Some(before) = before {
        for (key, value) in writes {
            let Some(value) = value else { continue };
            sqlx::query("INSERT INTO plugin_kv (plugin_id, key, value) VALUES (?, ?, ?) ON CONFLICT(plugin_id, key) DO UPDATE SET value = excluded.value")
                .bind(id).bind(key).bind(value).execute(&mut *tx).await?;
        }
        let after = usage(tx, kind, id).await?;
        if after.count > before.count.max(limits.storage.count) {
            return Err(KvWriteError::Rows);
        }
        if after.bytes > before.bytes.max(limits.storage.bytes) {
            return Err(KvWriteError::Bytes);
        }
    }
    Ok(())
}
