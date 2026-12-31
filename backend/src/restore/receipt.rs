//! A single local slot, written in the same transaction as the replacement.
//! Only the matching job may advance or remove it.
use crate::{
    database::{DatabaseKind, DatabaseTransaction},
    db_settings,
    store::Store,
};

const READ: &str = "SELECT restore_id, phase FROM sepia_restore_receipt WHERE slot = 1";
const UNAVAILABLE: &str = "cannot verify the restore receipt";

pub(super) fn target(store: &Store) -> Result<String, String> {
    let config = db_settings::DatabaseConfig {
        kind: store.pool.kind(),
        url: store.pool.raw().connect_options().database_url.to_string(),
    };
    db_settings::target_id(&config, std::path::Path::new("."))
}

pub(super) async fn insert(tx: &mut DatabaseTransaction<'_>, id: &str) -> Result<(), String> {
    let result = sqlx::query(
        "INSERT INTO sepia_restore_receipt (slot, restore_id, phase) VALUES (1, ?, 'committed')",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .map_err(|_| "cannot record the restore commit")?;
    if result.rows_affected() != 1 {
        return Err("cannot record the restore commit".into());
    }
    Ok(())
}

pub(super) async fn read(store: &Store) -> Result<Option<(String, String)>, String> {
    sqlx::query_as(READ)
        .fetch_optional(&store.pool)
        .await
        .map_err(|_| UNAVAILABLE.into())
}

// An ordinary read can race a commit whose acknowledgement was lost. Acquire
// the same writer lock first, so absence now also rules out a late commit.
pub(super) async fn settled(store: &Store) -> Result<Option<(String, String)>, String> {
    let mut connection = store.pool.raw().acquire().await.map_err(|_| UNAVAILABLE)?;
    settled_on(&mut connection, store.pool.kind(), false).await
}

pub(super) async fn settled_on(
    connection: &mut sqlx::AnyConnection,
    kind: DatabaseKind,
    legacy: bool,
) -> Result<Option<(String, String)>, String> {
    // Only a pre-receipt job may be recovered before the table exists.
    let read_receipt = !legacy
        || db_settings::fetch_tables(connection, kind)
            .await?
            .iter()
            .any(|table| table == "sepia_restore_receipt");
    let mut tx = DatabaseTransaction::begin_settlement(connection, kind)
        .await
        .map_err(|_| UNAVAILABLE)?;
    let row = if read_receipt {
        sqlx::query_as(READ)
            .fetch_optional(&mut tx)
            .await
            .map_err(|_| UNAVAILABLE)?
    } else {
        None
    };
    tx.rollback().await.map_err(|_| UNAVAILABLE)?;
    Ok(row)
}

pub(super) async fn advance(store: &Store, id: &str, from: &str, to: &str) -> Result<(), String> {
    let result = sqlx::query(
        "UPDATE sepia_restore_receipt SET phase = ? WHERE slot = 1 AND restore_id = ? AND phase = ?",
    )
    .bind(to)
    .bind(id)
    .bind(from)
    .execute(&store.pool)
    .await
    .map_err(|_| "cannot advance the restore receipt")?;
    if result.rows_affected() != 1 {
        return Err("restore receipt changed unexpectedly".into());
    }
    Ok(())
}

pub(super) async fn clear(store: &Store, id: &str) -> Result<(), String> {
    sqlx::query(
        "DELETE FROM sepia_restore_receipt WHERE slot = 1 AND restore_id = ? AND phase = 'ready'",
    )
    .bind(id)
    .execute(&store.pool)
    .await
    .map_err(|_| "cannot clear the restore receipt")?;
    Ok(())
}
