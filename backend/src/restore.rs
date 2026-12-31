//! Backup restore.
//!
//! Every archive carries a portable SQLite snapshot, whatever engine produced
//! it. Restoring replaces the application tables of the ACTIVE database from
//! that snapshot inside one transaction, so a restore is atomic on SQLite,
//! PostgreSQL and MySQL alike and works between any pair of them. The
//! destination keeps its own schema and bookkeeping tables (`_sqlx_migrations`,
//! `sepia_write_lock`); only application rows are replaced, and the keystore
//! marker is rewritten for the backup's master key in the same transaction.

mod receipt;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use futures_util::TryStreamExt;
use sqlx::{
    Column, Connection, Row, SqliteConnection,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqliteSynchronous},
};

use crate::{
    KeyStore,
    backup::restore_settings,
    database::DatabaseKind,
    database_admin::TransitionRuntime,
    database_migration::ImportSummary,
    database_migration::{
        ColumnKind, IMPORT_TABLE_ORDER, SourceColumn, read_source_columns, reset_import_sequences,
    },
    db_settings,
    server::AppState,
    store::Store,
};

/// Tables a restore empties but never repopulates. Sessions are credentials
/// the backed-up machine issued; carrying them over would make cookies from
/// backup time valid again, so every restored gateway starts signed out.
const RESTORE_DROPPED_TABLES: &[&str] = &["sessions"];

/// Tables a restore neither clears nor repopulates: the site's own role and
/// its pairings describe THIS installation, not the backed-up one.
const RESTORE_KEPT_TABLES: &[&str] = &["site_replication", "replica_pairings"];

/// One source value in the representation of the SQLite column it lands in.
#[derive(Clone, Debug, PartialEq)]
enum Value {
    Int(i64),
    Text(String),
    Blob(Vec<u8>),
    Real(f64),
}

fn quote(kind: DatabaseKind, identifier: &str) -> String {
    match kind {
        DatabaseKind::MySql => format!("`{}`", identifier.replace('`', "``")),
        _ => format!("\"{}\"", identifier.replace('"', "\"\"")),
    }
}

/// `ORDER BY` on the integer primary key, so a copy is deterministic and
/// parent rows are inserted before the children that reference them.
fn order_clause(kind: DatabaseKind, columns: &[SourceColumn]) -> String {
    let mut keys: Vec<&SourceColumn> = columns
        .iter()
        .filter(|column| column.integer_primary_key > 0)
        .collect();
    keys.sort_by_key(|column| column.integer_primary_key);
    if keys.is_empty() {
        return String::new();
    }
    let list = keys
        .iter()
        .map(|column| quote(kind, &column.name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(" ORDER BY {list}")
}

async fn open_snapshot(path: &Path) -> Result<SqliteConnection, String> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .create_if_missing(false);
    SqliteConnection::connect_with(&options)
        .await
        .map_err(|_| "backup snapshot is not a readable SQLite database".to_string())
}

/// A text column as UTF-8. MySQL reports every TEXT column as a blob through
/// the Any driver; the schema keeps text in them, so there the bytes are read
/// and decoded.
fn text(row: &sqlx::any::AnyRow, index: usize) -> Result<Option<String>, sqlx::Error> {
    use sqlx_core::any::AnyTypeInfoKind;
    let kind = row
        .columns()
        .get(index)
        .map(|column| column.type_info().kind());
    if matches!(kind, Some(AnyTypeInfoKind::Blob)) {
        return row
            .try_get::<Option<Vec<u8>>, _>(index)?
            .map(|bytes| {
                String::from_utf8(bytes).map_err(|error| sqlx::Error::Decode(Box::new(error)))
            })
            .transpose();
    }
    row.try_get::<Option<String>, _>(index)
}

/// Reads one row of a server-engine table in the SQLite column's shape.
/// Booleans are BOOLEAN on PostgreSQL and SMALLINT on MySQL; both land as
/// 0/1 INTEGER.
fn read_value(
    row: &sqlx::any::AnyRow,
    index: usize,
    table: &str,
    column: &SourceColumn,
    kind: DatabaseKind,
) -> Result<Option<Value>, String> {
    let fail = |error: sqlx::Error| {
        format!(
            "cannot read column \"{table}.{}\" from the source database: {error}",
            column.name
        )
    };
    Ok(match column.kind {
        ColumnKind::Integer => row
            .try_get::<Option<i64>, _>(index)
            .map_err(fail)?
            .map(Value::Int),
        ColumnKind::Boolean if kind == DatabaseKind::Postgres => row
            .try_get::<Option<bool>, _>(index)
            .map_err(fail)?
            .map(|value| Value::Int(i64::from(value))),
        ColumnKind::Boolean => row
            .try_get::<Option<i64>, _>(index)
            .map_err(fail)?
            .map(|value| Value::Int(i64::from(value != 0))),
        ColumnKind::Text => text(row, index).map_err(fail)?.map(Value::Text),
        ColumnKind::Blob => row
            .try_get::<Option<Vec<u8>>, _>(index)
            .map_err(fail)?
            .map(Value::Blob),
        ColumnKind::Real => row
            .try_get::<Option<f64>, _>(index)
            .map_err(fail)?
            .map(Value::Real),
    })
}

/// Builds the portable SQLite snapshot of `source` at `destination`.
///
/// Server engines are read inside one REPEATABLE READ transaction, so every
/// table reflects the same instant while the gateway keeps serving. The
/// snapshot is a fresh database carrying the shipped SQLite schema; rows are
/// streamed one at a time, so large bodies are never held in memory.
/// `include_bodies == false` leaves the snapshot's `request_bodies` empty.
pub async fn snapshot_from_store(
    source: &Store,
    destination: &Path,
    include_bodies: bool,
) -> Result<(), String> {
    crate::backup::snapshot::export_store(source, destination, include_bodies).await
}

pub(crate) async fn fill_from_store(
    source: &Store,
    destination: &crate::backup::snapshot::OwnedSnapshot,
    include_bodies: bool,
) -> Result<(), String> {
    destination.check_empty()?;
    let options = SqliteConnectOptions::new()
        .filename(destination.path())
        .create_if_missing(false)
        .journal_mode(SqliteJournalMode::Off)
        .synchronous(SqliteSynchronous::Off);
    let target = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(|_| "snapshot database could not be opened".to_string())?;
    let outcome = export_rows(source, &target, include_bodies, destination).await;
    target.close().await;
    outcome
}

async fn export_rows(
    source: &Store,
    target: &SqlitePool,
    include_bodies: bool,
    _destination: &crate::backup::snapshot::OwnedSnapshot,
) -> Result<(), String> {
    let kind = source.pool.kind();
    // Same entry point the gateway uses at startup, so the snapshot schema is
    // exactly the one a restore expects.
    crate::MIGRATIONS
        .run(target)
        .await
        .map_err(|_| "snapshot schema initialization failed".to_string())?;
    let mut layout = std::collections::BTreeMap::new();
    {
        let mut schema = target
            .acquire()
            .await
            .map_err(|_| "snapshot database could not be opened".to_string())?;
        for table in IMPORT_TABLE_ORDER {
            layout.insert(*table, read_source_columns(&mut schema, table).await?);
        }
    }
    let mut connection = source
        .pool
        .raw()
        .acquire()
        .await
        .map_err(|error| format!("cannot reach the source database: {error}"))?;
    if kind == DatabaseKind::MySql {
        // MySQL fixes a transaction's isolation before the transaction
        // starts; inside one, `SET TRANSACTION` is refused. Without SESSION
        // this sets the level of the next transaction on this connection
        // only, so the pooled connection keeps its READ COMMITTED default.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *connection)
            .await
            .map_err(|error| format!("cannot isolate the source snapshot: {error}"))?;
    }
    let mut snapshot = connection
        .begin()
        .await
        .map_err(|error| format!("cannot start the source read snapshot: {error}"))?;
    let outcome = async {
        #[cfg(test)]
        _destination.checkpoint("isolation")?;
        if kind == DatabaseKind::Postgres {
            // First statement of the transaction: every later read in it sees the
            // same committed state.
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *snapshot)
                .await
                .map_err(|error| format!("cannot isolate the source snapshot: {error}"))?;
        }
        let mut write = target
            .acquire()
            .await
            .map_err(|_| "snapshot database could not be opened")?;
        sqlx::query("BEGIN")
            .execute(&mut *write)
            .await
            .map_err(|_| "snapshot write transaction failed")?;
        let copied = async {
            #[cfg(test)]
            _destination.checkpoint("export")?;
            for table in IMPORT_TABLE_ORDER {
                // An archive without request bodies never reads them (issue #28).
                if !include_bodies && *table == "request_bodies" {
                    continue;
                }
                let columns = &layout[table];
                // Each identifier is quoted for the database that reads it: the
                // source follows its own dialect, the snapshot is always SQLite.
                let source_columns = columns
                    .iter()
                    .map(|column| match (kind, column.kind) {
                        // MySQL's BOOLEAN is TINYINT, which the Any driver cannot
                        // read; integers and flags are read as plain integers.
                        (DatabaseKind::MySql, ColumnKind::Integer | ColumnKind::Boolean) => {
                            format!("CAST({} AS SIGNED)", quote(kind, &column.name))
                        }
                        _ => quote(kind, &column.name),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let snapshot_columns = columns
                    .iter()
                    .map(|column| quote(DatabaseKind::Sqlite, &column.name))
                    .collect::<Vec<_>>()
                    .join(", ");
                let select_sql = format!(
                    "SELECT {source_columns} FROM {}{}",
                    quote(kind, table),
                    order_clause(kind, columns)
                );
                let insert_sql = format!(
                    "INSERT INTO {} ({snapshot_columns}) VALUES ({})",
                    quote(DatabaseKind::Sqlite, table),
                    vec!["?"; columns.len()].join(", ")
                );
                let mut rows = sqlx::query(&select_sql).fetch(&mut *snapshot);
                while let Some(row) = rows
                    .try_next()
                    .await
                    .map_err(|error| format!("cannot read table \"{table}\": {error}"))?
                {
                    let mut query = sqlx::query(&insert_sql);
                    for (index, column) in columns.iter().enumerate() {
                        query = match read_value(&row, index, table, column, kind)? {
                            Some(Value::Int(value)) => query.bind(value),
                            Some(Value::Text(value)) => query.bind(value),
                            Some(Value::Blob(value)) => query.bind(value),
                            Some(Value::Real(value)) => query.bind(value),
                            None => query.bind(Option::<i64>::None),
                        };
                    }
                    query.execute(&mut *write).await.map_err(|error| {
                        format!("cannot write snapshot row for table \"{table}\": {error}")
                    })?;
                }
            }
            #[cfg(test)]
            _destination.checkpoint("target commit")?;
            sqlx::query("COMMIT")
                .execute(&mut *write)
                .await
                .map_err(|_| "snapshot commit failed".to_string())
                .map(|_| ())
        }
        .await;
        if copied.is_err() {
            let _ = sqlx::query("ROLLBACK").execute(&mut *write).await;
        }
        copied
    }
    .await;
    let ended = snapshot.rollback().await;
    if ended.is_err() {
        connection.close_on_drop();
        return Err("cannot finish the source read snapshot".into());
    }
    outcome
}

/// Verifies that a decrypted snapshot can replace the rows of `target`.
/// Read-only: the destination is probed, never written.
pub async fn validate_restore_target(snapshot_path: &Path, target: &Store) -> Result<(), String> {
    let kind = target.pool.kind();
    let mut source = open_snapshot(snapshot_path).await?;
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(&mut source)
        .await
        .map_err(|_| "backup snapshot integrity check failed".to_string())?;
    if integrity != "ok" {
        return Err("backup snapshot failed its integrity check".into());
    }
    let administrators: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM admins")
        .fetch_one(&mut source)
        .await
        .map_err(|_| "backup snapshot has no administrator table".to_string())?;
    if administrators == 0 {
        return Err(
            "the backup was taken before this gateway had an administrator; it cannot be restored"
                .into(),
        );
    }
    let mut present = std::collections::BTreeSet::new();
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(&mut source)
            .await
            .map_err(|_| "cannot list the backup snapshot's tables".to_string())?;
    for table in tables {
        present.insert(table);
    }
    for table in IMPORT_TABLE_ORDER {
        if !present.contains(*table) {
            // A snapshot taken by an older gateway predates a table the
            // destination has; it restores with that table empty.
            continue;
        }
        let columns = read_source_columns(&mut source, table).await?;
        let column_list = columns
            .iter()
            .map(|column| quote(kind, &column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let probe = format!("SELECT {column_list} FROM {} LIMIT 0", quote(kind, table));
        sqlx::query(&probe)
            .execute(target.pool.raw())
            .await
            .map_err(|_| {
                format!(
                    "this gateway's database schema does not match the backup table \"{table}\"; update the gateway to the backup's version or newer"
                )
            })?;
    }
    Ok(())
}

/// Everything a restore checks before it disturbs the gateway, so the
/// restore check answers exactly what a restore would do: the snapshot fits
/// this gateway's schema and carries an administrator, and a master key
/// fixed by `SEPIA_MASTER_KEY` is the backup's own. `None` means restorable.
pub async fn restore_blockers(
    state: &AppState,
    snapshot: &Path,
    backup_master_key: [u8; 32],
) -> Option<String> {
    if let Err(message) = validate_restore_target(snapshot, &state.store).await {
        return Some(message);
    }
    match KeyStore::source(&state.data_directory) {
        Ok(crate::crypto::KeySource::Environment)
            if backup_master_key != state.keys.backup_master_key() =>
        {
            Some(
                "this gateway's master key is fixed by SEPIA_MASTER_KEY and differs from the backup's; \
                 start the gateway with the backup's key or without the variable"
                    .into(),
            )
        }
        Ok(_) => None,
        Err(message) => Some(message),
    }
}

async fn copy_table(
    source: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    target: &mut crate::database::DatabaseTransaction<'_>,
    table: &str,
    columns: &[SourceColumn],
    kind: DatabaseKind,
) -> Result<u64, String> {
    let column_list = columns
        .iter()
        .map(|column| quote(kind, &column.name))
        .collect::<Vec<_>>()
        .join(", ");
    let select_sql = format!(
        "SELECT {} FROM \"{}\"{}",
        columns
            .iter()
            .map(|column| quote(DatabaseKind::Sqlite, &column.name))
            .collect::<Vec<_>>()
            .join(", "),
        table,
        order_clause(DatabaseKind::Sqlite, columns)
    );
    let insert_sql = format!(
        "INSERT INTO {} ({column_list}) VALUES ({})",
        quote(kind, table),
        vec!["?"; columns.len()].join(", ")
    );
    let mut rows = sqlx::query(&select_sql).fetch(&mut **source);
    let mut copied = 0u64;
    while let Some(row) = rows
        .try_next()
        .await
        .map_err(|error| format!("cannot read backup table \"{table}\": {error}"))?
    {
        let mut query = sqlx::query(&insert_sql);
        for (index, column) in columns.iter().enumerate() {
            let fail = |error: sqlx::Error| {
                format!(
                    "cannot read backup column \"{table}.{}\": {error}",
                    column.name
                )
            };
            query = match column.kind {
                ColumnKind::Integer => {
                    query.bind(row.try_get::<Option<i64>, _>(index).map_err(fail)?)
                }
                ColumnKind::Boolean if kind == DatabaseKind::Postgres => query.bind(
                    row.try_get::<Option<i64>, _>(index)
                        .map_err(fail)?
                        .map(|value| value != 0),
                ),
                ColumnKind::Boolean => {
                    query.bind(row.try_get::<Option<i64>, _>(index).map_err(fail)?)
                }
                ColumnKind::Text => {
                    query.bind(row.try_get::<Option<String>, _>(index).map_err(fail)?)
                }
                ColumnKind::Blob => {
                    query.bind(row.try_get::<Option<Vec<u8>>, _>(index).map_err(fail)?)
                }
                ColumnKind::Real => query.bind(row.try_get::<Option<f64>, _>(index).map_err(fail)?),
            };
        }
        query.execute(&mut *target).await.map_err(|error| {
            format!(
                "cannot restore row {} into \"{table}\": {error}",
                copied + 1
            )
        })?;
        copied += 1;
    }
    Ok(copied)
}

/// Replaces every application table of `target` with the snapshot's rows.
///
/// The whole replacement — deleting the old rows, inserting the backup's,
/// rewriting the keystore marker for `marker_key` and restarting PostgreSQL
/// identity sequences — is one transaction on the destination. Without a
/// restore job there is no receipt to resolve a lost commit acknowledgement.
pub async fn replace_from_snapshot(
    snapshot_path: &Path,
    target: &Store,
    marker_key: &KeyStore,
    on_table: &mut (dyn FnMut(&str, usize, usize) + Send),
) -> Result<ImportSummary, String> {
    replace(
        snapshot_path,
        target,
        marker_key,
        None,
        &mut |table, done, total| {
            on_table(table, done, total);
            Ok(())
        },
    )
    .await
    .map_err(|error| match error {
        ReplaceError::Aborted(message) => message,
        ReplaceError::Uncertain => "cannot confirm the restore transaction outcome".into(),
    })
}

enum ReplaceError {
    Aborted(String),
    Uncertain,
}

impl From<String> for ReplaceError {
    fn from(message: String) -> Self {
        Self::Aborted(message)
    }
}

async fn replace(
    snapshot_path: &Path,
    target: &Store,
    marker_key: &KeyStore,
    job: Option<&str>,
    on_table: &mut (dyn FnMut(&str, usize, usize) -> Result<(), String> + Send),
) -> Result<ImportSummary, ReplaceError> {
    let kind = target.pool.kind();
    let mut source = open_snapshot(snapshot_path).await?;
    let read = source
        .begin()
        .await
        .map_err(|_| "cannot start the backup read transaction".to_string())?;
    let mut read = read;
    let mut schema = std::collections::BTreeMap::new();
    for table in IMPORT_TABLE_ORDER {
        let exists: Option<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
                .bind(table)
                .fetch_optional(&mut *read)
                .await
                .map_err(|_| "cannot read the backup schema".to_string())?;
        if exists.is_some() {
            schema.insert(*table, read_source_columns(&mut read, table).await?);
        }
    }

    let transaction = target
        .pool
        .begin()
        .await
        .map_err(|error| format!("cannot start the restore transaction: {error}"))?;
    let mut transaction = transaction;
    let result = async {
        // Children before parents so foreign keys never see dangling rows.
        for table in IMPORT_TABLE_ORDER.iter().rev() {
            if RESTORE_KEPT_TABLES.contains(table) {
                continue;
            }
            sqlx::query(&format!("DELETE FROM {}", quote(kind, table)))
                .execute(&mut transaction)
                .await
                .map_err(|error| format!("cannot clear table \"{table}\": {error}"))?;
        }
        let mut tables = Vec::with_capacity(IMPORT_TABLE_ORDER.len());
        let mut total_rows = 0u64;
        for (index, table) in IMPORT_TABLE_ORDER.iter().enumerate() {
            let rows = match (schema.get(*table), RESTORE_DROPPED_TABLES.contains(table)) {
                (Some(columns), false) if !RESTORE_KEPT_TABLES.contains(table) => {
                    copy_table(&mut read, &mut transaction, table, columns, kind).await?
                }
                _ => 0,
            };
            total_rows += rows;
            tables.push(crate::database_migration::TableImport {
                table: (*table).to_string(),
                rows,
            });
            on_table(table, index + 1, IMPORT_TABLE_ORDER.len())?;
        }
        let (nonce, ciphertext) = marker_key
            .encrypt("sepia-key-check-v1")
            .map_err(|_| "cannot write the backup's key marker".to_string())?;
        let upsert = match kind {
            DatabaseKind::MySql => "INSERT INTO keystore_metadata (id, nonce, ciphertext) VALUES (1, ?, ?) ON DUPLICATE KEY UPDATE nonce = VALUES(nonce), ciphertext = VALUES(ciphertext)",
            _ => "INSERT INTO keystore_metadata (id, nonce, ciphertext) VALUES (1, ?, ?) ON CONFLICT (id) DO UPDATE SET nonce = excluded.nonce, ciphertext = excluded.ciphertext",
        };
        sqlx::query(upsert)
            .bind(nonce)
            .bind(ciphertext)
            .execute(&mut transaction)
            .await
            .map_err(|error| format!("cannot write the keystore marker: {error}"))?;
        // The usage rollup was built from the rows the restore replaced; the
        // next reads rebuild it from the restored requests.
        crate::rollup::clear_usage_rollup(&mut transaction).await?;
        if kind == DatabaseKind::Postgres {
            reset_import_sequences(&mut transaction).await?;
        }
        if let Some(id) = job {
            receipt::insert(&mut transaction, id).await?;
        }
        Ok(ImportSummary { tables, total_rows })
    }
    .await;
    let _ = read.rollback().await;
    match result {
        Ok(summary) => {
            if transaction.commit().await.is_ok() {
                return Ok(summary);
            }
            if let Some(id) = job {
                match receipt::settled(target).await {
                    Ok(Some((owner, phase))) if owner == id && phase == "committed" => {
                        return Ok(summary);
                    }
                    Ok(None) => {
                        return Err(ReplaceError::Aborted(
                            "restore transaction rolled back".into(),
                        ));
                    }
                    _ => {}
                }
            }
            Err(ReplaceError::Uncertain)
        }
        Err(message) => {
            transaction
                .rollback()
                .await
                .map_err(|_| ReplaceError::Uncertain)?;
            Err(ReplaceError::Aborted(message))
        }
    }
}

// ---------------------------------------------------------------------------
// Restore record and the drained restore run
// ---------------------------------------------------------------------------

fn restore_path(directory: &Path) -> PathBuf {
    directory.join("restore-transition.json")
}

/// Progress of a restore. The record survives the restart that finishes it.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RestoreState {
    pub id: String,
    /// `decrypting`, `checking`, `draining`, `importing`, `starting`,
    /// `pending`, `complete` or `failed`.
    pub phase: String,
    pub message: String,
    pub backup_id: String,
    pub started_at: i64,
    pub updated_at: i64,
    pub tables_done: usize,
    pub tables_total: usize,
    // Set durably before replacement. Older versions wrote starting without
    // a receipt. Keep this discriminator out of the public status response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_id: Option<String>,
}

pub fn read_restore_state(directory: &Path) -> Result<Option<RestoreState>, String> {
    let bytes = match std::fs::read(restore_path(directory)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("restore record is unreadable".into()),
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| "restore record is invalid".into())
}

fn write_restore_state(directory: &Path, state: &RestoreState) -> Result<(), String> {
    db_settings::write_private_file(
        &restore_path(directory),
        &serde_json::to_vec(state).map_err(|_| "restore record encoding failed")?,
    )?;
    crate::backup::sync_directory(directory)
}

/// Writes the `decrypting` record a restore starts from and returns it: the
/// console follows the restore through it from the decrypt on.
pub fn begin_restore(directory: &Path, backup_id: &str) -> Result<RestoreState, String> {
    begin_restore_with_jobs(directory, backup_id, &Default::default())
}

pub(crate) fn begin_restore_with_jobs(
    directory: &Path,
    backup_id: &str,
    jobs: &crate::backup::BackupJobs,
) -> Result<RestoreState, String> {
    match read_restore_state(directory)? {
        Some(previous) if matches!(previous.phase.as_str(), "complete" | "failed") => {
            // The staged path is shared. A same-key restore won't overwrite it,
            // so clear any residue before replacing the terminal record.
            crate::backup::clear_staged_master_key(directory)?;
        }
        Some(_) => return Err("a previous restore still needs to finish".into()),
        None if crate::backup::read_staged_master_key(directory)?.is_some() => {
            return Err(MISMATCH.into());
        }
        None => {}
    }
    let now = chrono::Utc::now().timestamp();
    let state = RestoreState {
        target_id: None,
        id: hex::encode(rand::random::<[u8; 16]>()),
        phase: "decrypting".into(),
        message: "decrypting the backup archive".into(),
        backup_id: backup_id.into(),
        started_at: now,
        updated_at: now,
        tables_done: 0,
        tables_total: 0,
    };
    if let Err(error) = write_restore_state(directory, &state) {
        fail_initial_write(directory, state, jobs);
        return Err(error);
    }
    Ok(state)
}

// A permission or directory sync error can follow a successful rename. No
// worker will run for this id. Never replace an older job on a pre-rename error.
fn fail_initial_write(
    directory: &Path,
    mut record: RestoreState,
    jobs: &crate::backup::BackupJobs,
) {
    let visible = match read_restore_state(directory) {
        Ok(Some(saved)) if saved.id == record.id && saved.phase == "decrypting" => true,
        Ok(_) => return,
        Err(_) => false,
    };
    record.phase = "failed".into();
    record.message = PROGRESS_ERROR.into();
    record.updated_at = chrono::Utc::now().timestamp();
    if !visible || write_restore_state(directory, &record).is_err() {
        // check_previous retries only after confirming ownership on disk.
        jobs.remember_restore(Some(record));
    }
}

const PROGRESS_ERROR: &str = "restore stopped because progress could not be saved";
const RESTART: &str =
    "the database was restored. Restart the gateway to finish. Do not import the backup again.";
const SETTINGS_PENDING: &str = "The database was restored. Backup settings are still pending. Check the data directory and restart the gateway. Do not import the backup again.";
const UNKNOWN: &str = "the restore commit could not be confirmed. Restart with the same database to check it. Do not import the backup again.";
const MISMATCH: &str = "the restore record does not match the active database receipt";
const COMPLETE: &str = "the backup is now serving";

fn set_phase(
    directory: &Path,
    state: &mut RestoreState,
    phase: &str,
    message: &str,
) -> Result<(), String> {
    let mut next = state.clone();
    next.phase = phase.into();
    next.message = message.into();
    next.updated_at = chrono::Utc::now().timestamp();
    write_restore_state(directory, &next).map_err(|_| PROGRESS_ERROR)?;
    *state = next;
    Ok(())
}

// A terminal report must remain observable even on a full or read-only disk.
fn report(state: &AppState, mut record: RestoreState, phase: &str, message: &str) -> RestoreState {
    if set_phase(&state.data_directory, &mut record, phase, message).is_err() {
        eprintln!("restore progress could not be persisted");
        record.phase = phase.into();
        record.message = message.into();
        record.updated_at = chrono::Utc::now().timestamp();
        state.backup_jobs.remember_restore(Some(record.clone()));
    } else {
        state.backup_jobs.remember_restore(None);
    }
    record
}

pub(crate) async fn check_previous(state: &AppState) -> Result<(), String> {
    if receipt::read(&state.store).await?.is_some() {
        return Err("a previous restore still needs to finish".into());
    }
    if let Some(previous) = state.backup_jobs.unsaved_restore()
        && previous.phase == "failed"
        && read_restore_state(&state.data_directory)?.is_some_and(|saved| saved.id == previous.id)
    {
        write_restore_state(&state.data_directory, &previous)?;
        state.backup_jobs.remember_restore(None);
    }
    Ok(())
}

pub async fn restore_status(state: &AppState, id: &str) -> Option<RestoreState> {
    let mut record = state
        .backup_jobs
        .unsaved_restore()
        .filter(|r| r.id == id)
        .or_else(|| {
            read_restore_state(&state.data_directory)
                .ok()
                .flatten()
                .filter(|r| r.id == id)
        })?;
    if record.target_id.is_some()
        && matches!(record.phase.as_str(), "importing" | "pending" | "starting")
        && receipt::target(&state.store).ok() == record.target_id
        && let Ok(Some((owner, phase))) = receipt::read(&state.store).await
        && owner == id
        && phase == "ready"
    {
        record.phase = "complete".into();
        record.message = COMPLETE.into();
    }
    record.target_id = None;
    Some(record)
}

/// A restore still in progress must resume against the original target
/// even if the key was already installed.
pub fn check_startup_target(
    directory: &Path,
    config: &db_settings::DatabaseConfig,
) -> Result<(), String> {
    if let Some(record) = read_restore_state(directory)?
        && !matches!(record.phase.as_str(), "complete" | "failed")
        && let Some(target) = record.target_id
        && db_settings::target_id(config, directory)? != target
    {
        return Err(MISMATCH.into());
    }
    Ok(())
}

fn check_receipt(
    record: &RestoreState,
    target: &str,
    owner: &str,
    phase: &str,
) -> Result<(), String> {
    if !matches!(phase, "committed" | "applied" | "ready")
        || owner != record.id
        || record.target_id.as_deref() != Some(target)
        || !matches!(
            record.phase.as_str(),
            "importing" | "pending" | "starting" | "complete"
        )
        || (record.phase == "complete" && phase != "ready")
    {
        return Err(MISMATCH.into());
    }
    Ok(())
}

/// Called under the instance lock, before migrations. The importer used a
/// different connection, so its commit may still be in flight. Only inspect
/// the marker after settling that writer, and keep the staged key on doubt.
pub async fn startup_keystore(
    directory: &Path,
    config: &db_settings::DatabaseConfig,
    source: &crate::crypto::KeySource,
    current: KeyStore,
) -> Result<KeyStore, String> {
    let Some(staged) = crate::backup::read_staged_master_key(directory)? else {
        check_startup_target(directory, config)?;
        db_settings::verify_existing_keystore(config, directory, &current).await?;
        return Ok(current);
    };
    let record = read_restore_state(directory)?.ok_or(MISMATCH)?;
    let target = db_settings::target_id(config, directory)?;
    if record.target_id.as_ref().is_some_and(|id| id != &target) {
        return Err(MISMATCH.into());
    }
    let legacy = record.target_id.is_none();
    let mut connection = db_settings::restore_connection(config, directory).await?;
    let receipt = receipt::settled_on(&mut connection, config.kind, legacy).await?;
    connection.close().await.map_err(|_| UNKNOWN)?;
    let candidate = KeyStore::from_backup_master(staged);
    let use_staged = match receipt {
        Some((owner, phase)) => {
            check_receipt(&record, &target, &owner, &phase)?;
            true
        }
        // Older restores had no receipt. A positive marker is still required.
        None if legacy => db_settings::verify_existing_keystore(config, directory, &candidate)
            .await
            .is_ok_and(|present| present),
        None if matches!(record.phase.as_str(), "importing" | "failed" | "complete") => false,
        None => return Err(MISMATCH.into()),
    };
    let keys = if use_staged { candidate } else { current };
    if !db_settings::verify_existing_keystore(config, directory, &keys).await? {
        return Err(MISMATCH.into());
    }
    if use_staged {
        KeyStore::install(source, staged)?;
    }
    let _ = crate::backup::clear_staged_master_key(directory);
    Ok(keys)
}

// Only the importer after commit or startup with a matching committed
// receipt may install the group. An ambiguous UPDATE is safe to retry at
// startup: applied skips the writes, committed repeats the whole group.
async fn apply_settings(directory: &Path, store: &Store, id: &str) -> Result<(), String> {
    restore_settings::apply(directory, id).map_err(|_| SETTINGS_PENDING)?;
    receipt::advance(store, id, "committed", "applied")
        .await
        .map_err(|_| SETTINGS_PENDING.into())
}

/// Carried through initialization. Only a fully initialized gateway may
/// advance the receipt to ready and publish completion.
pub struct PendingRestore {
    record: RestoreState,
    ready: bool,
}

pub async fn resume_restore(
    directory: &Path,
    store: &Store,
) -> Result<Option<PendingRestore>, String> {
    let record = read_restore_state(directory)?;
    let receipt = if record
        .as_ref()
        .is_some_and(|r| matches!(r.phase.as_str(), "importing" | "pending"))
    {
        receipt::settled(store).await?
    } else {
        receipt::read(store).await?
    };
    let Some(mut record) = record else {
        return if receipt.is_none() {
            Ok(None)
        } else {
            Err(MISMATCH.into())
        };
    };
    if let Some((owner, phase)) = receipt {
        check_receipt(&record, &receipt::target(store)?, &owner, &phase)?;
        if phase == "committed" {
            apply_settings(directory, store, &record.id).await?;
        }
        return Ok(Some(PendingRestore {
            record,
            ready: phase == "ready",
        }));
    }
    match record.phase.as_str() {
        "failed" | "complete" => Ok(None),
        "starting" if record.target_id.is_none() => Ok(Some(PendingRestore {
            record,
            ready: false,
        })),
        "decrypting" | "checking" | "draining" | "importing" => {
            if let Some(target) = &record.target_id
                && *target != receipt::target(store)?
            {
                return Err(MISMATCH.into());
            }
            if record.target_id.is_some() {
                restore_settings::discard_uncommitted(directory, &record.id)?;
            }
            set_phase(
                directory,
                &mut record,
                "failed",
                "restore interrupted before a confirmed commit",
            )?;
            Ok(None)
        }
        _ => Err(MISMATCH.into()),
    }
}

pub async fn finish_restore(
    state: &AppState,
    pending: Option<PendingRestore>,
) -> Result<(), String> {
    let Some(PendingRestore { mut record, ready }) = pending else {
        return Ok(());
    };
    let has_receipt = record.target_id.is_some();
    if has_receipt && !ready {
        receipt::advance(&state.store, &record.id, "applied", "ready").await?;
    }
    if record.phase != "complete" {
        record = report(state, record, "complete", COMPLETE);
        if state
            .backup_jobs
            .unsaved_restore()
            .is_some_and(|r| r.id == record.id)
        {
            return Ok(());
        }
    }
    if has_receipt {
        if restore_settings::cleanup(&state.data_directory, &record.id).is_err() {
            eprintln!("restore is complete but settings cleanup must be retried at startup");
        } else if receipt::clear(&state.store, &record.id).await.is_err() {
            eprintln!("restore is complete but receipt cleanup must be retried at startup");
        }
    }
    Ok(())
}

/// Removes the decrypted snapshot of a restore when its owner returns,
/// whichever way.
struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Restores the archive at `archive` and returns the record it leaves: the
/// archive is decrypted, checked that this gateway can adopt it, then run
/// against a frozen gateway ([`run_restore`]). The caller has written the
/// record and holds the operation, which ends up with the restore or is
/// dropped with its failure. Only a pre-commit failure is reported as failed.
/// The decrypted snapshot is removed on every exit.
pub async fn restore_archive<R: TransitionRuntime>(
    state: AppState,
    runtime: R,
    mut record: RestoreState,
    archive: PathBuf,
    snapshot_path: PathBuf,
    recovery_password: &str,
    operation: R::Operation,
) -> RestoreState {
    let directory = state.data_directory.clone();
    let _snapshot_cleanup = RemoveOnDrop(snapshot_path.clone());
    let metadata =
        match crate::backup::decrypt_on_worker(&archive, &snapshot_path, recovery_password, None)
            .await
        {
            Ok(metadata) => metadata,
            Err(message) => return report(&state, record, "failed", &message),
        };
    if let Err(message) = set_phase(
        &directory,
        &mut record,
        "checking",
        "checking that this gateway can restore the backup",
    ) {
        return report(&state, record, "failed", &message);
    }
    if let Some(message) = restore_blockers(&state, &snapshot_path, metadata.master_key()).await {
        return report(&state, record, "failed", &message);
    }
    if let Err(message) = set_phase(
        &directory,
        &mut record,
        "draining",
        "waiting for in-flight requests to finish",
    ) {
        return report(&state, record, "failed", &message);
    }
    run_restore(
        state,
        runtime,
        record,
        snapshot_path,
        metadata.master_key(),
        metadata.settings,
        operation,
    )
    .await
}

/// Runs a restore against a frozen gateway.
///
/// The caller has already validated the archive and written the `draining`
/// record. Admission freezes for the whole import; on any failure before the
/// commit the freeze lifts with the previous data intact, and on success the
/// gateway restarts so every in-memory cache is rebuilt from the backup.
pub async fn run_restore<R: TransitionRuntime>(
    state: AppState,
    runtime: R,
    mut record: RestoreState,
    snapshot_path: PathBuf,
    master_key: [u8; 32],
    settings: Option<crate::backup::ArchiveSettings>,
    _operation: R::Operation,
) -> RestoreState {
    let directory = state.data_directory.clone();
    let _snapshot_cleanup = RemoveOnDrop(snapshot_path.clone());
    let freeze = match runtime
        .enter(&state, std::time::Duration::from_secs(60))
        .await
    {
        Ok(freeze) => freeze,
        Err(_) => {
            return report(
                &state,
                record,
                "failed",
                "restore cancelled: in-flight requests did not finish in time",
            );
        }
    };
    let target = match receipt::target(&state.store) {
        Ok(target) => target,
        Err(_) => {
            return report(
                &state,
                record,
                "failed",
                "cannot identify the restore target",
            );
        }
    };
    const IMPORTING: &str = "copying the backup into the database";
    record.target_id = Some(target);
    if let Err(message) = set_phase(&directory, &mut record, "importing", IMPORTING) {
        return report(&state, record, "failed", &message);
    }
    let marker_key = KeyStore::from_backup_master(master_key);
    let key_changes = master_key != state.keys.backup_master_key();
    // Stage the backup's key before the database commit: whichever step is
    // interrupted, startup reads the database marker to decide which key is
    // the right one. A failure here leaves the database untouched, so the
    // freeze lifts with its guard and the gateway keeps serving the previous
    // data.
    if key_changes && let Err(message) = crate::backup::stage_master_key(&directory, master_key) {
        return report(&state, record, "failed", &message);
    }
    let id = record.id.clone();
    if let Err(message) = restore_settings::prepare(&directory, &id, settings.as_ref()) {
        if key_changes {
            let _ = crate::backup::clear_staged_master_key(&directory);
        }
        return report(&state, record, "failed", &message);
    }
    let outcome = replace(
        &snapshot_path,
        &state.store,
        &marker_key,
        Some(&id),
        &mut |_, done, total| {
            let mut next = record.clone();
            next.tables_done = done;
            next.tables_total = total;
            set_phase(&directory, &mut next, "importing", IMPORTING)?;
            record = next;
            Ok(())
        },
    )
    .await;
    let summary = match outcome {
        Ok(summary) => summary,
        Err(ReplaceError::Aborted(message)) => {
            if restore_settings::cleanup(&directory, &id).is_err() {
                eprintln!("could not remove uncommitted restore settings");
            }
            if key_changes {
                let _ = crate::backup::clear_staged_master_key(&directory);
            }
            return report(&state, record, "failed", &message);
        }
        Err(ReplaceError::Uncertain) => {
            runtime.keep_closed(freeze);
            // Leave the durable importing record for startup to resolve under
            // the writer lock, including a rollback whose reply was lost.
            record.phase = "pending".into();
            record.message = UNKNOWN.into();
            state.backup_jobs.remember_restore(Some(record.clone()));
            return record;
        }
    };
    runtime.keep_closed(freeze);
    let key_note = if key_changes {
        match KeyStore::source(&directory).and_then(|source| KeyStore::install(&source, master_key))
        {
            Ok(()) => {
                let _ = crate::backup::clear_staged_master_key(&directory);
                String::new()
            }
            // The database already holds the backup; the staged key is
            // installed by the next start instead.
            Err(message) => {
                format!(" The backup's master key will be installed at startup: {message}")
            }
        }
    } else {
        String::new()
    };
    if let Err(message) = apply_settings(&directory, &state.store, &id).await {
        return report(&state, record, "pending", &message);
    }
    record.tables_done = record.tables_total;
    record = report(
        &state,
        record,
        "starting",
        &format!(
            "restored {} rows across {} tables; restarting the gateway{key_note}",
            summary.total_rows,
            summary.tables.len()
        ),
    );
    // The restart replaces or exits the process without unwinding this task,
    // so the decrypted snapshot is removed here rather than on drop.
    let _ = std::fs::remove_file(&snapshot_path);
    if runtime.restart(&state).await.is_err() {
        return report(&state, record, "pending", RESTART);
    }
    record
}
