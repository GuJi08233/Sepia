//! Only the installer's invocation owns this overlay. No transaction is held
//! while guest code runs. Validate all dependencies under the plugin row lock.
use crate::{
    Store,
    database::{DatabaseKind, DatabaseTransaction},
    plugin_budget::{PluginLimits, Quota},
    plugin_kv::apply_kv_writes_tx,
    store::PluginRecord,
};
use sqlx::Row;
use std::collections::{BTreeMap, BTreeSet};

const CONFLICT: &str = "plugin changed during installation";
const KV_CONFLICT: &str = "plugin migration failed: concurrent KV change";
const STORAGE: &str = "kv_store_failed";
const KEYS: &str = "SELECT key FROM plugin_kv WHERE plugin_id = ? ORDER BY key LIMIT ?";

// install_record carries the original ID, enabled state, installed_at and
// config forward unchanged. Keep just the baseline fields it overwrites.
pub(crate) struct PluginRevision {
    pub version: String,
    sha256: String,
    status: String,
    updated_at: String,
}

impl From<&PluginRecord> for PluginRevision {
    fn from(record: &PluginRecord) -> Self {
        Self {
            version: record.version.clone(),
            sha256: record.sha256.clone(),
            status: record.status.clone(),
            updated_at: record.updated_at.clone(),
        }
    }
}

impl PluginRevision {
    pub async fn lock_current(
        &self,
        tx: &mut DatabaseTransaction<'_>,
        kind: DatabaseKind,
        record: &PluginRecord,
    ) -> Result<(), String> {
        let sql = match kind {
            DatabaseKind::Sqlite => {
                "SELECT id, version, sha256, enabled, status, config, installed_at, updated_at FROM plugins WHERE id = ?"
            }
            _ => {
                "SELECT id, version, sha256, enabled, status, config, installed_at, updated_at FROM plugins WHERE id = ? FOR UPDATE"
            }
        };
        let row = sqlx::query(sql)
            .bind(&record.id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| e.to_string())?
            .ok_or(CONFLICT)?;
        let field = |name: &str| row.try_get::<&str, _>(name).map_err(|e| e.to_string());
        if self.status == "uninstalling"
            || field("id")? != record.id
            || field("version")? != self.version
            || field("sha256")? != self.sha256
            || field("status")? != self.status
            || field("installed_at")? != record.installed_at
            || field("updated_at")? != self.updated_at
            || row
                .try_get::<bool, _>("enabled")
                .map_err(|e| e.to_string())?
                != record.enabled
            || serde_json::from_str::<serde_json::Value>(field("config")?)
                .map_err(|e| e.to_string())?
                != record.config
        {
            return Err(CONFLICT.into());
        }
        Ok(())
    }
}

type Entries = BTreeMap<String, Option<String>>;

#[derive(Debug, Default)]
pub(crate) struct MigrationKv {
    id: String,
    limits: PluginLimits,
    input: Quota,
    observed: Entries,
    listed: Option<BTreeSet<String>>,
    writes: Entries,
    pub failure: Option<String>,
}

impl MigrationKv {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            ..Default::default()
        }
    }

    // A listed key and its subsequently read value are one snapshot entry.
    fn check_snapshot(&self) -> Result<(), String> {
        let mut count = self.observed.len();
        let mut bytes = entry_bytes(&self.observed);
        if let Some(list) = &self.listed {
            for key in list {
                if !self.observed.contains_key(key) {
                    count += 1;
                    bytes += key.len();
                }
            }
        }
        if count > self.limits.migration_snapshot.count {
            return Err("kv_rows_exceeded".into());
        }
        if bytes > self.limits.migration_snapshot.bytes {
            return Err("kv_bytes_exceeded".into());
        }
        Ok(())
    }

    async fn observe(&mut self, store: &Store, key: &str) -> Result<(), String> {
        if !self.observed.contains_key(key) {
            let value = store
                .plugin_kv_get(&self.id, key)
                .await
                .map_err(|_| STORAGE)?;
            self.observed.insert(key.to_owned(), value);
            self.check_snapshot()?;
        }
        Ok(())
    }

    pub async fn get(&mut self, store: &Store, key: &str) -> Result<Option<String>, String> {
        if let Some(value) = self.writes.get(key) {
            return Ok(value.clone());
        }
        self.observe(store, key).await?;
        Ok(self.observed[key].clone())
    }

    pub async fn stage(
        &mut self,
        store: &Store,
        key: String,
        value: Option<String>,
    ) -> Result<(), String> {
        let bytes = key.len() + value.as_ref().map_or(0, String::len);
        if self.input.count >= self.limits.migration_input.count
            || bytes > self.limits.migration_input.bytes - self.input.bytes
        {
            return Err("kv_rate_limited".into());
        }
        self.input.count += 1;
        self.input.bytes += bytes;
        self.observe(store, &key).await?;
        if let Some(new) = &value {
            if key.len() > self.limits.kv_key {
                return Err("kv_key_too_large".into());
            }
            if new.len() > self.limits.kv_value
                && self.observed[&key]
                    .as_ref()
                    .is_none_or(|old| old.len() <= new.len())
            {
                return Err("kv_value_too_large".into());
            }
        }
        // Cumulative input bounds the overlay, including tombstones. Only the
        // final rows after deletes and upserts count toward persistent storage.
        self.writes.insert(key, value);
        Ok(())
    }

    pub async fn keys(&mut self, store: &Store) -> Result<BTreeSet<&str>, String> {
        if self.listed.is_none() {
            let keys = sqlx::query_scalar::<_, String>(KEYS)
                .bind(&self.id)
                .bind(self.limits.migration_snapshot.count as i64 + 1)
                .fetch_all(&store.pool)
                .await
                .map_err(|_| STORAGE)?;
            self.listed = Some(keys.into_iter().collect());
            self.check_snapshot()?;
        }
        let mut keys: BTreeSet<_> = self.listed.iter().flatten().map(String::as_str).collect();
        for (key, value) in &self.writes {
            if value.is_some() {
                keys.insert(key);
            } else {
                keys.remove(key.as_str());
            }
        }
        Ok(keys)
    }

    // MySQL's utf8mb4_bin may treat trailing ASCII spaces as padding. Every
    // write observes its key first. Include reads and listed names too, so
    // the overlay cannot commit if two spellings could refer to one row.
    fn check_mysql_keys(&self) -> Result<(), String> {
        let mut spellings = BTreeMap::new();
        for key in self.observed.keys().chain(self.listed.iter().flatten()) {
            if spellings
                .insert(key.trim_end_matches(' '), key)
                .is_some_and(|previous| previous != key)
            {
                return Err("plugin migration failed: ambiguous MySQL KV keys".into());
            }
        }
        Ok(())
    }

    pub async fn apply(
        &self,
        tx: &mut DatabaseTransaction<'_>,
        kind: DatabaseKind,
        id: &str,
    ) -> Result<(), String> {
        if self.id != id || self.failure.is_some() {
            return Err("plugin migration failed: invalid KV batch".into());
        }
        if kind == DatabaseKind::MySql {
            self.check_mysql_keys()?;
        }
        if let Some(expected) = &self.listed {
            let actual = sqlx::query_scalar::<_, String>(KEYS)
                .bind(id)
                .bind(self.limits.migration_snapshot.count as i64 + 1)
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| STORAGE)?;
            if actual.into_iter().collect::<BTreeSet<_>>() != *expected {
                return Err(KV_CONFLICT.into());
            }
        }
        for (key, expected) in &self.observed {
            let actual: Option<String> =
                sqlx::query_scalar("SELECT value FROM plugin_kv WHERE plugin_id = ? AND key = ?")
                    .bind(id)
                    .bind(key)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|_| STORAGE)?;
            if actual != *expected {
                return Err(KV_CONFLICT.into());
            }
        }
        apply_kv_writes_tx(tx, kind, id, &self.writes, &self.limits)
            .await
            .map_err(|error| format!("plugin migration failed: {error}"))
    }
}

fn entry_bytes(entries: &Entries) -> usize {
    entries
        .iter()
        .map(|(key, value)| key.len() + value.as_ref().map_or(0, String::len))
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ID: &str = "staged";

    async fn fixture() -> (tempfile::TempDir, Store, PluginRevision, PluginRecord) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&dir.path().join("staging.db"))
            .await
            .unwrap();
        let mut record = PluginRecord {
            id: ID.into(),
            name: ID.into(),
            version: "1.0.0".into(),
            enabled: true,
            status: "enabled".into(),
            manifest: serde_json::from_value(json!({"id": ID, "name": ID, "version": "1.0.0"}))
                .unwrap(),
            config: json!({}),
            wasm: Vec::new(),
            ui_bundle: json!({}),
            sha256: String::new(),
            installed_at: String::new(),
            updated_at: String::new(),
        };
        store.insert_plugin(&record, false).await.unwrap();
        store.plugin_kv_set(ID, "old", "initial").await.unwrap();
        let previous = PluginRevision::from(&record);
        record.version = "2.0.0".into();
        record.manifest.version = record.version.clone();
        (dir, store, previous, record)
    }

    #[tokio::test]
    async fn overlay_is_private_until_package_commit() {
        let (_dir, store, previous, record) = fixture().await;
        let mut kv = MigrationKv::new(ID);
        assert_eq!(
            kv.get(&store, "old").await.unwrap().as_deref(),
            Some("initial")
        );
        kv.stage(&store, "old".into(), None).await.unwrap();
        kv.stage(&store, "z".into(), Some("first".into()))
            .await
            .unwrap();
        kv.stage(&store, "z".into(), Some("last".into()))
            .await
            .unwrap();
        kv.stage(&store, "a".into(), Some("".into())).await.unwrap();
        assert_eq!(kv.get(&store, "old").await.unwrap(), None);
        assert_eq!(kv.get(&store, "z").await.unwrap().as_deref(), Some("last"));
        assert_eq!(kv.keys(&store).await.unwrap(), BTreeSet::from(["a", "z"]));
        assert_eq!(store.plugin_kv_keys(ID).await.unwrap(), ["old"]);
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "1.0.0");
        store
            .commit_plugin_install(&record, Some(&previous), Some(&kv))
            .await
            .unwrap();
        assert_eq!(store.plugin_kv_keys(ID).await.unwrap(), ["a", "z"]);
        assert_eq!(
            store.plugin_kv_get(ID, "z").await.unwrap().as_deref(),
            Some("last")
        );
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "2.0.0");
    }

    #[tokio::test]
    async fn stale_reads_writes_and_package_state_never_overwrite_concurrent_changes() {
        let (_dir, store, previous, record) = fixture().await;
        let mut read = MigrationKv::new(ID);
        read.get(&store, "old").await.unwrap();
        let mut write = MigrationKv::new(ID);
        write
            .stage(&store, "added".into(), Some("staged".into()))
            .await
            .unwrap();
        let mut list = MigrationKv::new(ID);
        list.keys(&store).await.unwrap();
        store.plugin_kv_set(ID, "old", "outside").await.unwrap();
        store.plugin_kv_set(ID, "added", "outside").await.unwrap();
        for kv in [&read, &write, &list] {
            assert_eq!(
                store
                    .commit_plugin_install(&record, Some(&previous), Some(kv))
                    .await
                    .unwrap_err(),
                KV_CONFLICT
            );
        }
        let mut delete = MigrationKv::new(ID);
        delete.stage(&store, "added".into(), None).await.unwrap();
        // Changing config alone, even with identical timestamps, invalidates this job.
        sqlx::query("UPDATE plugins SET config = ? WHERE id = ?")
            .bind(r#"{"changed":true}"#)
            .bind(ID)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(
            store
                .commit_plugin_install(&record, Some(&previous), Some(&delete))
                .await
                .unwrap_err(),
            CONFLICT
        );
        for key in ["old", "added"] {
            assert_eq!(
                store.plugin_kv_get(ID, key).await.unwrap().as_deref(),
                Some("outside")
            );
        }
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "1.0.0");
    }

    #[tokio::test]
    async fn mysql_key_check_includes_listed_names_reads_and_deletes() {
        let (_dir, store, _, _) = fixture().await;
        let mut kv = MigrationKv::new(ID);
        kv.keys(&store).await.unwrap();
        for key in ["old", "Old", "old\t", "old\u{a0}"] {
            kv.get(&store, key).await.unwrap();
        }
        kv.check_mysql_keys().unwrap();
        kv.stage(&store, "Old ".into(), None).await.unwrap();
        assert!(kv.check_mysql_keys().is_err());

        let mut kv = MigrationKv::new(ID);
        kv.stage(&store, "old  ".into(), None).await.unwrap();
        kv.check_mysql_keys().unwrap();
        kv.keys(&store).await.unwrap();
        assert!(kv.check_mysql_keys().is_err());
    }

    #[tokio::test]
    async fn full_store_can_swap_a_listed_key_without_losing_conflict_checks() {
        let (_dir, store, previous, record) = fixture().await;
        sqlx::query(
            "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 511)
             INSERT INTO plugin_kv (plugin_id, key, value) SELECT ?, 'k' || n, '' FROM seq",
        )
        .bind(ID)
        .execute(&store.pool)
        .await
        .unwrap();
        let mut kv = MigrationKv::new(ID);
        assert_eq!(kv.keys(&store).await.unwrap().len(), 512);
        kv.stage(&store, "old".into(), None).await.unwrap();
        kv.stage(&store, "new".into(), Some("updated".into()))
            .await
            .unwrap();
        let keys = kv.keys(&store).await.unwrap();
        assert_eq!(keys.len(), 512);
        assert!(!keys.contains("old"));
        assert!(keys.contains("new"));

        store.plugin_kv_set(ID, "old", "outside").await.unwrap();
        assert_eq!(
            store
                .commit_plugin_install(&record, Some(&previous), Some(&kv))
                .await
                .unwrap_err(),
            KV_CONFLICT
        );
        store.plugin_kv_set(ID, "old", "initial").await.unwrap();
        store
            .commit_plugin_install(&record, Some(&previous), Some(&kv))
            .await
            .unwrap();
        assert_eq!(store.plugin_kv_keys(ID).await.unwrap().len(), 512);
        assert_eq!(store.plugin_kv_get(ID, "old").await.unwrap(), None);
        assert_eq!(
            store.plugin_kv_get(ID, "new").await.unwrap().as_deref(),
            Some("updated")
        );
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "2.0.0");
    }

    #[tokio::test]
    async fn migration_limits_cover_repeated_edits_reads_and_final_capacity() {
        let (_dir, store, previous, record) = fixture().await;
        let mut kv = MigrationKv::new(ID);
        kv.limits.migration_input.count = 2;
        kv.stage(&store, "old".into(), None).await.unwrap();
        kv.stage(&store, "old".into(), None).await.unwrap();
        assert_eq!(
            kv.stage(&store, "old".into(), None).await.unwrap_err(),
            "kv_rate_limited"
        );
        let mut kv = MigrationKv::new(ID);
        kv.limits.migration_input.bytes = 3;
        kv.stage(&store, "old".into(), None).await.unwrap();
        assert_eq!(
            kv.stage(&store, "x".into(), None).await.unwrap_err(),
            "kv_rate_limited"
        );
        let mut kv = MigrationKv::new(ID);
        kv.limits.migration_snapshot.bytes = 9;
        assert_eq!(
            kv.get(&store, "old").await.unwrap_err(),
            "kv_bytes_exceeded"
        );
        let mut kv = MigrationKv::new(ID);
        kv.limits.migration_snapshot.count = 1;
        kv.keys(&store).await.unwrap();
        assert_eq!(
            kv.get(&store, "missing").await.unwrap_err(),
            "kv_rows_exceeded"
        );
        let mut kv = MigrationKv::new(ID);
        kv.limits.storage.count = 1;
        kv.stage(&store, "extra".into(), Some("new".into()))
            .await
            .unwrap();
        assert_eq!(
            store
                .commit_plugin_install(&record, Some(&previous), Some(&kv))
                .await
                .unwrap_err(),
            "plugin migration failed: kv_rows_exceeded"
        );
        // A tombstone and a set fit a one-row store, but the replacement
        // still has to fit the final byte quota.
        kv.limits.storage.bytes = 10;
        kv.stage(&store, "old".into(), None).await.unwrap();
        kv.stage(&store, "extra".into(), Some("larger".into()))
            .await
            .unwrap();
        assert_eq!(
            store
                .commit_plugin_install(&record, Some(&previous), Some(&kv))
                .await
                .unwrap_err(),
            "plugin migration failed: kv_bytes_exceeded"
        );
        assert_eq!(store.plugin_kv_keys(ID).await.unwrap(), ["old"]);
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "1.0.0");
    }

    #[tokio::test]
    async fn second_write_version_update_and_commit_errors_rollback_the_batch() {
        let (_dir, store, previous, record) = fixture().await;
        let mut kv = MigrationKv::new(ID);
        kv.stage(&store, "old".into(), None).await.unwrap();
        for key in ["a", "b"] {
            kv.stage(&store, key.into(), Some("new".into()))
                .await
                .unwrap();
        }
        // Keep trigger DDL on one connection so a stale schema cannot hide a trigger at DROP.
        let mut ddl = store.pool.raw().acquire().await.unwrap();
        sqlx::query("CREATE TABLE commit_check (id TEXT REFERENCES plugins(id) DEFERRABLE INITIALLY DEFERRED)")
            .execute(&mut *ddl).await.unwrap();
        for (name, trigger, expected) in [
            (
                "stop_second_write",
                "BEFORE INSERT ON plugin_kv WHEN NEW.key = 'b' BEGIN SELECT RAISE(ABORT, 'second write'); END",
                "plugin migration failed: kv_store_failed",
            ),
            (
                "stop_version_update",
                "BEFORE UPDATE ON plugins BEGIN SELECT RAISE(ABORT, 'version update'); END",
                "version update",
            ),
            (
                "stop_commit",
                "AFTER UPDATE ON plugins BEGIN INSERT INTO commit_check VALUES ('missing'); END",
                "FOREIGN KEY constraint failed",
            ),
        ] {
            sqlx::query(&format!("CREATE TRIGGER {name} {trigger}"))
                .execute(&mut *ddl)
                .await
                .unwrap();
            let error = store
                .commit_plugin_install(&record, Some(&previous), Some(&kv))
                .await
                .unwrap_err();
            assert!(
                error.ends_with(expected),
                "{name}: expected {expected:?}, got {error:?}"
            );
            assert_eq!(store.plugin_kv_keys(ID).await.unwrap(), ["old"]);
            assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "1.0.0");
            sqlx::query(&format!("DROP TRIGGER {name}"))
                .execute(&mut *ddl)
                .await
                .unwrap();
        }
        store
            .commit_plugin_install(&record, Some(&previous), Some(&kv))
            .await
            .unwrap();
        assert_eq!(store.plugin_kv_keys(ID).await.unwrap(), ["a", "b"]);
        assert_eq!(store.plugin(ID).await.unwrap().unwrap().version, "2.0.0");
    }
}
