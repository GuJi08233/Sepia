//! Buffer the KV effects of an enabled upgrade until the validated package
//! commits. Use the same bounded read set and write set as deferred migrations.
use super::{Invocation, Manifest, kv_value};
use crate::{
    Store,
    database::{DatabaseKind, DatabaseTransaction},
    store::{PluginOwner, PluginRevision},
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

impl Invocation<'_> {
    pub(crate) async fn stage_migration(
        mut self,
        state: &crate::server::AppState,
        http: &reqwest::Client,
        previous: &PluginRevision,
    ) -> Result<Box<MigrationWrites>, String> {
        // The candidate runs against the old package's data until the
        // conditional installation transaction commits.
        self.owner.generation = previous.generation;
        self.owner.version.clone_from(&previous.version);
        self.owner.sha256.clone_from(&previous.sha256);
        let (_, writes) = self
            .invoke_guest(
                &state.store,
                &state.keys,
                http,
                json!({"from_version": previous.version}),
                None,
                None,
                None,
                Some(Box::new(MigrationWrites {
                    live: true,
                    ..Default::default()
                })),
            )
            .await?;
        writes.ok_or_else(|| "missing migration writes".into())
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MigrationError {
    #[error("plugin KV changed during migration")]
    Conflict,
    #[error("plugin migration write did not persist")]
    WriteMismatch,
    #[error("plugin migration storage failure: {0}")]
    Storage(#[from] sqlx::Error),
}

type Entries = BTreeMap<String, Option<String>>;
const MAX_ENTRIES: usize = 512;
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct MigrationWrites {
    live: bool,
    reads: Entries,
    keys: Option<BTreeSet<String>>,
    writes: Entries,
    calls: usize,
    input_bytes: usize,
    pub(super) failed: bool,
}

fn bytes(entries: &Entries) -> usize {
    entries
        .iter()
        .map(|(k, v)| k.len() + v.as_ref().map_or(0, String::len))
        .sum()
}

impl MigrationWrites {
    pub(super) async fn dispatch(
        &mut self,
        store: &Store,
        owner: &PluginOwner,
        manifest: &Manifest,
        capability: &str,
        payload: Value,
    ) -> Result<Value, String> {
        if self.failed || self.calls >= 1024 {
            return Err("migration limit exceeded".into());
        }
        self.calls += 1;
        self.input_bytes += payload.to_string().len();
        if self.input_bytes > 2 * MAX_BYTES {
            return Err("migration limit exceeded".into());
        }
        if !manifest.has_permission("kv") {
            return Err("capability unavailable during migration".into());
        }
        let key = payload
            .get("key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        match capability {
            "kv.get" => {
                if let Some(value) = self.writes.get(&key).or_else(|| self.reads.get(&key)) {
                    return Ok(json!({"value": value}));
                }
                let mut tx = owner.lock(store).await?;
                let value = owner.data(&mut tx).kv_get(&key).await?;
                tx.commit().await.map_err(|e| e.to_string())?;
                let result = json!({"value": value});
                self.reads.insert(key, value);
                self.check_reads()?;
                Ok(result)
            }
            "kv.keys" => {
                if self.keys.is_none() {
                    // Live upgrades could already enumerate more than 512 keys.
                    // Stream under the byte budget. The host also bounds the JSON response.
                    let mut keys = BTreeSet::new();
                    let mut size = bytes(&self.reads);
                    let mut tx = owner.lock(store).await?;
                    let mut rows = sqlx::query_scalar::<_, String>(
                        "SELECT key FROM plugin_kv WHERE plugin_id = ? ORDER BY key",
                    )
                    .bind(&owner.id)
                    .fetch(&mut tx);
                    while let Some(key) = rows.try_next().await.map_err(|e| e.to_string())? {
                        size += key.len();
                        if (!self.live && keys.len() >= MAX_ENTRIES) || size > MAX_BYTES {
                            return Err("migration read limit exceeded".into());
                        }
                        keys.insert(key);
                    }
                    drop(rows);
                    tx.commit().await.map_err(|e| e.to_string())?;
                    self.keys = Some(keys);
                }
                let mut keys = self.keys.clone().unwrap_or_default();
                for (key, value) in &self.writes {
                    if value.is_some() {
                        keys.insert(key.clone());
                    } else {
                        keys.remove(key);
                    }
                }
                Ok(json!({"keys": keys}))
            }
            "kv.set" | "kv.delete" => {
                self.writes
                    .insert(key, (capability == "kv.set").then(|| kv_value(&payload)));
                if self.writes.len() > MAX_ENTRIES || bytes(&self.writes) > MAX_BYTES {
                    return Err("migration write limit exceeded".into());
                }
                Ok(json!({}))
            }
            _ => Err("capability unavailable during migration".into()),
        }
    }

    fn check_reads(&self) -> Result<(), String> {
        let keys = self.keys.as_ref();
        if self.reads.len() > MAX_ENTRIES
            || bytes(&self.reads) + keys.into_iter().flatten().map(String::len).sum::<usize>()
                > MAX_BYTES
        {
            return Err("migration read limit exceeded".into());
        }
        Ok(())
    }

    pub(crate) async fn apply(
        &self,
        tx: &mut DatabaseTransaction<'_>,
        kind: DatabaseKind,
        id: &str,
    ) -> Result<(), MigrationError> {
        let lock = if kind == DatabaseKind::Sqlite {
            ""
        } else {
            " FOR UPDATE"
        };
        if let Some(expected) = &self.keys {
            // Keys are unique per plugin. Check membership and count, including
            // any additions beyond the last key the guest saw.
            let sql = format!("SELECT key FROM plugin_kv WHERE plugin_id = ? ORDER BY key{lock}");
            let mut rows = sqlx::query_scalar::<_, String>(&sql)
                .bind(id)
                .fetch(&mut *tx);
            let mut count = 0;
            while let Some(key) = rows.try_next().await? {
                if !expected.contains(&key) {
                    return Err(MigrationError::Conflict);
                }
                count += 1;
            }
            if count != expected.len() {
                return Err(MigrationError::Conflict);
            }
        }
        let sql = format!("SELECT value FROM plugin_kv WHERE plugin_id = ? AND key = ?{lock}");
        if !entries_match(tx, &sql, id, &self.reads).await? {
            return Err(MigrationError::Conflict);
        }
        for (key, value) in &self.writes {
            if let Some(value) = value {
                sqlx::query("INSERT INTO plugin_kv (plugin_id, key, value) VALUES (?, ?, ?) ON CONFLICT(plugin_id, key) DO UPDATE SET value = excluded.value")
                    .bind(id).bind(key).bind(value).execute(&mut *tx).await?;
            } else {
                sqlx::query("DELETE FROM plugin_kv WHERE plugin_id = ? AND key = ?")
                    .bind(id)
                    .bind(key)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        // A trigger can silently skip a write or change an earlier key. Check
        // the final values, allowing identical upserts and absent deletes.
        if !entries_match(tx, &sql, id, &self.writes).await? {
            return Err(MigrationError::WriteMismatch);
        }
        Ok(())
    }
}

async fn entries_match(
    tx: &mut DatabaseTransaction<'_>,
    sql: &str,
    id: &str,
    entries: &Entries,
) -> Result<bool, sqlx::Error> {
    for (key, expected) in entries {
        let current: Option<String> = sqlx::query_scalar(sql)
            .bind(id)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await?;
        if current != *expected {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::{
        CallRef,
        runtime_tests::{fixture, record},
    };

    #[tokio::test]
    async fn live_migration_checks_the_entire_key_set_beyond_512() {
        let (_dir, state) = fixture().await;
        let store = &state.store;
        let mut plugin = record("live", 0, true);
        plugin.manifest.permissions.push("kv".into());
        store.insert_plugin(&plugin, false).await.unwrap();
        sqlx::query(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<512)
             INSERT INTO plugin_kv (plugin_id, key, value) SELECT 'live', 'k' || i, '' FROM n",
        )
        .execute(&store.pool)
        .await
        .unwrap();
        store.plugin_kv_set("live", "z1", "").await.unwrap();
        let owner = CallRef::from(&plugin).owner("plugin.migrate");
        let list = async |writes: &mut MigrationWrites| {
            writes
                .dispatch(store, &owner, &plugin.manifest, "kv.keys", json!({}))
                .await
        };
        assert!(list(&mut MigrationWrites::default()).await.is_err());
        let mut live = MigrationWrites {
            live: true,
            ..Default::default()
        };
        assert_eq!(list(&mut live).await.unwrap()["keys"][512], "z1");
        let mut tx = store.pool.begin().await.unwrap();
        live.apply(&mut tx, store.pool.kind(), "live")
            .await
            .unwrap();
        tx.commit().await.unwrap();
        store.plugin_kv_set("live", "z2", "").await.unwrap();
        let mut tx = store.pool.begin().await.unwrap();
        assert!(matches!(
            live.apply(&mut tx, store.pool.kind(), "live").await,
            Err(MigrationError::Conflict)
        ));
    }

    #[tokio::test]
    async fn migration_reads_its_writes_and_rechecks_storage() {
        let (_dir, state) = fixture().await;
        let store = &state.store;
        let mut live = record("live", 0, true);
        live.manifest.permissions.push("kv".into());
        store.insert_plugin(&live, false).await.unwrap();
        store.plugin_kv_set("live", "old", "before").await.unwrap();
        let owner = CallRef::from(&live).owner("plugin.migrate");
        let mut staged = MigrationWrites::default();
        for (op, payload, expected) in [
            ("kv.get", json!({"key":"old"}), json!({"value":"before"})),
            ("kv.set", json!({"key":"new","value":7}), json!({})),
            ("kv.delete", json!({"key":"old"}), json!({})),
            ("kv.keys", json!({}), json!({"keys":["new"]})),
            ("kv.get", json!({"key":"old"}), json!({"value":null})),
            ("kv.get", json!({"key":"new"}), json!({"value":"7"})),
        ] {
            assert_eq!(
                staged
                    .dispatch(store, &owner, &live.manifest, op, payload)
                    .await
                    .unwrap(),
                expected
            );
        }
        assert_eq!(store.plugin_kv_keys("live").await.unwrap(), ["old"]);
        store.plugin_kv_set("live", "old", "edited").await.unwrap();
        let mut tx = store.pool.begin().await.unwrap();
        assert!(matches!(
            staged.apply(&mut tx, store.pool.kind(), "live").await,
            Err(MigrationError::Conflict)
        ));
        tx.rollback().await.unwrap();
    }
}
