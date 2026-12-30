//! Read-only checks for MySQL upgrades. DDL can commit before SQLx records
//! success, so a matching object name is never evidence that replay is safe.

use super::DatabaseKind;
use sqlx::Row;
use sqlx_core::any::AnyConnection;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

pub(crate) fn failure(version: i64, last: i64, stage: &str) -> String {
    format!(
        "MySQL migration {version} ({stage}, last successful {last}). Stop and compare schema and migration history. Restore a pre-upgrade backup in isolation before retrying. Do not edit migration records."
    )
}

/// Startup sanitizes all connection errors. Rebuild only the bounded migration
/// diagnostic, never pass driver text or an arbitrary suffix through.
pub(super) fn diagnostic(message: &str) -> Option<String> {
    static PATTERN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^MySQL migration ([0-9]+) \((dirty|checksum|history|preflight|grants|DDL), last successful ([0-9]+)\)\.").unwrap()
    });
    let parts = PATTERN.captures(message)?;
    Some(failure(
        parts[1].parse().ok()?,
        parts[3].parse().ok()?,
        &parts[2],
    ))
}

// Only the first two sources can cover every table in this database. Keep
// the exact table name on every table grant, including ALL PRIVILEGES.
#[derive(Default)]
struct Grants(HashMap<String, HashSet<String>>);

impl Grants {
    async fn load(connection: &mut AnyConnection) -> Result<Self, sqlx::Error> {
        let rows = sqlx::query(
            "SELECT privilege_type, '' AS grant_table FROM information_schema.user_privileges
               WHERE grantee = CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', 1)), '@', QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)))
             UNION ALL
             SELECT privilege_type, '' FROM information_schema.schema_privileges
               WHERE table_schema = DATABASE() AND grantee = CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', 1)), '@', QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)))
             UNION ALL
             SELECT privilege_type, table_name FROM information_schema.table_privileges
               WHERE table_schema = DATABASE() AND grantee = CONCAT(QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', 1)), '@', QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)))",
        ).fetch_all(connection).await?;
        let mut grants = Self::default();
        for row in rows {
            let row = crate::database::normalize_row(row, DatabaseKind::MySql)?;
            grants
                .0
                .entry(row.try_get(1)?)
                .or_default()
                .insert(row.try_get::<String, _>(0)?.to_ascii_uppercase());
        }
        Ok(grants)
    }

    fn allows(&self, table: &str, privilege: &str) -> bool {
        ["", table].iter().any(|scope| {
            self.0.get(*scope).is_some_and(|set| {
                set.contains(privilege) || set.contains("ALL") || set.contains("ALL PRIVILEGES")
            })
        })
    }
}

const RUNTIME_PRIVILEGES: [&str; 4] = ["SELECT", "INSERT", "UPDATE", "DELETE"];

pub(super) async fn check_privileges(
    connection: &mut AnyConnection,
    app_tables: usize,
) -> Result<(), String> {
    let grants = Grants::load(connection)
        .await
        .map_err(|_| "database privilege metadata could not be read")?;
    let mut missing = Vec::new();
    if !grants.allows("_sqlx_migrations", "CREATE") {
        missing.push("CREATE");
    }
    if app_tables > 0 {
        let tables = super::fetch_tables(connection, DatabaseKind::MySql).await?;
        for privilege in RUNTIME_PRIVILEGES {
            if tables.iter().any(|table| !grants.allows(table, privilege)) {
                missing.push(privilege);
            }
        }
    }
    if !missing.is_empty() {
        return Err(format!(
            "database account lacks required privileges: {}",
            missing.join(", ")
        ));
    }
    Ok(())
}

// CREATE TABLE and foreign key targets come from the embedded migrations.
// List changes to individual objects explicitly, including 0003's second ADD.
enum Change {
    Add(&'static str),
    Modify,
    Index(&'static str),
    DropIndex(&'static str),
    Data(&'static str),
}

const CHANGES: &[(i64, &str, Change)] = {
    use Change::*;
    &[
        (2, "sepia_write_lock", Data("INSERT")),
        (3, "client_keys", Add("client_key_nonce")),
        (3, "client_keys", Add("client_key_ciphertext")),
        (5, "requests", Add("priced")),
        (7, "routes", Data("UPDATE")),
        (7, "routes", Data("SELECT")),
        (11, "workspace_settings", Data("INSERT")),
        (11, "provider_monitor", Data("SELECT")),
        (13, "requests", Add("privacy")),
        (14, "requests", Add("reasoning_effort")),
        (15, "requests", Index("requests_window")),
        (15, "requests", DropIndex("requests_created")),
        (15, "requests", Index("requests_status_created")),
        (15, "attempts", Index("attempts_serving")),
        (15, "usage_hourly", Index("usage_hourly_hour")),
        (17, "requests", Add("origin_site")),
        (17, "site_replication", Add("backfill_through")),
        (17, "site_replication", Add("backfill_count")),
        (18, "client_keys", Add("deleting_at")),
        (18, "providers", Add("deleting_at")),
        (18, "requests", Index("requests_client_key")),
        (18, "attempts", Index("attempts_provider")),
        (19, "requests", Add("backfill_hold")),
        (19, "requests", Index("requests_backfill_hold")),
        (19, "usage_hourly", Modify),
        (19, "usage_hourly_dirty", Modify),
    ]
};

#[derive(Default)]
struct Objects {
    columns: HashSet<(String, String)>,
    indexes: HashSet<(String, String)>,
    views: HashSet<String>,
}

impl Objects {
    async fn load(connection: &mut AnyConnection) -> Result<Self, sqlx::Error> {
        // Views share the CREATE TABLE namespace. Read the catalog once for
        // the entire pending range, before any implicitly committing DDL.
        let rows = sqlx::query(
            "SELECT table_name, column_name AS object_name, 'column' AS object_kind
               FROM information_schema.columns WHERE table_schema = DATABASE()
             UNION ALL
             SELECT DISTINCT table_name, index_name, 'index'
               FROM information_schema.statistics WHERE table_schema = DATABASE()
             UNION ALL
             SELECT table_name, '', 'view' FROM information_schema.tables
               WHERE table_schema = DATABASE() AND table_type = 'VIEW'",
        )
        .fetch_all(connection)
        .await?;
        let mut objects = Self::default();
        for row in rows {
            let row = crate::database::normalize_row(row, DatabaseKind::MySql)?;
            let table = row.try_get::<String, _>(0)?;
            let name = row.try_get::<String, _>(1)?.to_ascii_lowercase();
            match row.try_get::<String, _>(2)?.as_str() {
                "column" => {
                    objects.columns.insert((table, name));
                }
                "index" => {
                    objects.indexes.insert((table, name));
                }
                _ => {
                    objects.views.insert(table);
                }
            }
        }
        Ok(objects)
    }
}

fn check_pending(
    last: i64,
    tables: &[String],
    grants: &Grants,
    objects: &Objects,
) -> Result<(), String> {
    static REFERENCES: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"(?i)\bREFERENCES\s+[`]?([a-z_][a-z0-9_]*)").unwrap());
    if ["CREATE", "SELECT", "INSERT", "UPDATE"]
        .iter()
        .any(|p| !grants.allows("_sqlx_migrations", p))
    {
        return Err(failure(last + 1, last, "grants"));
    }
    if objects.views.contains("_sqlx_migrations") {
        return Err(failure(last + 1, last, "preflight"));
    }
    let mut available: HashSet<String> = tables.iter().cloned().collect();
    for migration in crate::MYSQL_MIGRATIONS.iter().filter(|m| m.version > last) {
        let version = migration.version;
        let require = |table: &str, privilege: &str| {
            grants
                .allows(table, privilege)
                .then_some(())
                .ok_or_else(|| failure(version, last, "grants"))
        };
        for capture in super::CREATE_TABLE.captures_iter(&migration.sql) {
            let table = &capture[1];
            require(table, "CREATE")?;
            // The live inventory cannot yet see this table. Check its runtime
            // grants here, before even the first pending DDL can commit.
            for privilege in RUNTIME_PRIVILEGES {
                require(table, privilege)?;
            }
            if objects.views.contains(table) || !available.insert(table.to_owned()) {
                return Err(failure(version, last, "preflight"));
            }
        }
        for capture in REFERENCES.captures_iter(&migration.sql) {
            require(&capture[1], "REFERENCES")?;
            if !available.contains(&capture[1]) {
                return Err(failure(version, last, "preflight"));
            }
        }
        for &(v, table, ref change) in CHANGES {
            if v != version {
                continue;
            }
            if !available.contains(table) {
                return Err(failure(version, last, "preflight"));
            }
            let key = |name: &str| (table.to_owned(), name.to_owned());
            let conflict = match change {
                Change::Add(_) | Change::Modify => {
                    // MySQL also requires CREATE and INSERT for ALTER TABLE.
                    for privilege in ["ALTER", "CREATE", "INSERT"] {
                        require(table, privilege)?;
                    }
                    matches!(change, Change::Add(name) if objects.columns.contains(&key(name)))
                }
                Change::Index(name) => {
                    require(table, "INDEX")?;
                    objects.indexes.contains(&key(name))
                }
                Change::DropIndex(name) => {
                    require(table, "INDEX")?;
                    // The initial schema itself supplies requests_created.
                    last > 0 && !objects.indexes.contains(&key(name))
                }
                Change::Data(privilege) => {
                    require(table, privilege)?;
                    false
                }
            };
            if conflict {
                return Err(failure(version, last, "preflight"));
            }
        }
    }
    Ok(())
}

// 0015 replaces requests_created before it builds attempts_serving. Check
// every index input on existing tables first. 0005 supplies priced on older
// schemas and 0015 itself creates usage_hourly.
const BEFORE_15: &str = "
SELECT CASE WHEN
  (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND (
    (table_name = 'requests' AND (
      (column_name IN ('created_at','status') AND data_type = 'varchar' AND character_maximum_length = 64) OR
      (column_name IN ('route','model') AND data_type = 'varchar' AND character_maximum_length = 255) OR
      (column_name IN ('client_key_id','priced','input_tokens','output_tokens','cost_micros','latency_ms',
                       'first_byte_ms','cached_tokens','reasoning_tokens','cache_write_tokens') AND data_type = 'bigint')
    )) OR
    (table_name = 'attempts' AND (
      (column_name IN ('request_id','model') AND data_type = 'varchar' AND character_maximum_length = 255) OR
      (column_name = 'status' AND data_type = 'varchar' AND character_maximum_length = 64) OR
      (column_name = 'provider_id' AND data_type = 'bigint')
    ))
  )) = CASE WHEN ? < 5 THEN 17 ELSE 18 END
THEN 1 ELSE 0 END";

const BEFORE_18: &str = "
SELECT CASE WHEN
  (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND (
    (table_name IN ('client_keys','providers') AND column_name = 'id' AND data_type = 'bigint') OR
    (table_name = 'requests' AND column_name = 'id' AND data_type = 'varchar' AND character_maximum_length = 255) OR
    (table_name = 'requests' AND column_name = 'client_key_id' AND data_type = 'bigint') OR
    (table_name = 'attempts' AND column_name IN ('provider_id','id') AND data_type = 'bigint')
  )) = 6
THEN 1 ELSE 0 END";

// When starting from 0018, require its complete result before continuing.
const AFTER_18: &str = "
SELECT CASE WHEN
  (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE()
    AND table_name IN ('client_keys','providers') AND column_name = 'deleting_at'
    AND data_type = 'text' AND is_nullable = 'YES' AND column_default IS NULL) = 2
  AND (SELECT COUNT(*) FROM (
    SELECT table_name, index_name, GROUP_CONCAT(column_name ORDER BY seq_in_index) AS cols
    FROM information_schema.statistics WHERE table_schema = DATABASE()
      AND non_unique = 1 AND sub_part IS NULL AND (
        (table_name = 'requests' AND index_name = 'requests_client_key') OR
        (table_name = 'attempts' AND index_name = 'attempts_provider'))
    GROUP BY table_name, index_name
  ) AS indexes_18 WHERE (table_name = 'requests' AND cols = 'client_key_id,id')
                    OR (table_name = 'attempts' AND cols = 'provider_id,id')) = 2
THEN 1 ELSE 0 END";

// 0015 creates the two VARCHAR(16) keys. Before 0015 the tables should
// still be absent. 0019 widens both after adding the column and index.
const BEFORE_19: &str = "
SELECT CASE WHEN
  EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE()
    AND table_name = 'requests' AND column_name = 'created_at'
    AND data_type = 'varchar' AND character_maximum_length = 64)
  AND (? < 15 OR
    (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE()
      AND table_name IN ('usage_hourly','usage_hourly_dirty') AND column_name = 'hour'
      AND data_type = 'varchar' AND character_maximum_length = 16
      AND is_nullable = 'NO' AND column_default IS NULL) = 2
  )
THEN 1 ELSE 0 END";

pub(super) async fn preflight(
    connection: &mut AnyConnection,
    last: i64,
    tables: &[String],
) -> Result<(), String> {
    if !crate::MYSQL_MIGRATIONS.iter().any(|m| m.version > last) {
        return Ok(());
    }
    let grants = Grants::load(connection)
        .await
        .map_err(|_| failure(last + 1, last, "grants"))?;
    let objects = Objects::load(connection)
        .await
        .map_err(|_| failure(last + 1, last, "preflight"))?;
    check_pending(last, tables, &grants, &objects)?;
    if last == 0 || last >= 19 {
        return Ok(());
    }
    if last < 15
        && !matches!(
            sqlx::query_scalar::<_, i64>(BEFORE_15)
                .bind(last)
                .fetch_one(&mut *connection)
                .await,
            Ok(1)
        )
    {
        return Err(failure(15, last, "preflight"));
    }
    let check = if last == 18 { AFTER_18 } else { BEFORE_18 };
    if !matches!(
        sqlx::query_scalar::<_, i64>(check)
            .fetch_one(&mut *connection)
            .await,
        Ok(1)
    ) {
        return Err(failure(18, last, "preflight"));
    }
    if !matches!(
        sqlx::query_scalar::<_, i64>(BEFORE_19)
            .bind(last)
            .fetch_one(connection)
            .await,
        Ok(1)
    ) {
        return Err(failure(19, last, "preflight"));
    }
    Ok(())
}

#[test]
fn pending_changes_require_each_table_grant_only_until_applied() {
    let tables = [
        "client_keys",
        "providers",
        "requests",
        "attempts",
        "usage_hourly",
        "usage_hourly_dirty",
    ]
    .map(String::from);
    let objects = Objects::default();
    let mut grants = Grants::default();
    grants.0.insert(
        String::new(),
        ["CREATE", "SELECT", "INSERT", "UPDATE", "DELETE"]
            .map(String::from)
            .into(),
    );
    assert!(check_pending(19, &tables, &grants, &objects).is_ok());
    for table in &tables {
        grants
            .0
            .insert(table.clone(), HashSet::from(["ALL".to_string()]));
    }
    for (table, version) in [
        ("providers", 18),
        ("attempts", 18),
        ("usage_hourly_dirty", 19),
    ] {
        let grant = grants.0.remove(table).unwrap();
        assert_eq!(
            check_pending(17, &tables, &grants, &objects),
            Err(failure(version, 17, "grants"))
        );
        grants.0.insert(table.to_owned(), grant);
    }
    assert!(check_pending(17, &tables, &grants, &objects).is_ok());
}

#[test]
fn existing_table_grants_do_not_cover_new_tables() {
    let tables = ["_sqlx_migrations", "requests"].map(String::from);
    let mut grants = Grants::default();
    for table in &tables {
        grants
            .0
            .insert(table.clone(), HashSet::from(["ALL".into()]));
    }
    for missing in RUNTIME_PRIVILEGES {
        grants.0.remove("request_clear_job");
        grants.0.insert(
            String::new(),
            std::iter::once("CREATE")
                .chain(RUNTIME_PRIVILEGES)
                .filter(|p| *p != missing)
                .map(String::from)
                .collect(),
        );
        assert_eq!(
            check_pending(19, &tables, &grants, &Objects::default()),
            Err(failure(20, 19, "grants"))
        );
        grants
            .0
            .insert("request_clear_job".into(), HashSet::from([missing.into()]));
        assert!(check_pending(19, &tables, &grants, &Objects::default()).is_ok());
    }
}

#[test]
fn recovery_messages_never_forward_driver_details() {
    for stage in ["dirty", "checksum", "history", "preflight", "grants", "DDL"] {
        let message = failure(19, 18, stage);
        assert_eq!(
            super::sanitize_error(&format!("{message} extra details")),
            message
        );
        assert!(message.contains("last successful 18"));
    }
    assert!(diagnostic("MySQL migration 19 (unexpected, last successful 18).").is_none());
}
