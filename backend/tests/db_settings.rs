//! Deterministic tests for the persisted database selection and read-only
//! switch preflight. Remote servers are not required: every invariant here is
//! exercised against throwaway SQLite files and one unreachable local port.

use std::path::{Path, PathBuf};

use sepia_gateway::{
    KeyStore, MIGRATIONS,
    database::DatabaseKind,
    db_settings::{
        DatabaseConfig, TransitionPhase, TransitionStatus, begin_transition, config_path,
        effective_config, load_config, preflight, read_transition, reset_config, resolve_url,
        restore_config, save_config, sqlite_config, sqlite_path, target_id, test_connection,
        transition_path, update_transition, validate_config, verify_existing_keystore,
        write_private_file,
    },
};
use sqlx::{Connection, SqliteConnection};

const SECRET_PASSWORD: &str = "hunter2-test-secret";
const MASTER_KEY_CHECK: &str = "sepia-key-check-v1";
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn sqlite(name: &str) -> DatabaseConfig {
    sqlite_config(name).unwrap()
}

async fn sqlite_url(directory: &Path, name: &str) -> String {
    resolve_url(&sqlite(name), directory).unwrap()
}

/// Creates a fully migrated SQLite database with no business rows. When
/// `marker` is provided the keystore continuity marker is written exactly as
/// the gateway would, without creating an administrator.
async fn migrated_fixture(directory: &Path, name: &str, marker: Option<&KeyStore>) -> PathBuf {
    let url = sqlite_url(directory, name).await;
    let mut connection = SqliteConnection::connect(&url).await.unwrap();
    MIGRATIONS.run(&mut connection).await.unwrap();
    if let Some(keys) = marker {
        let (nonce, ciphertext) = keys.encrypt(MASTER_KEY_CHECK).unwrap();
        sqlx::query("INSERT INTO keystore_metadata (id, nonce, ciphertext) VALUES (1, ?, ?)")
            .bind(nonce)
            .bind(ciphertext)
            .execute(&mut connection)
            .await
            .unwrap();
    }
    connection.close().await.unwrap();
    directory.join(name)
}

fn contents(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

fn temp_files(directory: &Path) -> Vec<String> {
    std::fs::read_dir(directory)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".tmp"))
        .collect()
}

#[test]
fn ui_sqlite_validation_accepts_only_plain_filenames() {
    assert!(validate_config(&DatabaseKind::Sqlite, "sqlite://sepia.db").is_ok());
    assert!(validate_config(&DatabaseKind::Sqlite, "sqlite://sepia-v1.2_db.db").is_ok());
    assert_eq!(sqlite("sepia.db").url, "sqlite://sepia.db");

    let directory = tempfile::tempdir().unwrap();
    for url in [
        "sqlite:///absolute.db",
        "sqlite://../escape.db",
        "sqlite://nested/escape.db",
        "sqlite://nested\\escape.db",
        "sqlite://C:/escape.db",
        "sqlite://C:escape.db",
        "sqlite://%2e%2e%2fescape.db",
        "sqlite://sepia%2edb",
        "sqlite://..",
        "sqlite://.",
        "sqlite://",
        "sqlite://sepia.db?mode=ro",
        "sqlite://sepia.db#fragment",
        "sqlite://sepia db.db",
        "sqlite://CON.db",
    ] {
        assert!(
            validate_config(&DatabaseKind::Sqlite, url).is_err(),
            "accepted unsafe SQLite URL {url}"
        );
    }
    // Validation never touches the filesystem.
    assert!(!directory.path().join("absolute.db").exists());
}

#[test]
fn resolve_url_preserves_environment_absolute_sqlite() {
    let directory = tempfile::tempdir().unwrap();
    let absolute = directory.path().join("outside-data.db");
    let slash = absolute.to_string_lossy().replace('\\', "/");
    let url = format!("sqlite:///{}", slash.trim_start_matches('/'));
    let config = DatabaseConfig {
        kind: DatabaseKind::Sqlite,
        url: url.clone(),
    };
    // The UI gate rejects it, but the environment/startup path must resolve it.
    assert!(validate_config(&DatabaseKind::Sqlite, &url).is_err());
    let resolved = resolve_url(&config, directory.path()).unwrap();
    assert!(resolved.contains("outside-data.db"), "{resolved}");
    assert!(resolved.ends_with("?mode=rwc"), "{resolved}");
    assert_eq!(
        sqlite_path(&url).unwrap().file_name().unwrap(),
        "outside-data.db"
    );

    let relative = resolve_url(&sqlite("sepia.db"), directory.path()).unwrap();
    assert!(relative.contains("sepia.db"), "{relative}");
    assert!(relative.starts_with("sqlite:"), "{relative}");
}

#[test]
fn config_roundtrip_is_atomic_and_private() {
    let directory = tempfile::tempdir().unwrap();
    let first = sqlite("first.db");
    save_config(directory.path(), &first).unwrap();
    assert_eq!(load_config(directory.path()).unwrap(), Some(first.clone()));

    let remote = DatabaseConfig {
        kind: DatabaseKind::MySql,
        url: format!("mysql://user:{SECRET_PASSWORD}@example.test/sepia"),
    };
    save_config(directory.path(), &remote).unwrap();
    let loaded = load_config(directory.path()).unwrap().unwrap();
    assert_eq!(loaded, remote);
    assert!(!format!("{loaded:?}").contains(SECRET_PASSWORD));
    assert!(format!("{loaded:?}").contains("<redacted>"));

    let raw = std::fs::read_to_string(config_path(directory.path())).unwrap();
    assert!(
        raw.contains(SECRET_PASSWORD),
        "persisted file keeps the URL"
    );
    assert!(temp_files(directory.path()).is_empty());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(config_path(directory.path()))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "config file must be 0600");
    }
    #[cfg(windows)]
    assert_restricted_windows_acl(&config_path(directory.path()));
}

#[test]
fn restore_config_accepts_an_effective_absolute_sqlite_url() {
    let directory = tempfile::tempdir().unwrap();
    let absolute = directory.path().join("restored.db");
    let slash = absolute.to_string_lossy().replace('\\', "/");
    let config = DatabaseConfig {
        kind: DatabaseKind::Sqlite,
        url: format!("sqlite:///{}", slash.trim_start_matches('/')),
    };
    assert!(save_config(directory.path(), &config).is_err());
    restore_config(directory.path(), &config).unwrap();
    assert_eq!(load_config(directory.path()).unwrap(), Some(config));
    assert!(
        resolve_url(&sqlite("restored.db"), directory.path())
            .unwrap()
            .contains("restored.db")
    );
}

#[test]
fn effective_config_prefers_the_saved_selection() {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    assert_eq!(
        effective_config(directory.path()).unwrap(),
        (sqlite("sepia.db"), "default")
    );
    let saved = sqlite("selected.db");
    save_config(directory.path(), &saved).unwrap();
    assert_eq!(
        effective_config(directory.path()).unwrap(),
        (saved, "configured")
    );
}

#[test]
fn blank_database_url_environment_resolves_the_default_sqlite_config() {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let original = std::env::var_os("SEPIA_DATABASE_URL");
    for value in [None, Some(""), Some("   ")] {
        // SAFETY: this integration test binary only reads the variable through
        // `effective_config`, and blank values resolve identically to missing.
        unsafe {
            match value {
                Some(value) => std::env::set_var("SEPIA_DATABASE_URL", value),
                None => std::env::remove_var("SEPIA_DATABASE_URL"),
            }
        }
        let (config, source) = effective_config(directory.path()).unwrap();
        assert_eq!(config, sqlite("sepia.db"), "value {value:?}");
        assert_eq!(source, "default", "value {value:?}");
    }
    // SAFETY: restores the single environment variable mutated above.
    unsafe {
        match original {
            Some(value) => std::env::set_var("SEPIA_DATABASE_URL", value),
            None => std::env::remove_var("SEPIA_DATABASE_URL"),
        }
    }
}

#[test]
fn private_file_writes_atomically_with_restricted_permissions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bootstrap-token");
    write_private_file(&path, b"first-token").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"first-token");
    write_private_file(&path, b"second-token").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"second-token");
    assert!(temp_files(directory.path()).is_empty());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    #[cfg(windows)]
    assert_restricted_windows_acl(&path);
}

#[cfg(unix)]
#[test]
fn private_file_creates_private_nested_directories() {
    use std::os::unix::fs::MetadataExt;

    let directory = tempfile::tempdir().unwrap();
    let outer = directory.path().join("outer");
    let inner = outer.join("inner");
    let path = inner.join("settings.json");
    write_private_file(&path, b"{}").unwrap();
    assert!(path.is_file());
    for parent in [outer, inner] {
        assert_eq!(parent.metadata().unwrap().mode() & 0o777, 0o700);
    }
}

#[cfg(unix)]
#[test]
fn private_file_creates_nested_directories_with_permissive_umasks() {
    use std::os::unix::process::CommandExt;

    for mask in [0o002, 0o000] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", "private_file_creates_private_nested_directories"]);
        // SAFETY: only the child changes its mask, using an async-signal-safe syscall.
        unsafe {
            child.pre_exec(move || {
                libc::umask(mask);
                Ok(())
            });
        }
        let output = child.output().unwrap();
        assert!(output.status.success(), "umask {mask:04o}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    }
}

#[cfg(unix)]
#[test]
fn private_file_rejects_existing_group_or_world_writable_directories() {
    use std::os::unix::fs::PermissionsExt;

    let directory = tempfile::tempdir().unwrap();
    let shared = directory.path().join("shared");
    std::fs::create_dir(&shared).unwrap();
    for mode in [0o775, 0o757, 0o777] {
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(
            write_private_file(&shared.join("settings.json"), b"{}").unwrap_err(),
            "database configuration file could not be created"
        );
        let permissions = shared.metadata().unwrap().permissions();
        assert_eq!(permissions.mode() & 0o777, mode);
        assert!(shared.read_dir().unwrap().next().is_none());
    }
}

#[tokio::test]
async fn missing_sqlite_preflight_is_empty_and_creates_no_file() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let config = sqlite("new.db");
    let result = preflight(&config, directory.path(), &keys, "connect")
        .await
        .unwrap();
    assert!(result.empty);
    assert!(!result.initialized);
    assert!(result.needs_bootstrap);
    assert!(!result.marker_present);
    assert!(result.master_key_compatible.is_none());
    assert_eq!(result.kind, DatabaseKind::Sqlite);
    assert!(!directory.path().join("new.db").exists());
    assert!(directory.path().read_dir().unwrap().next().is_none());

    let info = test_connection(&config, directory.path()).await.unwrap();
    assert_eq!(info["target_state"], "empty");
    assert_eq!(info["empty"], true);
    assert_eq!(info["needs_bootstrap"], true);
    assert!(!directory.path().join("new.db").exists());
    assert_eq!(
        info["target_id"].as_str().unwrap(),
        target_id(&config, directory.path()).unwrap()
    );
    assert!(
        !verify_existing_keystore(&config, directory.path(), &keys)
            .await
            .unwrap(),
        "a missing SQLite file has no keystore marker"
    );
}

#[tokio::test]
async fn preflight_reads_marker_without_writing_and_rejects_other_master_key() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let path = migrated_fixture(directory.path(), "sepia.db", Some(&keys)).await;
    let before = contents(&path);
    let config = sqlite("sepia.db");

    let result = preflight(&config, directory.path(), &keys, "connect")
        .await
        .unwrap();
    assert!(!result.empty);
    assert!(!result.initialized, "no administrator row was seeded");
    assert!(result.marker_present);
    assert!(matches!(result.master_key_compatible, Some(true)));
    assert!(result.needs_bootstrap);
    assert_eq!(result.target_id.len(), 24);
    assert_eq!(
        contents(&path),
        before,
        "preflight must not modify the target"
    );
    assert!(!directory.path().join("sepia.db-wal").exists());
    assert!(!directory.path().join("sepia.db-shm").exists());

    let other = KeyStore::at(&directory.path().join("other-master-key")).unwrap();
    let error = preflight(&config, directory.path(), &other, "connect")
        .await
        .unwrap_err();
    assert!(error.contains("master key"), "{error}");
    assert_eq!(contents(&path), before, "failed key check must not write");
    assert!(
        verify_existing_keystore(&config, directory.path(), &other)
            .await
            .is_err()
    );
    assert!(
        verify_existing_keystore(&config, directory.path(), &keys)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_connection_reports_pending_bootstrap_state() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let _ = migrated_fixture(directory.path(), "sepia.db", Some(&keys)).await;
    let config = sqlite("sepia.db");
    let info = test_connection(&config, directory.path()).await.unwrap();
    assert_eq!(info["target_state"], "pending_bootstrap");
    assert_eq!(info["initialized"], false);
    assert_eq!(info["keystore_marker"], true);
    assert!(info["application_tables"].as_i64().unwrap() > 0);
}

#[tokio::test]
async fn preflight_rejects_application_schema_without_marker() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let path = migrated_fixture(directory.path(), "sepia.db", None).await;
    let before = contents(&path);
    let config = sqlite("sepia.db");

    let info = test_connection(&config, directory.path()).await.unwrap();
    assert_eq!(info["target_state"], "schema_without_key_marker");

    let error = preflight(&config, directory.path(), &keys, "connect")
        .await
        .unwrap_err();
    assert!(error.contains("keystore marker"), "{error}");
    assert_eq!(contents(&path), before);
}

#[tokio::test]
async fn preflight_rejects_tampered_migration_checksums() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let path = migrated_fixture(directory.path(), "sepia.db", None).await;
    let url = sqlite_url(directory.path(), "sepia.db").await;
    let mut connection = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("UPDATE _sqlx_migrations SET checksum = X'00' WHERE version = 1")
        .execute(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    let before = contents(&path);
    let error = preflight(&sqlite("sepia.db"), directory.path(), &keys, "connect")
        .await
        .unwrap_err();
    assert!(error.contains("migrations"), "{error}");
    assert_eq!(contents(&path), before);
}

#[tokio::test]
async fn preflight_rejects_unknown_schema() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let path = directory.path().join("unknown.db");
    let url = sqlite_url(directory.path(), "unknown.db").await;
    let mut connection = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("CREATE TABLE mystery (id INTEGER PRIMARY KEY)")
        .execute(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    let before = contents(&path);

    let error = preflight(&sqlite("unknown.db"), directory.path(), &keys, "connect")
        .await
        .unwrap_err();
    assert!(error.contains("did not create"), "{error}");
    assert_eq!(contents(&path), before);
    let mut connection = SqliteConnection::connect(&url).await.unwrap();
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'mystery'",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    connection.close().await.unwrap();
    assert_eq!(tables, 1, "preflight must not add schema");
}

#[tokio::test]
async fn migration_mode_requires_an_empty_postgresql_target() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let error = preflight(&sqlite("target.db"), directory.path(), &keys, "migrate")
        .await
        .unwrap_err();
    assert!(error.contains("PostgreSQL"), "{error}");
    assert!(!directory.path().join("target.db").exists());

    let error = preflight(&sqlite("target.db"), directory.path(), &keys, "sideways")
        .await
        .unwrap_err();
    assert!(error.contains("connect or migrate"), "{error}");
}

#[test]
fn transition_lifecycle_supersedes_prepared_and_skips_active() {
    let directory = tempfile::tempdir().unwrap();
    let first = begin_transition(
        directory.path(),
        sqlite("old.db"),
        sqlite("new.db"),
        "connect",
    )
    .unwrap();
    assert_eq!(first.phase, TransitionPhase::Prepared);
    assert_eq!(first.id.len(), 64);

    let mut second = begin_transition(
        directory.path(),
        sqlite("old.db"),
        sqlite("newer.db"),
        "connect",
    )
    .unwrap();
    assert_ne!(first.id, second.id, "a prepared record may be superseded");

    update_transition(
        directory.path(),
        &mut second,
        TransitionPhase::Draining,
        "waiting for requests",
    )
    .unwrap();
    assert!(
        begin_transition(
            directory.path(),
            sqlite("old.db"),
            sqlite("newest.db"),
            "connect"
        )
        .is_err(),
        "active phases must block a new switch"
    );

    update_transition(
        directory.path(),
        &mut second,
        TransitionPhase::FailedStopped,
        "rolled back",
    )
    .unwrap();
    begin_transition(
        directory.path(),
        sqlite("old.db"),
        sqlite("newest.db"),
        "connect",
    )
    .unwrap();
}

#[test]
fn transition_complete_and_reset_never_persist_urls() {
    let directory = tempfile::tempdir().unwrap();
    let secret = format!("mysql://user:{SECRET_PASSWORD}@example.test/target");
    let target = DatabaseConfig {
        kind: DatabaseKind::MySql,
        url: secret.clone(),
    };
    save_config(directory.path(), &target).unwrap();
    let mut state = begin_transition(
        directory.path(),
        sqlite("old.db"),
        target.clone(),
        "connect",
    )
    .unwrap();

    update_transition(
        directory.path(),
        &mut state,
        TransitionPhase::Failed,
        &format!("driver rejected {secret}"),
    )
    .unwrap();
    let failed = read_transition(directory.path()).unwrap().unwrap();
    assert!(
        !failed.message.contains(SECRET_PASSWORD),
        "message was not redacted: {}",
        failed.message
    );
    assert!(!failed.message.contains("://"), "{}", failed.message);
    assert!(failed.message.contains("<redacted>"));
    // A failed target URL is scrubbed; the previous connection stays private.
    assert!(failed.target.url.is_empty());
    assert!(failed.previous.url.is_empty() || !failed.previous.url.contains(SECRET_PASSWORD));
    assert!(load_config(directory.path()).unwrap().is_some());

    // Complete drops the target URL but keeps the private previous credentials.
    update_transition(
        directory.path(),
        &mut state,
        TransitionPhase::Complete,
        "database switch complete",
    )
    .unwrap();
    let state = read_transition(directory.path()).unwrap().unwrap();
    assert_eq!(state.previous.url, "sqlite://old.db");
    assert!(state.target.url.is_empty());
    assert_eq!(state.target.kind, DatabaseKind::MySql);
    let status = serde_json::to_string(&TransitionStatus::from(&state)).unwrap();
    assert!(!status.contains(SECRET_PASSWORD));
    assert!(!status.contains("://"));

    // Reset is the startup escape hatch: no config, sanitized summary only.
    let mut active = begin_transition(
        directory.path(),
        sqlite("old.db"),
        DatabaseConfig {
            kind: DatabaseKind::MySql,
            url: secret.clone(),
        },
        "connect",
    )
    .unwrap();
    update_transition(
        directory.path(),
        &mut active,
        TransitionPhase::Draining,
        "draining",
    )
    .unwrap();
    save_config(directory.path(), &active.target).unwrap();
    reset_config(directory.path()).unwrap();
    assert_eq!(load_config(directory.path()).unwrap(), None);
    let raw = std::fs::read_to_string(transition_path(directory.path())).unwrap();
    assert!(!raw.contains(SECRET_PASSWORD));
    assert!(!raw.contains("://"));
    let reset = read_transition(directory.path()).unwrap().unwrap();
    assert_eq!(reset.phase, TransitionPhase::Failed);
    assert!(reset.previous.url.is_empty());
    assert!(reset.target.url.is_empty());
    assert!(reset.message.contains("reset"));
}

#[test]
fn database_errors_are_named_by_what_went_wrong_without_echoing_details() {
    use sepia_gateway::db_settings::sanitize_error;

    for (error, expected) in [
        (
            "error returned from database: the database system is in recovery mode",
            "target database is restarting and not accepting connections yet",
        ),
        (
            "error returned from database: the database system is not yet accepting connections",
            "target database is restarting and not accepting connections yet",
        ),
        (
            "could not extend file \"base/16384/16384.4\": No space left on device (SQLSTATE 53100)",
            "target database host has no free disk space",
        ),
        (
            "ERROR 1040 (08004): Too many connections",
            "target database has no free connection slots",
        ),
        (
            "FATAL: remaining connection slots are reserved for non-replication superuser connections",
            "target database has no free connection slots",
        ),
        (
            "Connection reset by peer",
            "database server closed the connection",
        ),
        (
            "error communicating with database: password authentication failed for user \"probe\"",
            "database authentication failed",
        ),
        (
            "postgres://probe-user:hunter2-test-secret@127.0.0.1:1/sepia",
            "database connection or preflight failed",
        ),
    ] {
        assert_eq!(sanitize_error(error), expected, "{error}");
    }
}

#[tokio::test]
async fn unreachable_remote_preflight_does_not_echo_connection_details() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let config = DatabaseConfig {
        kind: DatabaseKind::Postgres,
        url: format!("postgres://probe-user:{SECRET_PASSWORD}:1/sepia"),
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        preflight(&config, directory.path(), &keys, "connect"),
    )
    .await
    .expect("preflight must not hang");
    let error = result.unwrap_err();
    for fragment in [
        SECRET_PASSWORD,
        "probe-user",
        "127.0.0.1",
        "postgres://",
        "sepia",
    ] {
        assert!(
            !error.contains(fragment),
            "error leaked {fragment}: {error}"
        );
    }
}

#[test]
fn sqlite_target_identity_distinguishes_databases() {
    let directory = tempfile::tempdir().unwrap();
    let first = target_id(&sqlite("first.db"), directory.path()).unwrap();
    let second = target_id(&sqlite("second.db"), directory.path()).unwrap();
    assert_ne!(first, second);
    assert_eq!(first.len(), 24);
    assert!(first.chars().all(|character| character.is_ascii_hexdigit()));

    let base = DatabaseConfig {
        kind: DatabaseKind::Postgres,
        url: "postgres://one@db.test/sepia".into(),
    };
    let same_database_different_user = DatabaseConfig {
        kind: DatabaseKind::Postgres,
        url: "postgres://two@db.test/sepia".into(),
    };
    let other_database = DatabaseConfig {
        kind: DatabaseKind::Postgres,
        url: "postgres://one@db.test/other".into(),
    };
    assert_eq!(
        target_id(&base, directory.path()).unwrap(),
        target_id(&same_database_different_user, directory.path()).unwrap()
    );
    assert_ne!(
        target_id(&base, directory.path()).unwrap(),
        target_id(&other_database, directory.path()).unwrap()
    );
}

#[allow(clippy::permissions_set_readonly_false)]
#[tokio::test]
async fn readonly_sqlite_file_is_rejected_before_connecting() {
    let directory = tempfile::tempdir().unwrap();
    let keys = KeyStore::testing();
    let path = migrated_fixture(directory.path(), "sepia.db", Some(&keys)).await;
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&path, permissions).unwrap();
    let error = preflight(&sqlite("sepia.db"), directory.path(), &keys, "connect")
        .await
        .unwrap_err();
    assert!(error.contains("read-only"), "{error}");
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_readonly(false);
    std::fs::set_permissions(&path, permissions).unwrap();
}

#[tokio::test]
async fn sqlite_instance_lock_guards_recovery_across_database_paths() {
    use sepia_gateway::db_settings::acquire_instance_lock_raw;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let config = sqlite("sepia.db");
    let guard = acquire_instance_lock_raw(&config, path)
        .await
        .unwrap()
        .unwrap();
    assert!(!path.join("sepia.db").exists());
    migrated_fixture(path, "sepia.db", None).await;
    let absolute = DatabaseConfig {
        kind: DatabaseKind::Sqlite,
        url: resolve_url(&config, path).unwrap(),
    };
    let other = tempfile::tempdir().unwrap();
    assert!(
        acquire_instance_lock_raw(&absolute, other.path())
            .await
            .is_err()
    );
    assert!(
        acquire_instance_lock_raw(&sqlite("other.db"), path)
            .await
            .is_ok()
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(path.join("sepia.db"), path.join("alias.db")).unwrap();
        assert!(
            acquire_instance_lock_raw(&sqlite("alias.db"), path)
                .await
                .is_err()
        );
    }
    drop(guard);
    assert!(
        acquire_instance_lock_raw(&absolute, other.path())
            .await
            .unwrap()
            .is_some()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_encoded_separator_uses_the_same_preflight_target_and_lock() {
    use sepia_gateway::db_settings::acquire_instance_lock_raw;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let nested = root.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let keys = KeyStore::testing();
    let file = migrated_fixture(&nested, "sepia.db", Some(&keys)).await;
    let config = sqlite("sepia.db");
    let url = resolve_url(&config, &nested).unwrap();
    let alias = DatabaseConfig {
        kind: DatabaseKind::Sqlite,
        url: url.replace("nested/sepia.db", "nested%5Csepia.db"),
    };
    assert_eq!(sqlite_path(&alias.url).unwrap(), file);
    assert_eq!(resolve_url(&alias, root).unwrap(), url);
    let result = preflight(&alias, root, &keys, "connect").await.unwrap();
    assert!(result.marker_present);
    assert_eq!(result.target_id, target_id(&config, &nested).unwrap());

    let _guard = acquire_instance_lock_raw(&config, &nested)
        .await
        .unwrap()
        .unwrap();
    assert!(acquire_instance_lock_raw(&alias, root).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_rejects_parent_segments_before_locking_a_symlink_alias() {
    use sepia_gateway::db_settings::acquire_instance_lock_raw;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let data = root.join("data");
    let nested = root.join("other/nested");
    std::fs::create_dir(&data).unwrap();
    std::fs::create_dir_all(&nested).unwrap();
    std::os::unix::fs::symlink(nested, data.join("link")).unwrap();
    let config = sqlite("sepia.db");
    let url = resolve_url(&config, &data).unwrap();
    let _guard = acquire_instance_lock_raw(&config, &data)
        .await
        .unwrap()
        .unwrap();
    for path in ["link/../sepia.db", "link%5C%2e%2E%5Csepia.db"] {
        let alias = DatabaseConfig {
            kind: DatabaseKind::Sqlite,
            url: url.replace("sepia.db", path),
        };
        assert!(sqlite_path(&alias.url).is_err());
        assert!(resolve_url(&alias, root).is_err());
        assert!(target_id(&alias, root).is_err());
        assert!(
            preflight(&alias, root, &KeyStore::testing(), "connect")
                .await
                .is_err()
        );
        assert!(acquire_instance_lock_raw(&alias, root).await.is_err());
    }
    // A relative database name can inherit the same ambiguity from the data directory.
    let ambiguous = data.join("link/..");
    assert!(resolve_url(&config, &ambiguous).is_err());
    assert!(
        acquire_instance_lock_raw(&config, &ambiguous)
            .await
            .is_err()
    );
    assert!(!root.join("other/sepia.db.sepia.lock").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_does_not_create_an_empty_database_beside_a_legacy_unix_path() {
    assert_missing_sqlite_target_blocked(r"a\b", "a/b", "legacy").await;
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_rejects_parent_segments_exposed_by_legacy_unix_separators() {
    // The legacy URL resolved to live/sepia.db even though x does not exist.
    assert_missing_sqlite_target_blocked(r"x\..\live", "live", "traversal").await;
}

#[cfg(unix)]
async fn assert_missing_sqlite_target_blocked(literal: &str, legacy: &str, reason: &str) {
    use sepia_gateway::db_settings::acquire_instance_lock_raw;

    let directory = tempfile::tempdir().unwrap();
    let data = directory.path().join(literal);
    let legacy = directory.path().join(legacy);
    std::fs::create_dir(&data).unwrap();
    std::fs::create_dir_all(&legacy).unwrap();
    let keys = KeyStore::testing();
    migrated_fixture(&legacy, "sepia.db", Some(&keys)).await;
    let config = sqlite("sepia.db");
    let error = resolve_url(&config, &data).unwrap_err();
    assert!(error.contains(reason), "{error}");
    assert!(target_id(&config, &data).is_err());
    assert!(
        verify_existing_keystore(&config, &data, &keys)
            .await
            .is_err()
    );
    assert!(preflight(&config, &data, &keys, "connect").await.is_err());
    assert!(acquire_instance_lock_raw(&config, &data).await.is_err());
    assert!(!data.join("sepia.db").exists());
    assert!(!data.join("sepia.db.sepia.lock").exists());

    let explicit = DatabaseConfig {
        kind: DatabaseKind::Sqlite,
        url: resolve_url(&config, &legacy).unwrap(),
    };
    let result = preflight(&explicit, &data, &keys, "connect").await.unwrap();
    assert!(result.marker_present);
    assert_eq!(result.target_id, target_id(&config, &legacy).unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_rejects_an_existing_empty_database_beside_a_legacy_unix_path() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path().join(r"a\b");
    let legacy = directory.path().join("a/b");
    std::fs::create_dir(&data).unwrap();
    std::fs::create_dir_all(&legacy).unwrap();
    let keys = KeyStore::testing();
    let config = sqlite("sepia.db");
    let path = data.join("sepia.db");

    // Materialize a valid SQLite header without adding any tables.
    let url = resolve_url(&config, &data).unwrap();
    let mut connection = SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("VACUUM")
        .execute(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    let before = contents(&path);
    assert!(before.starts_with(b"SQLite format 3\0"));
    let initial = preflight(&config, &data, &keys, "connect").await.unwrap();
    assert!(initial.empty);

    let old = migrated_fixture(&legacy, "sepia.db", Some(&keys)).await;
    let error = verify_existing_keystore(&config, &data, &keys)
        .await
        .unwrap_err();
    assert!(error.contains("legacy"), "{error}");
    assert!(preflight(&config, &data, &keys, "connect").await.is_err());
    assert!(test_connection(&config, &data).await.is_err());
    assert_eq!(contents(&path), before);

    // An existing Sepia schema at the literal path remains usable.
    std::fs::copy(old, &path).unwrap();
    let marker = verify_existing_keystore(&config, &data, &keys)
        .await
        .unwrap();
    assert!(marker);
}

#[cfg(unix)]
#[tokio::test]
async fn sqlite_symlink_escape_is_rejected() {
    let directory = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("outside.db");
    std::fs::write(&secret, b"outside").unwrap();
    std::os::unix::fs::symlink(&secret, directory.path().join("link.db")).unwrap();
    let keys = KeyStore::testing();
    assert!(save_config(directory.path(), &sqlite("link.db")).is_err());
    assert!(
        preflight(&sqlite("link.db"), directory.path(), &keys, "connect")
            .await
            .is_err()
    );
    assert!(outside.path().join("outside.db").exists());
}

#[cfg(windows)]
fn assert_restricted_windows_acl(path: &Path) {
    let output = std::process::Command::new("icacls")
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(!text.contains("(I)"), "inherited ACE present: {text}");
    assert_eq!(
        text.matches("(F)").count(),
        1,
        "expected exactly one full-control ACE: {text}"
    );
}
