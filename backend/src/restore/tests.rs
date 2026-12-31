use super::*;
use crate::{backup, crypto::KeySource};
use tempfile::tempdir;

#[tokio::test]
async fn same_key_restore_can_restart_after_failed_staging() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let config = db_settings::sqlite_config("sepia.db").unwrap();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let source = KeySource::File(dir.join("installed"));
    let current = KeyStore::load(&source, dir).unwrap();
    store.verify_keystore(&current).await.unwrap();
    let mut state = AppState::for_testing(store).await;
    state.data_directory = dir.to_owned();

    let mut first = begin_restore(dir, "first").unwrap();
    first.target_id = Some(receipt::target(&state.store).unwrap());
    set_phase(dir, &mut first, "importing", "copying").unwrap();
    backup::stage_master_key(dir, rand::random()).unwrap();
    assert!(begin_restore(dir, "second").is_err());
    assert!(backup::read_staged_master_key(dir).unwrap().is_some());
    set_phase(dir, &mut first, "failed", "rolled back").unwrap();

    check_previous(&state).await.unwrap();
    let mut second = begin_restore_with_jobs(dir, "second", &state.backup_jobs).unwrap();
    assert!(backup::read_staged_master_key(dir).unwrap().is_none());
    second.target_id = first.target_id;
    set_phase(dir, &mut second, "importing", "copying").unwrap();
    restore_settings::prepare(dir, &second.id, None).unwrap();
    // The marker is unchanged. Simulate a crash immediately after commit.
    let mut tx = state.store.pool.begin().await.unwrap();
    receipt::insert(&mut tx, &second.id).await.unwrap();
    tx.commit().await.unwrap();
    let keys = startup_keystore(dir, &config, &source, current)
        .await
        .unwrap();
    state.store.verify_keystore(&keys).await.unwrap();
    assert!(resume_restore(dir, &state.store).await.unwrap().is_some());
}

#[test]
fn orphaned_staging_blocks_a_new_restore() {
    let root = tempdir().unwrap();
    let dir = root.path();
    backup::stage_master_key(dir, rand::random()).unwrap();
    assert!(begin_restore(dir, "next").is_err());
    assert!(backup::read_staged_master_key(dir).unwrap().is_some());
    assert!(read_restore_state(dir).unwrap().is_none());
}

#[test]
fn failed_staging_cleanup_preserves_the_previous_record() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let mut first = begin_restore(dir, "first").unwrap();
    set_phase(dir, &mut first, "failed", "rolled back").unwrap();
    std::fs::create_dir(dir.join("restore-staged-master-key")).unwrap();
    assert!(begin_restore(dir, "second").is_err());
    assert_eq!(read_restore_state(dir).unwrap().unwrap().id, first.id);
}

#[tokio::test]
async fn startup_waits_for_the_writer_before_choosing_a_staged_key() {
    for commit in [true, false] {
        let root = tempdir().unwrap();
        let dir = root.path();
        let config = db_settings::sqlite_config("sepia.db").unwrap();
        let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
        let source = KeySource::File(dir.join("installed"));
        let current = KeyStore::load(&source, dir).unwrap();
        store.verify_keystore(&current).await.unwrap();
        let mut record = begin_restore(dir, "archive").unwrap();
        record.target_id = Some(receipt::target(&store).unwrap());
        set_phase(dir, &mut record, "importing", "copying").unwrap();
        let staged = rand::random();
        backup::stage_master_key(dir, staged).unwrap();
        let (nonce, ciphertext) = KeyStore::from_backup_master(staged)
            .encrypt("sepia-key-check-v1")
            .unwrap();
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("UPDATE keystore_metadata SET nonce = ?, ciphertext = ? WHERE id = 1")
            .bind(nonce)
            .bind(ciphertext)
            .execute(&mut tx)
            .await
            .unwrap();
        receipt::insert(&mut tx, &record.id).await.unwrap();

        let mut startup = Box::pin(startup_keystore(dir, &config, &source, current));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut startup)
                .await
                .is_err()
        );
        assert!(backup::read_staged_master_key(dir).unwrap().is_some());
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        let keys = startup.await.unwrap();
        assert!(backup::read_staged_master_key(dir).unwrap().is_none());
        assert_eq!(keys.backup_master_key() == staged, commit);
        store
            .verify_keystore(&KeyStore::load(&source, dir).unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn startup_keeps_the_staged_key_on_inconsistent_evidence() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let config = db_settings::sqlite_config("sepia.db").unwrap();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let source = KeySource::File(dir.join("installed"));
    let current = KeyStore::load(&source, dir).unwrap();
    store.verify_keystore(&current).await.unwrap();
    let mut record = begin_restore(dir, "archive").unwrap();
    record.target_id = Some(receipt::target(&store).unwrap());
    set_phase(dir, &mut record, "pending", "restarting").unwrap();
    backup::stage_master_key(dir, rand::random()).unwrap();
    // A pending job must not discard staging if its receipt disappeared.
    assert!(
        startup_keystore(dir, &config, &source, current.clone())
            .await
            .is_err()
    );
    let mut tx = store.pool.begin().await.unwrap();
    receipt::insert(&mut tx, &record.id).await.unwrap();
    tx.commit().await.unwrap();
    // The receipt alone cannot authorize installing a key with the wrong marker.
    assert!(
        startup_keystore(dir, &config, &source, current.clone())
            .await
            .is_err()
    );
    assert!(backup::read_staged_master_key(dir).unwrap().is_some());
    // Even a matching marker cannot authorize the wrong job.
    backup::stage_master_key(dir, current.backup_master_key()).unwrap();
    record.id = hex::encode(rand::random::<[u8; 16]>());
    write_restore_state(dir, &record).unwrap();
    assert!(
        startup_keystore(dir, &config, &source, current)
            .await
            .is_err()
    );
    assert!(backup::read_staged_master_key(dir).unwrap().is_some());
    store
        .verify_keystore(&KeyStore::load(&source, dir).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn failed_first_write_only_repairs_its_own_visible_record() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let mut state = AppState::for_testing(store).await;
    state.data_directory = dir.to_owned();
    let first = begin_restore(dir, "archive").unwrap();
    fail_initial_write(dir, first.clone(), &state.backup_jobs);
    assert_eq!(read_restore_state(dir).unwrap().unwrap().phase, "failed");
    let second = begin_restore(dir, "archive").unwrap();
    fail_initial_write(dir, first, &state.backup_jobs);
    assert_eq!(read_restore_state(dir).unwrap().unwrap().id, second.id);

    // Reconciliation itself can fail. Retry from memory when storage recovers.
    let path = restore_path(dir);
    let saved = dir.join("saved");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::create_dir(&path).unwrap();
    fail_initial_write(dir, second.clone(), &state.backup_jobs);
    assert_eq!(
        restore_status(&state, &second.id).await.unwrap().phase,
        "failed"
    );
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(saved, path).unwrap();
    check_previous(&state).await.unwrap();
    assert!(state.backup_jobs.unsaved_restore().is_none());
    assert!(begin_restore(dir, "archive").is_ok());
}

#[tokio::test]
async fn progress_failure_rolls_back_rows_and_receipt() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let snapshot = dir.join("snapshot.db");
    Store::connect(&snapshot)
        .await
        .unwrap()
        .pool
        .raw()
        .close()
        .await;
    sqlx::query("INSERT INTO meta VALUES ('fixture', 'before')")
        .execute(&store.pool)
        .await
        .unwrap();

    let mut state = begin_restore(dir, "archive").unwrap();
    let id = state.id.clone();
    set_phase(dir, &mut state, "importing", "copying").unwrap();
    let mut calls = 0;
    let outcome = replace(
        &snapshot,
        &store,
        &KeyStore::testing(),
        Some(&id),
        &mut |_, _, _| {
            calls += 1;
            std::fs::remove_file(restore_path(dir)).unwrap();
            std::fs::create_dir(restore_path(dir)).unwrap();
            set_phase(dir, &mut state, "importing", "updating")
        },
    )
    .await;
    assert!(matches!(outcome, Err(ReplaceError::Aborted(_))));
    assert_eq!(calls, 1);
    assert_eq!(state.message, "copying");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM meta WHERE value = 'before'")
        .fetch_one(&store.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    assert!(receipt::read(&store).await.unwrap().is_none());
}

#[tokio::test]
async fn local_bookkeeping_does_not_travel_with_a_snapshot() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let snapshot = dir.join("source.db");
    let source = Store::connect(&snapshot).await.unwrap();
    let id = begin_restore(dir, "archive").unwrap().id;
    let mut tx = source.pool.begin().await.unwrap();
    receipt::insert(&mut tx, &id).await.unwrap();
    tx.commit().await.unwrap();
    sqlx::query("INSERT INTO site_replication (id, site_role) VALUES (1, 'primary')")
        .execute(&source.pool)
        .await
        .unwrap();
    source.pool.raw().close().await;

    let target = Store::connect(&dir.join("target.db")).await.unwrap();
    for role in [None, Some("primary"), Some("replica")] {
        if role == Some("primary") {
            sqlx::query("INSERT INTO replica_pairings (name, token_hash, created_at) VALUES ('local', hex(randomblob(32)), CURRENT_TIMESTAMP)")
                .execute(&target.pool).await.unwrap();
        }
        if let Some(role) = role {
            sqlx::query("INSERT OR REPLACE INTO site_replication (id, site_role, primary_name) VALUES (1, ?, 'local')")
                .bind(role).execute(&target.pool).await.unwrap();
        }
        replace_from_snapshot(&snapshot, &target, &KeyStore::testing(), &mut |_, _, _| {})
            .await
            .unwrap();
        let site: Option<(String, String)> =
            sqlx::query_as("SELECT site_role, primary_name FROM site_replication WHERE id = 1")
                .fetch_optional(&target.pool)
                .await
                .unwrap();
        assert_eq!(site, role.map(|r| (r.to_owned(), "local".to_owned())));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM replica_pairings")
            .fetch_one(&target.pool)
            .await
            .unwrap();
        assert_eq!(count, i64::from(role.is_some()));
        assert!(receipt::read(&target).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn only_legacy_starting_can_complete_without_a_matching_receipt() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let mut record = begin_restore(dir, "archive").unwrap();
    set_phase(dir, &mut record, "importing", "copying").unwrap();
    assert!(begin_restore(dir, "archive").is_err());
    assert!(resume_restore(dir, &store).await.unwrap().is_none());
    assert_eq!(read_restore_state(dir).unwrap().unwrap().phase, "failed");
    set_phase(dir, &mut record, "starting", "restarting").unwrap();
    assert!(resume_restore(dir, &store).await.unwrap().is_some());
    record.target_id = Some(receipt::target(&store).unwrap());
    write_restore_state(dir, &record).unwrap();
    assert!(resume_restore(dir, &store).await.is_err());
    let mut tx = store.pool.begin().await.unwrap();
    receipt::insert(&mut tx, &hex::encode(rand::random::<[u8; 16]>()))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(resume_restore(dir, &store).await.is_err());
    assert_eq!(read_restore_state(dir).unwrap().unwrap().phase, "starting");
}

#[tokio::test]
async fn settings_require_a_commit_and_all_the_staged_inputs() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let store = Store::connect(&dir.join("sepia.db")).await.unwrap();
    let config = dir.join("backup-config.json");
    let remote = dir.join("backup-remote.json");
    std::fs::write(&config, b"[]").unwrap();
    let settings = crate::backup::ArchiveSettings {
        config: Some(b"{}".to_vec()),
        remote: Some(Vec::new()),
        ..Default::default()
    };
    for commit in [false, true] {
        let mut record = begin_restore(dir, "archive").unwrap();
        record.target_id = Some(receipt::target(&store).unwrap());
        set_phase(dir, &mut record, "importing", "copying").unwrap();
        let id = &record.id;
        restore_settings::prepare(dir, id, Some(&settings)).unwrap();
        let stage = dir.join(format!(".restore-settings-{id}"));
        if !commit {
            assert!(resume_restore(dir, &store).await.unwrap().is_none());
            assert!(!stage.exists());
            assert!(std::fs::read(&config).unwrap() == b"[]");
            continue;
        }
        let mut tx = store.pool.begin().await.unwrap();
        receipt::insert(&mut tx, id).await.unwrap();
        tx.commit().await.unwrap();
        std::fs::remove_file(stage.join("remote")).unwrap();
        assert!(resume_restore(dir, &store).await.is_err());
        std::fs::write(stage.join("remote"), []).unwrap();
        std::fs::write(stage.join("config"), b"[]").unwrap();
        assert!(resume_restore(dir, &store).await.is_err());
        assert!(std::fs::read(&config).unwrap() == b"[]");
        assert!(!remote.exists());
        std::fs::write(stage.join("config"), b"{}").unwrap();

        // Simulate all renames succeeding but recording applied failing.
        sqlx::query("CREATE TRIGGER reject_applied BEFORE UPDATE ON sepia_restore_receipt BEGIN SELECT RAISE(ABORT, 'interrupted'); END")
            .execute(&store.pool).await.unwrap();
        assert!(resume_restore(dir, &store).await.is_err());
        assert!(std::fs::read(&config).unwrap() == b"{}");
        assert_eq!(std::fs::metadata(&remote).unwrap().len(), 0);
        assert_eq!(receipt::read(&store).await.unwrap().unwrap().1, "committed");
        sqlx::query("DROP TRIGGER reject_applied")
            .execute(&store.pool)
            .await
            .unwrap();
        std::fs::write(&config, b"[]").unwrap();
        assert!(resume_restore(dir, &store).await.unwrap().is_some());
        assert!(std::fs::read(&config).unwrap() == b"{}");
        assert_eq!(receipt::read(&store).await.unwrap().unwrap().1, "applied");
        assert!(restore_settings::discard_uncommitted(dir, id).is_err());
    }
}

#[test]
fn absent_settings_survive_empty_and_single_entry_archives() {
    let root = tempdir().unwrap();
    let dir = root.path();
    let id = begin_restore(dir, "archive").unwrap().id;
    let config = dir.join("backup-config.json");
    std::fs::write(&config, b"{}").unwrap();
    let one = crate::backup::ArchiveSettings {
        remote: Some(Vec::new()),
        ..Default::default()
    };
    for settings in [None, Some(&one)] {
        restore_settings::prepare(dir, &id, settings).unwrap();
        restore_settings::apply(dir, &id).unwrap();
        assert!(std::fs::read(&config).unwrap() == b"{}");
        assert_eq!(dir.join("backup-remote.json").exists(), settings.is_some());
        restore_settings::cleanup(dir, &id).unwrap();
        restore_settings::cleanup(dir, &id).unwrap();
    }
    assert!(restore_settings::prepare(dir, "../invalid", None).is_err());
}
