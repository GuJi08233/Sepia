use super::{DatabaseKind, DatabasePool};
use crate::{KeyStore, Store, snapshot::Snapshots};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

tokio::task_local! {
    static QUERIES: mpsc::UnboundedSender<oneshot::Sender<()>>;
}

// Only the reader runs in this scope. Hand control back after each complete
// result set so the writer can commit at an exact boundary, without sleeps.
pub(super) async fn after_query() {
    if let Ok(wait) = QUERIES.try_with(|queries| {
        let (resume, wait) = oneshot::channel();
        queries.send(resume).expect("unexpected extra query");
        wait
    }) {
        wait.await.unwrap();
    }
}

async fn interleave<T>(
    store: &Store,
    after: usize,
    total: usize,
    read: impl Future<Output = Result<T, String>>,
) -> T {
    let (send, mut queries) = mpsc::unbounded_channel();
    let reader = QUERIES.scope(send, read);
    let writer = async move {
        for n in 1..=total {
            let resume = queries.recv().await.expect("missing query");
            if n == after {
                publish_changes(store).await;
            }
            resume.send(()).unwrap();
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(reader, writer)
    })
    .await
    .expect("reader or writer blocked");
    result.unwrap()
}

async fn fixture() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&dir.path().join("views.db")).await.unwrap();
    for statement in [
        "INSERT INTO providers (id, name, protocol, endpoint) VALUES (1, 'old', 'openai', 'old')",
        "INSERT INTO provider_endpoints (id, provider_id, endpoint, position) VALUES (1, 1, 'old', 0)",
        "INSERT INTO provider_models (provider_id, model, input_price_micros, output_price_micros) VALUES (1, 'old', 1, 1)",
        "INSERT INTO provider_model_sync (provider_id, enabled) VALUES (1, 0)",
        "INSERT INTO provider_monitor (provider_id, enabled) VALUES (1, 0)",
        "INSERT INTO routes (id, slug, name, patterns, position) VALUES (1, 'route', 'old', '[]', 0)",
        "INSERT INTO route_candidates (route_id, provider_id, model, position) VALUES (1, 1, 'old', 0)",
        "INSERT INTO model_metadata (model, source, source_id, base_model, display_name, fetched_at, context_length) VALUES ('old', 'local', 'old', 'old', 'old', 'now', 100)",
        "INSERT INTO workspace_settings (key, value) VALUES ('max_attempts', '1') ON CONFLICT(key) DO UPDATE SET value = '1'",
    ] {
        sqlx::query(statement).execute(&store.pool).await.unwrap();
    }
    store
        .add_provider_key(
            1,
            &uuid::Uuid::new_v4().to_string(),
            None,
            Some(1),
            &KeyStore::testing(),
        )
        .await
        .unwrap();
    (dir, store)
}

async fn publish_changes(store: &Store) {
    let mut tx = store.pool.begin().await.unwrap();
    for statement in [
        "UPDATE providers SET name = 'new', protocol = 'anthropic', mode = 'unified', endpoint = 'new' WHERE id = 1",
        "UPDATE provider_endpoints SET endpoint = 'new' WHERE id = 1",
        "UPDATE provider_models SET model = 'new', input_price_micros = 2 WHERE provider_id = 1",
        "UPDATE provider_keys SET disabled = 1 WHERE provider_id = 1",
        "UPDATE provider_model_sync SET enabled = 1 WHERE provider_id = 1",
        "UPDATE provider_monitor SET enabled = 1 WHERE provider_id = 1",
        "UPDATE routes SET name = 'new' WHERE id = 1",
        "UPDATE route_candidates SET model = 'new', weight = 2 WHERE route_id = 1",
        "UPDATE model_metadata SET model = 'new', context_length = 200 WHERE model = 'old'",
        "UPDATE workspace_settings SET value = '2' WHERE key = 'max_attempts'",
    ] {
        assert_eq!(
            sqlx::query(statement)
                .execute(&mut tx)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn listing_holds_one_view_from_counts_through_monitor_details() {
    for after in [1, 2, 4] {
        let (_dir, store) = fixture().await;
        let (providers, details) = interleave(&store, after, 7, store.provider_listing()).await;
        assert_eq!(providers[0].name, "old");
        assert_eq!(providers[0].protocol, crate::ProviderProtocol::OpenAI);
        assert_eq!(providers[0].models, ["old"]);
        assert_eq!(providers[0].key_count, 1);
        assert_eq!(details.keys[&1].len(), 1);
        assert_eq!(details.modes[&1], "single");
        assert_eq!(details.endpoints[&1][0].endpoint, "old");
        assert!(!details.sync_states[&1].0);
        assert!(!details.monitors[&1].enabled);

        let (providers, details) = store.provider_listing().await.unwrap();
        assert_eq!(providers[0].name, "new");
        assert_eq!(providers[0].protocol, crate::ProviderProtocol::Anthropic);
        assert_eq!(providers[0].models, ["new"]);
        assert_eq!(providers[0].key_count, 0);
        assert!(!details.keys.contains_key(&1));
        assert_eq!(details.modes[&1], "unified");
        assert_eq!(details.endpoints[&1][0].endpoint, "new");
        assert!(details.sync_states[&1].0);
        assert!(details.monitors[&1].enabled);
    }
}

#[tokio::test]
async fn runtime_reads_one_version_and_keeps_the_last_good_snapshot_on_error() {
    // After prices, after metadata, and between routes and candidates.
    for after in [2, 3, 6] {
        let (_dir, store) = fixture().await;
        let snapshots = interleave(&store, after, 8, Snapshots::load(&store)).await;
        let old = snapshots.get();
        assert_eq!(old.max_attempts, 1);
        assert_eq!(old.prices[&(1, "old".into())], (1, 1));
        assert_eq!(old.contexts["old"], 100);
        assert_eq!(old.providers[0].models, ["old"]);
        assert_eq!(old.routes[0].name, "old");
        assert_eq!(old.routes[0].candidates[0].1, "old");
        assert_eq!(old.routes[0].weights, [1]);
        assert!(!old.provider_monitors[&1].enabled);

        snapshots.refresh(&store).await.unwrap();
        let new = snapshots.get();
        assert_eq!(new.max_attempts, 2);
        assert_eq!(new.prices[&(1, "new".into())], (2, 1));
        assert_eq!(new.contexts["new"], 200);
        assert_eq!(new.providers[0].models, ["new"]);
        assert_eq!(new.routes[0].name, "new");
        assert_eq!(new.routes[0].candidates[0].1, "new");
        assert_eq!(new.routes[0].weights, [2]);
        assert!(new.provider_monitors[&1].enabled);

        sqlx::query("UPDATE routes SET patterns = 'invalid' WHERE id = 1")
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(snapshots.refresh(&store).await.is_err());
        assert!(Arc::ptr_eq(&new, &snapshots.get()));
    }
}

#[tokio::test]
async fn completed_reads_reuse_the_session_but_cancelled_reads_discard_it() {
    super::install_drivers();
    let raw = sqlx::any::AnyPoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let pool = DatabasePool::new(raw, DatabaseKind::Sqlite);
    sqlx::query("CREATE TEMP TABLE session_marker (id INTEGER)")
        .execute(&pool)
        .await
        .unwrap();
    let marker = "SELECT COUNT(*) FROM sqlite_temp_master WHERE name = 'session_marker'";
    for fail in [false, true] {
        let result = pool
            .read_snapshot(async |tx| {
                let count: i64 = sqlx::query_scalar(marker).fetch_one(tx).await.unwrap();
                assert_eq!(count, 1);
                if fail {
                    Err("injected read failure".into())
                } else {
                    Ok(())
                }
            })
            .await;
        assert_eq!(result.is_err(), fail);
    }

    let (ready, wait) = oneshot::channel();
    let reader = pool.read_snapshot(async move |tx| {
        let count: i64 = sqlx::query_scalar(marker).fetch_one(tx).await.unwrap();
        assert_eq!(count, 1);
        ready.send(()).unwrap();
        std::future::pending::<Result<(), String>>().await
    });
    tokio::select! {
        result = reader => panic!("reader finished before cancellation: {result:?}"),
        result = wait => result.unwrap(),
    }
    let count: i64 = sqlx::query_scalar(marker).fetch_one(&pool).await.unwrap();
    assert_eq!(count, 0);
    let tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    tx.rollback().await.unwrap();
}
