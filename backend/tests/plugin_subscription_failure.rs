//! Fail only plugin reads at a specific lifecycle boundary. The request and
//! quota tables remain writable, and each case uses its own SQLite database.
use axum::{Json, Router, routing::post};
use sepia_gateway::{
    KeyStore, NewProvider, NewRoute, ProviderProtocol, Store, UpsertClientKey,
    plugin::subscribers,
    server::{AppState, app},
};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;

async fn serve(router: Router) -> SocketAddr {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .into_future(),
    );
    addr
}

async fn seed_plugin(db: &SqlitePool, id: &str, priority: i64, enabled: bool) {
    let manifest = json!({"id":id, "name":id, "version":"1.0.0", "events":["relay.strategy"], "priority":priority});
    sqlx::query("INSERT INTO plugins (id, name, version, enabled, manifest, wasm, sha256, installed_at, updated_at)
                 VALUES (?, ?, '1.0.0', ?, ?, X'', '', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)")
        .bind(id).bind(id).bind(enabled).bind(manifest.to_string()).execute(db).await.unwrap();
}

#[tokio::test]
async fn query_and_row_errors_never_produce_an_empty_or_partial_subscription_set() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.db");
    let store = Store::connect(&path).await.unwrap();
    let db = SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    let event = "relay.strategy";
    assert!(subscribers(&store, event).await.unwrap().is_empty());
    seed_plugin(&db, "disabled", 0, false).await;
    assert!(subscribers(&store, event).await.unwrap().is_empty());
    seed_plugin(&db, "alpha", 20, true).await;
    seed_plugin(&db, "beta", 10, true).await;
    for column in ["manifest", "config", "ui_bundle"] {
        let original: String =
            sqlx::query_scalar(&format!("SELECT {column} FROM plugins WHERE id = 'beta'"))
                .fetch_one(&db)
                .await
                .unwrap();
        let update = format!("UPDATE plugins SET {column} = ? WHERE id = 'beta'");
        sqlx::query(&update).bind("{").execute(&db).await.unwrap();
        assert!(store.plugin_records().await.is_err());
        if column == "ui_bundle" {
            // Hook subscriptions do not load UI assets.
            assert_eq!(subscribers(&store, event).await.unwrap().len(), 2);
        } else {
            assert!(subscribers(&store, event).await.is_err());
        }
        sqlx::query(&update)
            .bind(original)
            .execute(&db)
            .await
            .unwrap();
        let records = subscribers(&store, event).await.unwrap();
        assert_eq!(records.len(), 2);
        assert!(records[0].id == "beta" && records[1].id == "alpha");
    }
    sqlx::query("ALTER TABLE plugins RENAME TO offline_plugins")
        .execute(&db)
        .await
        .unwrap();
    assert!(subscribers(&store, event).await.is_err());
    sqlx::query("ALTER TABLE offline_plugins RENAME TO plugins")
        .execute(&db)
        .await
        .unwrap();
    assert_eq!(subscribers(&store, event).await.unwrap().len(), 2);
}

#[derive(Clone, Copy, PartialEq)]
enum Failure {
    BeforeRoute,
    Filter,
    Upstream,
    Response(&'static str),
    Completion,
}

async fn exercise(failure: Failure, replay: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hooks.db");
    let store = Store::connect(&path).await.unwrap();
    let db = SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    seed_plugin(&db, "disabled", 0, false).await;
    let hits = Arc::new(AtomicUsize::new(0));
    let upstream = {
        let db = db.clone();
        let hits = hits.clone();
        serve(Router::new().fallback(post(move || {
            let db = db.clone();
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                if let Failure::Response(inject) = failure {
                    sqlx::query(inject).execute(&db).await.unwrap();
                }
                Json(if replay {
                    json!({"id":"answer","model":"voice","role":"assistant","type":"message",
                        "content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn",
                        "usage":{"input_tokens":4,"output_tokens":2}})
                } else {
                    json!({"id":"answer","model":"voice",
                        "choices":[{"index":0,"message":{"role":"assistant","content":"answer"},"finish_reason":"stop"}],
                        "usage":{"prompt_tokens":4,"completion_tokens":2}})
                })
            }
        }))).await
    };
    let mut candidates = Vec::new();
    for name in ["primary", "secondary"] {
        let provider = store
            .create_provider(
                NewProvider {
                    name: name.into(),
                    protocol: if replay {
                        ProviderProtocol::Anthropic
                    } else {
                        ProviderProtocol::OpenAIChatOnly
                    },
                    endpoint: format!("http://{upstream}/v1"),
                    models: vec!["voice".into()],
                    plugin_id: None,
                    mode: "single".into(),
                    rewrite: Default::default(),
                },
                &uuid::Uuid::new_v4().to_string(),
                &[],
                &KeyStore::testing(),
            )
            .await
            .unwrap();
        candidates.push((provider.id, "voice".to_string()));
    }
    store
        .create_route(NewRoute {
            slug: "chat".into(),
            name: "chat".into(),
            description: String::new(),
            patterns: vec!["chat".into()],
            provider_id: candidates[0].0,
            model: "voice".into(),
            candidates,
            is_default: true,
            list_members: true,
            rewrite: Default::default(),
        })
        .await
        .unwrap();
    let client = store
        .create_client_key(UpsertClientKey {
            name: "listener".into(),
            models: vec!["chat".into()],
            token_limit: 0,
            max_amount_micros: 0,
            rpm: 0,
            tpm: 0,
            expires_at: None,
            secret: None,
        })
        .await
        .unwrap()
        .plaintext;
    store
        .set_setting("anthropic_fake_stream", &json!(replay))
        .await
        .unwrap();
    let state = AppState::for_testing(store.clone()).await;
    let address = serve(app(state.clone())).await;
    sqlx::query("CREATE TABLE settlements (id TEXT)")
        .execute(&db)
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER count_settlements AFTER DELETE ON quota_reservations BEGIN INSERT INTO settlements VALUES (OLD.id); END")
        .execute(&db).await.unwrap();
    // Live hooks read only the enabled installations' IDs, timestamps and
    // config. A BLOB in a projected text column fails the row read itself,
    // while malformed JSON would only skip the affected guest.
    let inject = match failure {
        Failure::BeforeRoute => "ALTER TABLE plugins RENAME TO offline_plugins",
        Failure::Filter => {
            "CREATE TRIGGER fail_filter AFTER UPDATE OF status ON requests WHEN NEW.status = 'routing' BEGIN UPDATE plugins SET enabled = 1, config = X'FF'; END"
        }
        Failure::Upstream => {
            "CREATE TRIGGER fail_upstream AFTER INSERT ON quota_reservations BEGIN UPDATE plugins SET enabled = 1, installed_at = X'FF'; END"
        }
        Failure::Completion => {
            "CREATE TRIGGER fail_observer AFTER UPDATE OF status ON requests WHEN NEW.status = 'success' BEGIN UPDATE plugins SET enabled = 1, config = X'FF'; END"
        }
        Failure::Response(_) => "SELECT 1",
    };
    sqlx::query(inject).execute(&db).await.unwrap();
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(client)
        .json(
            &json!({"model":"chat","stream":replay,"messages":[{"role":"user","content":"hello"}]}),
        )
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body: Value = response.json().await.unwrap();
    let observed = failure == Failure::Completion;
    if observed {
        assert_eq!(status, 200);
        assert!(body["choices"][0]["message"]["content"] == "answer");
    } else {
        assert_eq!(status, 503);
        assert!(
            body == json!({"error":{"code":"plugin_subscriptions_unavailable","message":"plugin subscriptions unavailable"}})
        );
    }
    let _drained = state
        .maintenance()
        .enter(Duration::from_secs(5))
        .await
        .unwrap();
    let sent = matches!(failure, Failure::Response(_) | Failure::Completion);
    let reserved = sent || failure == Failure::Upstream;
    assert_eq!(hits.load(Ordering::SeqCst), usize::from(sent));
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM quota_reservations), (SELECT COUNT(*) FROM settlements)",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(counts, (0, i64::from(reserved)));
    let records = store.requests().await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(records[0].status == if observed { "success" } else { "failed" });
    assert_eq!(
        (records[0].input_tokens, records[0].output_tokens),
        if sent { (4, 2) } else { (0, 0) }
    );
}

#[tokio::test]
async fn policy_reads_stop_before_any_upstream_send() {
    for failure in [Failure::BeforeRoute, Failure::Filter, Failure::Upstream] {
        exercise(failure, false).await;
    }
}

#[tokio::test]
async fn response_policy_failures_never_replay_or_deliver_unprocessed_output() {
    for replay in [false, true] {
        for inject in [
            "UPDATE plugins SET enabled = 1, config = X'FF'",
            "ALTER TABLE plugins RENAME TO offline_plugins",
        ] {
            exercise(Failure::Response(inject), replay).await;
        }
    }
}

#[tokio::test]
async fn completion_read_failure_releases_activity_and_preserves_success() {
    exercise(Failure::Completion, false).await;
}
