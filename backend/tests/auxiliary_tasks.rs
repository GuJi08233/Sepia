use axum::{Router, response::IntoResponse, routing::any};
use sepia_gateway::{
    KeyStore, NewProvider, NewRoute, ProviderProtocol, Store, UpsertClientKey,
    server::{AppState, app},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;

async fn serve(router: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .into_future(),
    );
    address
}

type Hits = Arc<Mutex<Vec<(String, Value)>>>;

async fn upstream(channel: &'static str, task_id: &'static str) -> (SocketAddr, Hits) {
    let hits = Hits::default();
    let recorded = hits.clone();
    let address = serve(Router::new().fallback(any(move |request: axum::extract::Request| {
        let hits = recorded.clone();
        async move {
            assert_eq!(request.headers()["authorization"], "Bearer task-key");
            let path = request.uri().path().to_owned();
            assert!(request.uri().query().is_none(), "task id must not inject a query");
            let bytes = axum::body::to_bytes(request.into_body(), 1024 * 1024).await.unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            hits.lock().unwrap().push((path.clone(), body.clone()));
            if path.ends_with("/videos") {
                return axum::Json(json!({"id":task_id,"status":"queued","channel":channel})).into_response();
            }
            if path.ends_with("/submit/music") {
                return axum::Json(json!({"code":"success","data":task_id})).into_response();
            }
            if path.ends_with("/suno/fetch") {
                assert_eq!(body["ids"], json!([task_id]));
                return axum::Json(json!({"data":[{"task_id":task_id,"status":"SUCCESS","data":[{"id":task_id,"audio_url":"https://media.example/clip"}]}]})).into_response();
            }
            axum::Json(json!({"id":task_id,"status":"completed","channel":channel,"data":[{"id":task_id}]})).into_response()
        }
    }))).await;
    (address, hits)
}

struct Gateway {
    _directory: tempfile::TempDir,
    store: Store,
    pool: sqlx::SqlitePool,
    state: AppState,
    url: String,
    client: reqwest::Client,
    key: String,
    other: String,
}

impl Gateway {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.db");
        let store = Store::connect(&path).await.unwrap();
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        let key = Self::key(&store).await;
        let other = Self::key(&store).await;
        let state = AppState::for_testing(store.clone()).await;
        let address = serve(app(state.clone())).await;
        Self {
            _directory: directory,
            store,
            pool,
            state,
            url: format!("http://{address}"),
            client: reqwest::Client::new(),
            key,
            other,
        }
    }

    async fn key(store: &Store) -> String {
        store
            .create_client_key(UpsertClientKey {
                name: "tasks".into(),
                models: vec!["*".into()],
                token_limit: 0,
                max_amount_micros: 0,
                rpm: 0,
                tpm: 0,
                expires_at: None,
                secret: None,
            })
            .await
            .unwrap()
            .plaintext
    }

    async fn provider(&self, upstream: SocketAddr, model: &str) -> i64 {
        let provider = self
            .store
            .create_provider(
                NewProvider {
                    name: model.into(),
                    protocol: ProviderProtocol::OpenAI,
                    endpoint: format!("http://{upstream}/v1"),
                    models: vec![model.into()],
                    plugin_id: None,
                    mode: "single".into(),
                    rewrite: Default::default(),
                },
                "task-key",
                &[],
                &KeyStore::testing(),
            )
            .await
            .unwrap();
        self.store
            .create_route(NewRoute {
                slug: model.into(),
                name: model.into(),
                description: String::new(),
                patterns: vec![model.into()],
                provider_id: provider.id,
                model: model.into(),
                is_default: false,
                list_members: false,
                candidates: vec![(provider.id, model.into())],
                rewrite: Default::default(),
            })
            .await
            .unwrap();
        self.state.snapshots.refresh(&self.store).await.unwrap();
        provider.id
    }

    async fn submit_raw(&self, path: &str, model: &str) -> reqwest::Response {
        self.client
            .post(format!("{}{path}", self.url))
            .bearer_auth(&self.key)
            .json(&json!({"model":model,"prompt":"a task"}))
            .send()
            .await
            .unwrap()
    }

    async fn submit(&self, path: &str, model: &str) -> Value {
        let response = self.submit_raw(path, model).await;
        assert_eq!(response.status(), 200);
        response.json().await.unwrap()
    }

    async fn poll(&self, id: &str, key: &str) -> reqwest::Response {
        self.client
            .get(format!("{}/v1/videos/{id}", self.url))
            .bearer_auth(key)
            .send()
            .await
            .unwrap()
    }

    async fn submitted_video() -> (Self, Hits, String) {
        let gateway = Self::new().await;
        let (address, hits) = upstream("original", "queued").await;
        gateway.provider(address, "video-a").await;
        let body = gateway.submit("/v1/videos", "video-a").await;
        (gateway, hits, body["id"].as_str().unwrap().to_owned())
    }

    async fn video_with_permission_failure(setup: Option<&str>) -> (Self, Hits, String) {
        let (gateway, hits, id) = Self::submitted_video().await;
        let owner = gateway
            .store
            .authenticate_client(&gateway.key)
            .await
            .unwrap()
            .unwrap();
        let mut policy = gateway.store.client_policy(owner.id).await.unwrap();
        if let Some(sql) = setup {
            policy.allowed_groups.push("official".into());
            gateway.execute(sql).await;
        } else {
            let provider: i64 = sqlx::query_scalar("SELECT provider_id FROM auxiliary_tasks")
                .fetch_one(&gateway.pool)
                .await
                .unwrap();
            policy.excluded_providers.push(provider);
        }
        gateway
            .store
            .set_client_policy(owner.id, &policy)
            .await
            .unwrap();
        (gateway, hits, id)
    }

    async fn batch(&self, ids: &[&str]) -> reqwest::Response {
        self.client
            .post(format!("{}/suno/fetch", self.url))
            .bearer_auth(&self.key)
            .json(&json!({"ids":ids}))
            .send()
            .await
            .unwrap()
    }

    async fn execute(&self, sql: &str) {
        sqlx::query(sql).execute(&self.pool).await.unwrap();
    }

    async fn assert_no_reservations(&self) {
        let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM quota_reservations")
            .fetch_one(&self.pool)
            .await
            .unwrap();
        assert_eq!(remaining, 0);
    }

    async fn assert_failed_poll(&self, hits: &Hits, id: &str, status: u16, message: &str) {
        let response = self.poll(id, &self.key).await;
        assert_eq!(response.status(), status);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["message"],
            message
        );
        assert_eq!(hits.lock().unwrap().len(), 1);
        self.assert_no_reservations().await;
        let requests = self.store.requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        let failed = requests.iter().find(|row| row.status == "failed").unwrap();
        assert_eq!(
            (
                failed.input_tokens,
                failed.output_tokens,
                failed.cost_micros
            ),
            (0, 0, 0)
        );
        assert!(self.store.attempts(&failed.id).await.unwrap().is_empty());
        let usage: (i64, i64, i64) = sqlx::query_as(
            "SELECT SUM(requests), SUM(tokens), SUM(amount_micros) FROM quota_usage",
        )
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert_eq!(usage, (2, 0, 0));
    }
}

#[tokio::test]
async fn poll_read_error_is_not_unknown_task() {
    let (gateway, hits, id) = Gateway::submitted_video().await;
    assert_eq!(gateway.poll("missing", &gateway.key).await.status(), 404);
    assert_eq!(gateway.poll(&id, &gateway.other).await.status(), 404);
    gateway
        .execute("ALTER TABLE auxiliary_tasks RENAME TO saved_tasks")
        .await;
    let response = gateway.poll(&id, &gateway.key).await;
    assert_eq!(response.status(), 500);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["message"],
        "task lookup unavailable"
    );
    assert_eq!(hits.lock().unwrap().len(), 1);
    assert_eq!(gateway.store.requests().await.unwrap().len(), 1);
    gateway.assert_no_reservations().await;
    gateway
        .execute("ALTER TABLE saved_tasks RENAME TO auxiliary_tasks")
        .await;
    assert_eq!(gateway.poll(&id, &gateway.key).await.status(), 200);
    assert_eq!(hits.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn poll_authentication_read_error_is_not_an_invalid_client() {
    let (gateway, hits, id) = Gateway::submitted_video().await;
    let other = gateway
        .store
        .authenticate_client(&gateway.other)
        .await
        .unwrap()
        .unwrap();
    let mut policy = gateway.store.client_policy(other.id).await.unwrap();
    policy.ip_whitelist.push("192.0.2.1".into());
    gateway
        .store
        .set_client_policy(other.id, &policy)
        .await
        .unwrap();
    assert_eq!(gateway.poll(&id, &gateway.other).await.status(), 401);
    gateway.store.revoke_client_key(other.id).await.unwrap();
    assert_eq!(gateway.poll(&id, &gateway.other).await.status(), 401);

    gateway
        .execute("ALTER TABLE client_keys RENAME COLUMN models TO saved_models")
        .await;
    assert_eq!(gateway.poll(&id, &gateway.key).await.status(), 500);
    assert_eq!(
        gateway.submit_raw("/v1/videos", "video-a").await.status(),
        401
    );
    assert_eq!(hits.lock().unwrap().len(), 1);
    assert_eq!(gateway.store.requests().await.unwrap().len(), 1);
    gateway.assert_no_reservations().await;
}

#[tokio::test]
async fn suno_batch_read_error_sends_nothing() {
    let gateway = Gateway::new().await;
    let (address, hits) = upstream("music", "song").await;
    gateway.provider(address, "suno_music").await;
    let first = gateway.submit("/suno/submit/music", "suno_music").await;
    let second = gateway.submit("/suno/submit/music", "suno_music").await;
    let ids = [
        first["data"].as_str().unwrap(),
        second["data"].as_str().unwrap(),
    ];
    gateway
        .execute("ALTER TABLE auxiliary_tasks RENAME TO saved_tasks")
        .await;
    assert_eq!(gateway.batch(&ids).await.status(), 500);

    // Only the second lookup raises a SQLite integer overflow. Verify that
    // the first task is still readable through the very same view.
    gateway.execute("CREATE VIEW auxiliary_tasks AS
        SELECT task_id, client_key_id, provider_id, provider_key_id, kind, upstream_task_id, endpoint,
        CASE WHEN rowid = (SELECT MAX(rowid) FROM saved_tasks)
             THEN abs(-9223372036854775808) ELSE model END AS model FROM saved_tasks").await;
    assert_eq!(gateway.batch(&ids[..1]).await.status(), 200);
    assert_eq!(hits.lock().unwrap().len(), 3);
    assert_eq!(gateway.batch(&ids).await.status(), 500);
    assert_eq!(hits.lock().unwrap().len(), 3);
    assert_eq!(gateway.store.requests().await.unwrap().len(), 3);
    gateway.assert_no_reservations().await;
}

// Reserve runs after the task and routing snapshot are read, before the group check.
const DELETE_PROVIDER: &str = "CREATE TRIGGER delete_provider AFTER INSERT ON quota_reservations
        BEGIN
            DELETE FROM route_candidates;
            UPDATE attempts SET provider_id = NULL;
            DELETE FROM providers;
        END";

#[tokio::test]
async fn pinned_permission_error_settles_once() {
    const BREAK_LOOKUP: &str = "ALTER TABLE providers RENAME COLUMN group_id TO saved_group";
    for (setup, status, message) in [
        (None, 503, "no upstream candidate available"),
        (
            Some(DELETE_PROVIDER),
            503,
            "no upstream candidate available",
        ),
        (Some(BREAK_LOOKUP), 500, "task lookup unavailable"),
    ] {
        let (gateway, hits, id) = Gateway::video_with_permission_failure(setup).await;
        gateway
            .execute("CREATE TABLE settlements (status TEXT)")
            .await;
        gateway
            .execute(
                "CREATE TRIGGER count_settlements AFTER UPDATE OF status ON requests
            WHEN NEW.status = 'failed' BEGIN INSERT INTO settlements VALUES(NEW.status); END",
            )
            .await;
        gateway
            .assert_failed_poll(&hits, &id, status, message)
            .await;
        if setup == Some(DELETE_PROVIDER) {
            let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM providers")
                .fetch_one(&gateway.pool)
                .await
                .unwrap();
            assert_eq!(remaining, 0);
        }
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM settlements")
            .fetch_one(&gateway.pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
    }
}

#[tokio::test]
async fn pinned_lookup_errors_never_fall_back() {
    const LEGACY: &str = "UPDATE auxiliary_tasks SET endpoint = NULL";
    const UNBOUND: &str = "UPDATE auxiliary_tasks SET endpoint = NULL, provider_key_id = NULL";
    const HIDE_DATA: &str = "ALTER TABLE provider_keys RENAME COLUMN ciphertext TO saved_data";
    for (prepare, fault) in [
        (
            Some(LEGACY),
            "ALTER TABLE provider_endpoints RENAME COLUMN position TO saved_position",
        ),
        (
            Some(LEGACY),
            "ALTER TABLE provider_keys RENAME COLUMN models TO saved_models",
        ),
        (Some(UNBOUND), HIDE_DATA),
        (None, HIDE_DATA),
        (
            None,
            "UPDATE provider_keys SET ciphertext = substr(ciphertext, 1, 1)",
        ),
    ] {
        let (gateway, hits, id) = Gateway::submitted_video().await;
        if let Some(sql) = prepare {
            gateway.execute(sql).await;
        }
        gateway.execute(fault).await;
        gateway
            .assert_failed_poll(&hits, &id, 500, "task lookup unavailable")
            .await;
    }
}

#[tokio::test]
async fn disabled_submitting_key_is_unavailable() {
    for legacy in [false, true] {
        let (gateway, hits, id) = Gateway::submitted_video().await;
        if legacy {
            gateway
                .execute("UPDATE auxiliary_tasks SET endpoint = NULL")
                .await;
        }
        gateway
            .execute("UPDATE provider_keys SET disabled = 1")
            .await;
        gateway
            .assert_failed_poll(&hits, &id, 503, "submitting task key unavailable")
            .await;
    }
}

#[tokio::test]
async fn poll_settlement_failure_takes_precedence() {
    let (gateway, hits, id) = Gateway::submitted_video().await;
    gateway
        .execute("UPDATE provider_keys SET disabled = 1")
        .await;
    assert_poll_settlement_failure(&gateway, &hits, &id).await;
}

#[tokio::test]
async fn deleted_provider_does_not_mask_poll_settlement_failure() {
    let (gateway, hits, id) = Gateway::video_with_permission_failure(Some(DELETE_PROVIDER)).await;
    assert_poll_settlement_failure(&gateway, &hits, &id).await;
}

async fn assert_poll_settlement_failure(gateway: &Gateway, hits: &Hits, id: &str) {
    gateway
        .execute(
            "CREATE TRIGGER reject_settlement BEFORE DELETE ON quota_reservations
        BEGIN SELECT RAISE(FAIL, 'settlement blocked'); END",
        )
        .await;
    let response = gateway.poll(id, &gateway.key).await;
    assert_eq!(response.status(), 500);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["message"],
        "request settlement unavailable"
    );
    assert_eq!(hits.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn accepted_task_keeps_status_and_binding() {
    use axum::http::StatusCode;
    let gateway = Gateway::new().await;
    let hits = Arc::new(Mutex::new(Vec::new()));
    let recorded = hits.clone();
    let address = serve(Router::new().fallback(any(move |uri: axum::http::Uri| {
        let recorded = recorded.clone();
        async move {
            recorded.lock().unwrap().push(uri.path().to_owned());
            let status = if uri.path() == "/v1/videos" {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (status, axum::Json(json!({"id":"queued"})))
        }
    })))
    .await;
    gateway.provider(address, "video-a").await;
    let response = gateway.submit_raw("/v1/videos", "video-a").await;
    assert_eq!(response.status(), 202);
    let body: Value = response.json().await.unwrap();
    let id = body["id"].as_str().unwrap();
    assert_ne!(id, "queued");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auxiliary_tasks")
        .fetch_one(&gateway.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    let response = gateway.poll(id, &gateway.key).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<Value>().await.unwrap()["id"], id);
    assert_eq!(*hits.lock().unwrap(), ["/v1/videos", "/v1/videos/queued"]);
}

#[tokio::test]
async fn creation_without_a_task_id_is_still_a_terminal_error() {
    use axum::http::StatusCode;
    for (status, body) in [
        (StatusCode::ACCEPTED, ""),
        (StatusCode::NO_CONTENT, ""),
        (StatusCode::RESET_CONTENT, ""),
        (StatusCode::RESET_CONTENT, r#"{"id":"queued"}"#),
    ] {
        let gateway = Gateway::new().await;
        let hits = Arc::new(Mutex::new(0));
        let recorded = hits.clone();
        let address = serve(Router::new().fallback(any(move || {
            let recorded = recorded.clone();
            async move {
                *recorded.lock().unwrap() += 1;
                (status, [("content-type", "application/json")], body)
            }
        })))
        .await;
        gateway.provider(address, "video-a").await;
        let response = gateway.submit_raw("/v1/videos", "video-a").await;
        assert_eq!(response.status(), 502);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["message"],
            "upstream task response has no task identifier; upstream task may already exist"
        );
        assert_eq!(*hits.lock().unwrap(), 1);
        let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auxiliary_tasks")
            .fetch_one(&gateway.pool)
            .await
            .unwrap();
        assert_eq!(tasks, 0);
        gateway.assert_no_reservations().await;
        let row = gateway.store.requests().await.unwrap().remove(0);
        assert_eq!(row.status, "failed");
        let attempts = gateway.store.attempts(&row.id).await.unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].status, "failed");
    }
}

#[tokio::test]
async fn colliding_upstream_ids_are_distinct_and_poll_their_original_channels() {
    let gateway = Gateway::new().await;
    let (first, first_hits) = upstream("first", "task-1").await;
    let (second, second_hits) = upstream("second", "task-1").await;
    gateway.provider(first, "video-a").await;
    gateway.provider(second, "video-b").await;
    let a = gateway.submit("/v1/videos", "video-a").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let b = gateway.submit("/v1/videos", "video-b").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b, "independent upstream task counters must never alias");
    for (id, channel) in [(&a, "first"), (&b, "second")] {
        let response = gateway.poll(id, &gateway.key).await;
        assert_eq!(response.status(), 200);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["id"], *id);
        assert_eq!(
            body["data"][0]["id"], "task-1",
            "video media IDs are not task identities"
        );
        assert_eq!(body["channel"], channel);
        assert_eq!(gateway.poll(id, &gateway.other).await.status(), 404);
    }
    for hits in [first_hits, second_hits] {
        assert_eq!(
            hits.lock()
                .unwrap()
                .iter()
                .map(|hit| hit.0.as_str())
                .collect::<Vec<_>>(),
            vec!["/v1/videos", "/v1/videos/task-1"]
        );
    }
}

#[tokio::test]
async fn task_poll_keeps_the_endpoint_snapshot_after_address_edits() {
    let gateway = Gateway::new().await;
    let (original, original_hits) = upstream("original", "task-1").await;
    let (edited, edited_hits) = upstream("edited", "task-1").await;
    let provider = gateway.provider(original, "video-a").await;
    let id = gateway.submit("/v1/videos", "video-a").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    gateway
        .store
        .sync_provider_endpoints(provider, &[format!("http://{edited}/v1")])
        .await
        .unwrap();
    gateway
        .state
        .snapshots
        .refresh(&gateway.store)
        .await
        .unwrap();
    let response = gateway.poll(&id, &gateway.key).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["channel"],
        "original"
    );
    assert_eq!(original_hits.lock().unwrap()[1].0, "/v1/videos/task-1");
    assert!(edited_hits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn suno_batch_maps_only_task_ids_and_checks_kind_owner_and_channel() {
    let gateway = Gateway::new().await;
    let (suno, hits) = upstream("suno", "task-1").await;
    let (video, _) = upstream("video", "task-1").await;
    gateway.provider(suno, "suno_music").await;
    gateway.provider(video, "video-a").await;
    let song = gateway.submit("/suno/submit/music", "suno_music").await["data"]
        .as_str()
        .unwrap()
        .to_owned();
    let video = gateway.submit("/v1/videos", "video-a").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = gateway
        .client
        .post(format!("{}/suno/submit/music", gateway.url))
        .bearer_auth(&gateway.other)
        .json(&json!({"prompt":"another owner's task"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let foreign = response.json::<Value>().await.unwrap()["data"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(song, foreign);
    let response = gateway
        .client
        .post(format!("{}/suno/fetch", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"ids":[song]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["data"][0]["task_id"], song);
    assert_eq!(
        body["data"][0]["data"][0]["id"], "task-1",
        "media clip IDs are not task IDs"
    );
    for (key, ids, status) in [
        (&gateway.other, json!([song]), 404),
        (&gateway.key, json!([song, "missing"]), 404),
        (&gateway.key, json!([song, foreign]), 404),
        (&gateway.key, json!([video]), 404),
    ] {
        let response = gateway
            .client
            .post(format!("{}/suno/fetch", gateway.url))
            .bearer_auth(key)
            .json(&json!({"ids":ids}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
    sqlx::query("INSERT INTO auxiliary_tasks (task_id, client_key_id, provider_id, provider_key_id, kind, model, created_at) SELECT 'other-channel', client_key_id, provider_id, NULL, kind, model, created_at FROM auxiliary_tasks WHERE task_id = ?")
        .bind(&song).execute(&gateway.pool).await.unwrap();
    let response = gateway
        .client
        .post(format!("{}/suno/fetch", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"ids":[song,"other-channel"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(
        hits.lock().unwrap().len(),
        3,
        "denied batches never reach upstream"
    );
}

#[tokio::test]
async fn legacy_task_without_upstream_identity_still_polls() {
    let gateway = Gateway::new().await;
    let (address, hits) = upstream("legacy", "task-1").await;
    let provider = gateway.provider(address, "video-a").await;
    let owner = gateway
        .store
        .authenticate_client(&gateway.key)
        .await
        .unwrap()
        .unwrap();
    let key_id: i64 = sqlx::query_scalar("SELECT id FROM provider_keys WHERE provider_id = ?")
        .bind(provider)
        .fetch_one(&gateway.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO auxiliary_tasks (task_id, client_key_id, provider_id, provider_key_id, kind, model, created_at) VALUES ('task-1', ?, ?, ?, 'video', 'video-a', '2026-12-01T00:00:00Z')")
        .bind(owner.id).bind(provider).bind(key_id).execute(&gateway.pool).await.unwrap();
    let response = gateway.poll("task-1", &gateway.key).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<Value>().await.unwrap()["id"], "task-1");
    assert_eq!(hits.lock().unwrap()[0].0, "/v1/videos/task-1");
}

#[tokio::test]
async fn reserved_upstream_task_ids_remain_one_encoded_path_segment() {
    let gateway = Gateway::new().await;
    let (address, hits) = upstream("encoded", "../admin?x=1#fragment/%2e%2e\\other").await;
    gateway.provider(address, "video-a").await;
    let id = gateway.submit("/v1/videos", "video-a").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = gateway.poll(&id, &gateway.key).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<Value>().await.unwrap()["id"], id);
    assert_eq!(
        hits.lock().unwrap()[1].0,
        "/v1/videos/..%2Fadmin%3Fx=1%23fragment%2F%252e%252e%5Cother"
    );
}

#[tokio::test]
async fn task_binding_write_failure_is_not_a_successful_submit() {
    let gateway = Gateway::new().await;
    let (address, hits) = upstream("write-failure", "task-1").await;
    gateway.provider(address, "video-a").await;
    sqlx::query("CREATE TRIGGER reject_task BEFORE INSERT ON auxiliary_tasks BEGIN SELECT RAISE(FAIL, 'task binding unavailable'); END").execute(&gateway.pool).await.unwrap();
    let response = gateway
        .client
        .post(format!("{}/v1/videos", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"model":"video-a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 500);
    assert!(
        response
            .text()
            .await
            .unwrap()
            .contains("upstream task may already exist")
    );
    assert_eq!(
        hits.lock().unwrap().len(),
        1,
        "must not retry a created upstream task"
    );
    let row = gateway.store.requests().await.unwrap().remove(0);
    assert_eq!(row.status, "failed");
    let attempts = gateway.store.attempts(&row.id).await.unwrap();
    assert_eq!(attempts[0].status, "failed");
    assert!(attempts[0].error.as_deref().unwrap().contains("binding"));
}

#[tokio::test]
async fn invalid_usage_rolls_back_an_inserted_task_binding() {
    let gateway = Gateway::new().await;
    let address = serve(Router::new().fallback(any(|| async {
        axum::Json(
            json!({"id":"task-invalid-usage","usage":{"prompt_tokens":-1,"completion_tokens":2}}),
        )
    })))
    .await;
    gateway.provider(address, "video-a").await;
    let response = gateway
        .client
        .post(format!("{}/v1/videos", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"model":"video-a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM auxiliary_tasks")
        .fetch_one(&gateway.pool)
        .await
        .unwrap();
    assert_eq!(tasks, 0);
}

#[tokio::test]
async fn invalid_async_task_identifier_charges_usage_but_records_failure() {
    let gateway = Gateway::new().await;
    let address = serve(Router::new().fallback(any(|| async {
        axum::Json(json!({"id":"..", "usage":{"prompt_tokens":14,"completion_tokens":7}}))
    })))
    .await;
    gateway.provider(address, "video-a").await;
    let response = gateway
        .client
        .post(format!("{}/v1/videos", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"model":"video-a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 502);
    let row = gateway.store.requests().await.unwrap().remove(0);
    assert_eq!(row.status, "failed");
    assert_eq!((row.input_tokens, row.output_tokens), (14, 7));
    assert_eq!(gateway.store.attempts(&row.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn suno_batch_maps_multiple_source_ids_without_touching_clips() {
    let gateway = Gateway::new().await;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = calls.clone();
    let address = serve(
        Router::new().fallback(any(move |request: axum::extract::Request| {
            let count = count.clone();
            async move {
                if request.uri().path() == "/suno/submit/music" {
                    let id = if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        "task-1"
                    } else {
                        "task-2"
                    };
                    return axum::Json(json!({"data": {"task_id":id}}));
                }
                assert_eq!(request.uri().path(), "/suno/fetch");
                let bytes = axum::body::to_bytes(request.into_body(), 1024)
                    .await
                    .unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["ids"], json!(["task-2", "task-1"]));
                axum::Json(json!({"data":[
                    {"task_id":"task-1","data":[{"id":"task-1"}]},
                    {"task_id":"task-2","data":[{"id":"task-2"}]}
                ]}))
            }
        })),
    )
    .await;
    gateway.provider(address, "suno_music").await;
    let first = gateway.submit("/suno/submit/music", "suno_music").await["data"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let second = gateway.submit("/suno/submit/music", "suno_music").await["data"]["task_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = gateway
        .client
        .post(format!("{}/suno/fetch", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"ids":[second, first]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["data"][0]["task_id"], first);
    assert_eq!(body["data"][1]["task_id"], second);
    assert_eq!(body["data"][0]["data"][0]["id"], "task-1");
    assert_eq!(body["data"][1]["data"][0]["id"], "task-2");
}

#[tokio::test]
async fn suno_tasks_from_different_endpoint_snapshots_cannot_share_a_batch() {
    let gateway = Gateway::new().await;
    let (original, original_hits) = upstream("original", "task-1").await;
    let (edited, edited_hits) = upstream("edited", "task-1").await;
    let provider = gateway.provider(original, "suno_music").await;
    let first = gateway.submit("/suno/submit/music", "suno_music").await["data"]
        .as_str()
        .unwrap()
        .to_owned();
    gateway
        .store
        .sync_provider_endpoints(provider, &[format!("http://{edited}/v1")])
        .await
        .unwrap();
    gateway
        .state
        .snapshots
        .refresh(&gateway.store)
        .await
        .unwrap();
    let second = gateway.submit("/suno/submit/music", "suno_music").await["data"]
        .as_str()
        .unwrap()
        .to_owned();
    let response = gateway
        .client
        .post(format!("{}/suno/fetch", gateway.url))
        .bearer_auth(&gateway.key)
        .json(&json!({"ids":[first, second]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert_eq!(original_hits.lock().unwrap().len(), 1);
    assert_eq!(edited_hits.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn dot_segment_upstream_ids_are_rejected_without_retrying_submission() {
    for task_id in [".", ".."] {
        let gateway = Gateway::new().await;
        let (address, hits) = upstream("invalid", task_id).await;
        gateway.provider(address, "video-a").await;
        let response = gateway
            .client
            .post(format!("{}/v1/videos", gateway.url))
            .bearer_auth(&gateway.key)
            .json(&json!({"model":"video-a"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 502);
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("upstream task may already exist")
        );
        assert_eq!(hits.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn deleted_submitting_key_never_rebinds_a_task_to_another_key() {
    let gateway = Gateway::new().await;
    let (address, hits) = upstream("deleted-key", "task-1").await;
    let provider = gateway.provider(address, "video-a").await;
    let id = gateway.submit("/v1/videos", "video-a").await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    sqlx::query("DELETE FROM provider_keys WHERE provider_id = ?")
        .bind(provider)
        .execute(&gateway.pool)
        .await
        .unwrap();
    gateway
        .store
        .add_provider_key(provider, "another-key", None, None, &KeyStore::testing())
        .await
        .unwrap();
    let response = gateway.poll(&id, &gateway.key).await;
    assert_eq!(response.status(), 503);
    assert_eq!(hits.lock().unwrap().len(), 1);
}
