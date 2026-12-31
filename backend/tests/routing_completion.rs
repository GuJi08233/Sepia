use axum::{Router, body::Body, http::Request, response::IntoResponse, routing::post};
use futures_util::StreamExt;
use sepia_gateway::{
    KeyStore, NewProvider, NewRoute, ProviderProtocol, Store, UpsertClientKey,
    server::{AppState, app},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tower::ServiceExt;

async fn serve(router: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(axum::serve(listener, router).into_future());
    address
}

// A real guest preserves the exact event payload through the host kv capability.
fn recording_guest() -> Vec<u8> {
    let prefix = r#"{"capability":"kv.set","payload":{"key":"last","value":"#;
    let escaped: String = prefix.bytes().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(
        r#"(module
      (import "env" "host_call" (func $host (param i32 i32) (result i64)))
      (memory (export "memory") 2)
      (data (i32.const 0) "{{}}")
      (data (i32.const 16384) "{escaped}")
      (func (export "handle") (param $p i32) (param $n i32) (result i64)
        (memory.copy (i32.const {offset}) (local.get $p) (local.get $n))
        (i32.store8 (i32.add (i32.const {offset}) (local.get $n)) (i32.const 125))
        (i32.store8 (i32.add (i32.const {next}) (local.get $n)) (i32.const 125))
        (drop (call $host (i32.const 16384) (i32.add (local.get $n) (i32.const {length}))))
        (i64.const 2)))"#,
        offset = 16384 + prefix.len(),
        next = 16385 + prefix.len(),
        length = prefix.len() + 2
    ))
    .unwrap()
}

async fn install_observers(state: &AppState) {
    for (id, wasm) in [
        ("echo", include_bytes!("fixtures/echo.wasm").to_vec()),
        ("recorder", recording_guest()),
    ] {
        install_guest(state, id, wasm, "relay.completed", "kv").await;
    }
}

async fn install_guest(state: &AppState, id: &str, wasm: Vec<u8>, event: &str, permission: &str) {
    let manifest = serde_json::from_value(json!({
        "id":id,"name":id,"version":"1.0.0","events":[event],
        "permissions":[permission],"timeout_ms":2000,"memory_mib":16
    }))
    .unwrap();
    state
        .store
        .insert_plugin(
            &sepia_gateway::store::PluginRecord {
                id: id.into(),
                name: id.into(),
                version: "1.0.0".into(),
                enabled: true,
                status: "enabled".into(),
                manifest,
                config: json!({}),
                wasm,
                ui_bundle: json!({}),
                sha256: String::new(),
                installed_at: String::new(),
                updated_at: String::new(),
            },
            false,
        )
        .await
        .unwrap();
    state
        .plugins
        .write()
        .await
        .reload(&state.store)
        .await
        .unwrap();
}

async fn setup(upstream: SocketAddr) -> (AppState, String, tempfile::TempDir) {
    setup_with_protocol(upstream, ProviderProtocol::OpenAI).await
}

async fn setup_with_protocol(
    upstream: SocketAddr,
    protocol: ProviderProtocol,
) -> (AppState, String, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&directory.path().join("completed.db"))
        .await
        .unwrap();
    let provider = store
        .create_provider(
            NewProvider {
                name: "upstream".into(),
                protocol,
                endpoint: format!("http://{upstream}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "secret",
            &[],
            &KeyStore::testing(),
        )
        .await
        .unwrap();
    store
        .create_route(NewRoute {
            slug: "chat".into(),
            name: "chat".into(),
            description: String::new(),
            patterns: vec!["chat".into()],
            provider_id: provider.id,
            model: "upstream-model".into(),
            is_default: true,
            list_members: false,
            candidates: vec![],
            rewrite: Default::default(),
        })
        .await
        .unwrap();
    let key = store
        .create_client_key(UpsertClientKey {
            name: "client".into(),
            models: vec!["*".into()],
            token_limit: 0,
            max_amount_micros: 0,
            rpm: 0,
            tpm: 0,
            expires_at: None,
            secret: None,
        })
        .await
        .unwrap();
    let state = AppState::for_testing(store).await;
    install_observers(&state).await;
    (state, key.plaintext, directory)
}

async fn infer(state: &AppState, key: &str, stream: bool) -> axum::response::Response {
    infer_with(state, key, stream, None, "hi").await
}

async fn infer_with(
    state: &AppState,
    key: &str,
    stream: bool,
    claim: Option<&str>,
    text: &str,
) -> axum::response::Response {
    submit(
        state,
        key,
        claim,
        "/v1/chat/completions",
        json!({"model":"chat","stream":stream,"messages":[{"role":"user","content":text}]}),
    )
    .await
}

async fn submit(
    state: &AppState,
    key: &str,
    claim: Option<&str>,
    path: &str,
    body: Value,
) -> axum::response::Response {
    let mut builder = Request::builder();
    if let Some(claim) = claim {
        builder = builder.header("idempotency-key", claim);
    }
    let mut request = builder
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    request.extensions_mut().insert(axum::extract::ConnectInfo(
        "127.0.0.1:1234".parse::<SocketAddr>().unwrap(),
    ));
    let response = app(state.clone()).oneshot(request).await.unwrap();
    if response.status().is_server_error() && response.status().as_u16() != 503 {
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        panic!(
            "unexpected gateway error: {}",
            String::from_utf8_lossy(&body)
        );
    }
    response
}

async fn completion(state: &AppState, success: bool, status: &str) {
    let input = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(value) = state.store.plugin_kv_get("recorder", "last").await.unwrap() {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("real completion guest must receive the terminal event");
    let input: Value = serde_json::from_str(&input).unwrap();
    assert_eq!(input["event"], "relay.completed");
    assert_eq!(input["payload"]["success"], success);
    assert_eq!(input["payload"]["status"], status);
    assert_eq!(
        input["payload"]["request_id"],
        state.store.requests().await.unwrap()[0].id
    );
    let request = &state.store.requests().await.unwrap()[0];
    assert_eq!(request.status, status);
    assert_eq!(input["payload"]["model"], "upstream-model");
    let attempts = state.store.attempts(&request.id).await.unwrap();
    assert_eq!(
        input["payload"]["provider_id"],
        attempts.last().unwrap().provider_id.unwrap()
    );
    assert_eq!(
        state
            .store
            .plugin_kv_get("echo", "completions")
            .await
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn completion_reports_once_and_never_reposts_after_local_processing_failure() {
    for mode in [
        "success",
        "body",
        "interrupted",
        "decode",
        "rewrite",
        "unsupported",
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let count = hits.clone();
        let upstream = serve(Router::new().fallback(post(move |request: axum::extract::Request| {
            count.fetch_add(1, Ordering::SeqCst);
            async move {
                if mode == "body" { return "not JSON".into_response(); }
                if mode == "interrupted" {
                    let chunks = async_stream::stream! {
                        yield Ok("{");
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        yield Err(std::io::Error::other("interrupted"));
                    };
                    return Body::from_stream(chunks).into_response();
                }
                if mode == "decode" { return axum::Json(json!({})).into_response(); }
                if mode == "unsupported" && !request.uri().path().ends_with("/responses") {
                    return axum::http::StatusCode::NOT_FOUND.into_response();
                }
                axum::Json(if mode == "unsupported" {
                    json!({"id":"ok","model":"upstream-model","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]})
                } else { reply() }).into_response()
            }
        }))).await;
        let (state, key, _directory) = setup(upstream).await;
        if mode == "rewrite" {
            let trap = wat::parse_str(
                r#"(module
                (memory (export "memory") 2)
                (func (export "handle") (param i32 i32) (result i64) unreachable))"#,
            )
            .unwrap();
            install_guest(
                &state,
                "reject",
                trap,
                "relay.response.before_send",
                "relay:write",
            )
            .await;
        }
        state
            .store
            .set_setting("max_attempts", &json!(0))
            .await
            .unwrap();
        state.snapshots.refresh(&state.store).await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), infer(&state, &key, false))
            .await
            .unwrap();
        let success = matches!(mode, "success" | "unsupported");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            if mode == "unsupported" { 2 } else { 1 },
            "{mode}"
        );
        if success {
            assert_eq!(response.status(), 200);
        } else {
            let detail = non_retryable(response).await;
            let row = &state.store.requests().await.unwrap()[0];
            assert_eq!(detail["request_id"], row.id);
            assert_eq!(detail["code"], "upstream_result_unknown");
            assert_eq!(
                detail["stage"],
                if mode == "interrupted" { "body" } else { mode }
            );
            assert_eq!(detail["upstream_status"], 200);
            let attempts = state.store.attempts(&row.id).await.unwrap();
            assert_eq!(attempts.len(), 1);
            assert_eq!(attempts[0].status, "failed");
            if mode == "rewrite" {
                assert_eq!((row.input_tokens, row.output_tokens), (3, 2));
                assert!(!detail.to_string().contains("unprocessed"));
                assert!(state.store.request_bodies(&row.id).await.unwrap().is_none());
            }
        }
        completion(&state, success, if success { "success" } else { "failed" }).await;
    }
}

fn reply() -> Value {
    json!({"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"unprocessed"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}})
}

async fn non_retryable(response: axum::response::Response) -> Value {
    assert_eq!(response.status(), 422);
    assert_eq!(response.headers()["x-should-retry"], "false");
    let id = response.headers()["x-request-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let body = axum::body::to_bytes(response.into_body(), 8192)
        .await
        .unwrap();
    let mut value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["error"]["retryable"], false);
    assert_eq!(value["error"]["request_id"], id);
    value["error"].take()
}

#[tokio::test]
async fn keyed_posts_are_claimed_before_dispatch_and_survive_reopening() {
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    let started = Arc::new(tokio::sync::Notify::new());
    let ready = started.clone();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let upstream = serve(Router::new().fallback(post(move || {
        let gate = gate.clone();
        let ready = ready.clone();
        let first = count.fetch_add(1, Ordering::SeqCst) == 0;
        async move {
            if first {
                ready.notify_one();
                gate.notified().await;
            }
            axum::Json(json!({}))
        }
    })))
    .await;
    let (state, key, directory) = setup(upstream).await;
    let claim = uuid::Uuid::new_v4().to_string();
    let first = infer_with(&state, &key, false, Some(&claim), "hi");
    tokio::pin!(first);
    tokio::select! {
        _ = started.notified() => {},
        _ = &mut first => panic!("expected a held upstream"),
        _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("dispatch timed out"),
    }
    let duplicate = non_retryable(infer_with(&state, &key, false, Some(&claim), "hi").await).await;
    assert_eq!(duplicate["code"], "duplicate_submission");
    let conflict =
        non_retryable(infer_with(&state, &key, false, Some(&claim), "changed").await).await;
    assert_eq!(conflict["code"], "idempotency_conflict");
    release.notify_one();
    let original = non_retryable(first.await).await;
    assert_eq!(original["request_id"], duplicate["request_id"]);
    completion(&state, false, "failed").await;
    let reopened = Store::connect(&directory.path().join("completed.db"))
        .await
        .unwrap();
    let next = AppState::for_testing(reopened).await;
    let replay = non_retryable(infer_with(&next, &key, false, Some(&claim), "hi").await).await;
    assert_eq!(replay["request_id"], original["request_id"]);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(next.store.requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn failed_settlement_recovers_usage_without_cancellation_or_another_post() {
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    let upstream = serve(Router::new().fallback(post(move || {
        count.fetch_add(1, Ordering::SeqCst);
        async { axum::Json(reply()) }
    })))
    .await;
    let (state, key, directory) = setup(upstream).await;
    let path = directory.path().join("completed.db");
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER reject_success BEFORE UPDATE OF status ON requests WHEN NEW.status = 'success' BEGIN SELECT RAISE(FAIL,'injected'); END")
        .execute(&pool).await.unwrap();
    let claim = uuid::Uuid::new_v4().to_string();
    let detail = non_retryable(infer_with(&state, &key, false, Some(&claim), "hi").await).await;
    assert_eq!(detail["stage"], "settlement");
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM quota_reservations WHERE pending_settlement IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
    let duplicate = non_retryable(infer_with(&state, &key, false, Some(&claim), "hi").await).await;
    assert_eq!(duplicate["request_id"], detail["request_id"]);
    sqlx::query("DROP TRIGGER reject_success")
        .execute(&pool)
        .await
        .unwrap();
    completion(&state, true, "success").await;
    let row = &state.store.requests().await.unwrap()[0];
    assert_eq!((row.input_tokens, row.output_tokens), (3, 2));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let total: i64 = sqlx::query_scalar("SELECT SUM(tokens) FROM quota_usage")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(total, 5);
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM quota_reservations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn completion_reports_sse_terminal_outcome() {
    for terminal in [false, true] {
        let upstream = serve(Router::new().fallback(post(move || async move {
            let mut frames = "data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n".to_owned();
            if terminal {
                frames.push_str("data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n");
            }
            ([("content-type", "text/event-stream")], frames)
        }))).await;
        let (state, key, _directory) = setup(upstream).await;
        let response = infer(&state, &key, true).await;
        let _ = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        completion(
            &state,
            terminal,
            if terminal { "success" } else { "failed" },
        )
        .await;
    }
}

#[tokio::test]
async fn stream_settlement_disconnect_after_usage_keeps_one_priced_cancellation() {
    let upstream = serve(Router::new().fallback(post(|| async {
        let frames = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":7}}\n\n",
            "data: [DONE]\n\n"
        );
        ([("content-type", "text/event-stream")], frames)
    })))
    .await;
    let (state, key, _directory) = setup(upstream).await;
    let provider = state.store.providers().await.unwrap()[0].id;
    state
        .store
        .set_model_price(provider, "upstream-model", 1_000_000, 2_000_000, 0, 0)
        .await
        .unwrap();
    // Poll the real gateway body only through the usage frame. No TCP buffering
    // can advance its terminal write before we drop the downstream consumer.
    let mut body = infer(&state, &key, true)
        .await
        .into_body()
        .into_data_stream();
    loop {
        let frame = body.next().await.unwrap().unwrap();
        if String::from_utf8_lossy(&frame).contains("completion_tokens") {
            break;
        }
    }
    drop(body);
    completion(&state, false, "cancelled").await;
    let row = state.store.requests().await.unwrap().remove(0);
    let attempts = state.store.attempts(&row.id).await.unwrap();
    assert_eq!(attempts.len(), 1);
    let attempt = &attempts[0];
    assert_eq!(attempt.status, "cancelled");
    assert_eq!(
        (row.input_tokens, row.output_tokens, row.cost_micros),
        (3, 7, 17)
    );
    assert_eq!((attempt.input_tokens, attempt.output_tokens), (3, 7));
}

#[tokio::test]
async fn completion_is_not_emitted_at_sse_headers_and_drop_reports_cancelled() {
    let (frames, receiver) = tokio::sync::mpsc::channel::<String>(2);
    let receiver = std::sync::Arc::new(tokio::sync::Mutex::new(receiver));
    let upstream = serve(Router::new().fallback(post(move || {
        let receiver = receiver.clone();
        async move {
            let stream = async_stream::stream! {
                let mut receiver = receiver.lock().await;
                while let Some(frame) = receiver.recv().await {
                    yield Ok::<_, std::convert::Infallible>(frame);
                }
            };
            (
                [("content-type", "text/event-stream")],
                Body::from_stream(stream),
            )
        }
    })))
    .await;
    frames.send("data: {\"id\":\"x\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n".into()).await.unwrap();
    let (state, key, _directory) = setup(upstream).await;
    let response = infer(&state, &key, true).await;
    let mut body = response.into_body().into_data_stream();
    // The downstream's first frame can be the synthetic start. Wait until the
    // actual upstream delta has passed through before dropping the consumer.
    loop {
        let frame = body.next().await.unwrap().unwrap();
        if String::from_utf8_lossy(&frame).contains("partial") {
            break;
        }
    }
    assert!(
        state
            .store
            .plugin_kv_get("recorder", "last")
            .await
            .unwrap()
            .is_none()
    );
    drop(body);
    completion(&state, false, "cancelled").await;
}

#[tokio::test]
async fn stream_usage_survives_admission_eof_and_downstream_disconnects() {
    for phase in ["eof", "unpolled", "delta", "persist"] {
        let upstream = serve(Router::new().route("/v1/chat/completions", post(move || async move {
            let mut frames = String::new();
            if phase == "delta" {
                frames.push_str("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\n");
            }
            let choices = if phase == "eof" { json!([]) } else {
                json!([{"delta":{"content":"partial"},"finish_reason":"stop"}])
            };
            let data = json!({"choices":choices,"usage":{"prompt_tokens":3,"completion_tokens":2}});
            frames.push_str(&format!("data: {data}\n\n"));
            ([("content-type", "text/event-stream")], frames)
        }))).await;
        let (state, key, directory) = setup(upstream).await;
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite://{}",
            directory.path().join("completed.db").display()
        ))
        .await
        .unwrap();
        sqlx::query(
            "UPDATE provider_models SET input_price_micros=1000000,output_price_micros=2000000",
        )
        .execute(&pool)
        .await
        .unwrap();
        let response = if phase == "persist" {
            submit(
                &state,
                &key,
                None,
                "/v1/responses",
                json!({"model":"chat","input":"go","stream":true,"store":true}),
            )
            .await
        } else {
            infer(&state, &key, true).await
        };
        if phase == "eof" {
            assert_eq!(non_retryable(response).await["stage"], "stream_admission");
            completion(&state, false, "failed").await;
        } else {
            assert_eq!(response.status(), 200);
            let mut body = response.into_body().into_data_stream();
            if phase != "unpolled" {
                loop {
                    let frame = body.next().await.unwrap().unwrap();
                    if String::from_utf8_lossy(&frame).contains("partial") {
                        break;
                    }
                }
            }
            if phase == "persist" {
                let writer = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
                // All frames have arrived. Hold the Responses transaction
                // open at lock acquisition and drop the downstream reader.
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), body.next())
                        .await
                        .is_err()
                );
                drop(body);
                writer.rollback().await.unwrap();
            } else {
                drop(body);
            }
            completion(&state, false, "cancelled").await;
        }
        let row = &state.store.requests().await.unwrap()[0];
        assert_eq!(
            (row.input_tokens, row.output_tokens, row.cost_micros),
            (3, 2, 7),
            "{phase}"
        );
        let attempts = state.store.attempts(&row.id).await.unwrap();
        let last = attempts.last().unwrap();
        assert_eq!((last.input_tokens, last.output_tokens), (3, 2), "{phase}");
        let totals: (i64, i64) =
            sqlx::query_as("SELECT SUM(tokens), SUM(amount_micros) FROM quota_usage")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(totals, (5, 7), "{phase}");
    }
}

#[tokio::test]
async fn empty_stop_retry_charges_the_trailing_usage_frame_once() {
    let upstream = serve(Router::new()
        .route("/v1/chat/completions", post(|| async {
            Body::from_stream(async_stream::stream! {
                yield Ok::<_, std::convert::Infallible>(concat!(
                    "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":9}}\n\n",
                    "data: [DONE]\n\n"
                ));
                loop {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    yield Ok(": heartbeat\n\n");
                }
            })
        }))
        .route("/v1/responses", post(|| async {
            concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":4,\"output_tokens\":2}}}\n\n"
            )
        }))).await;
    let (state, key, _directory) = setup(upstream).await;
    let response = tokio::time::timeout(Duration::from_secs(5), infer(&state, &key, true))
        .await
        .expect("retry must not wait for HTTP EOF after [DONE]");
    assert_eq!(response.status(), 200);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("answer"));
    completion(&state, true, "success").await;
    let row = &state.store.requests().await.unwrap()[0];
    assert_eq!((row.input_tokens, row.output_tokens), (8, 11));
    let attempts = state.store.attempts(&row.id).await.unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(
        (attempts[0].input_tokens, attempts[0].output_tokens),
        (4, 9)
    );
    assert_eq!(
        state.store.key_panel_quota(1).await.unwrap()["token_limit_used"],
        19
    );
}

#[tokio::test]
async fn stream_start_and_failure_usage_are_billed_without_a_final_usage_event() {
    for (phase, status, output, cost) in [
        ("eof", "failed", 1, 15),
        ("disconnect", "cancelled", 1, 15),
        ("updated", "success", 4, 21),
        ("failed", "failed", 1, 12),
    ] {
        let protocol = if phase == "failed" {
            ProviderProtocol::OpenAIResponsesOnly
        } else {
            ProviderProtocol::Anthropic
        };
        let upstream = serve(Router::new().fallback(post(move || async move {
            let mut frames = if phase == "failed" {
                vec![json!({"type":"response.failed","response":{"status":"failed","usage":{"input_tokens":6,"output_tokens":1,"input_tokens_details":{"cached_tokens":2}}}})]
            } else {
                vec![json!({"type":"message_start","message":{"usage":{"input_tokens":3,"cache_read_input_tokens":2,"cache_creation_input_tokens":1,"output_tokens":1}}})]
            };
            if matches!(phase, "disconnect" | "updated") {
                frames.push(json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}));
            }
            if phase == "updated" {
                frames.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}));
                frames.push(json!({"type":"message_stop"}));
            }
            frames.into_iter().map(|frame| format!("data: {frame}\n\n")).collect::<String>()
        }))).await;
        let (state, key, directory) = setup_with_protocol(upstream, protocol).await;
        let pool = sqlx::SqlitePool::connect(&format!(
            "sqlite://{}",
            directory.path().join("completed.db").display()
        ))
        .await
        .unwrap();
        sqlx::query("UPDATE provider_models SET input_price_micros=1000000, output_price_micros=2000000, cache_read_price_micros=3000000, cache_write_price_micros=4000000")
            .execute(&pool).await.unwrap();
        let response = infer(&state, &key, true).await;
        if status == "failed" {
            assert_eq!(non_retryable(response).await["stage"], "stream_admission");
        } else {
            assert_eq!(response.status(), 200);
            let mut body = response.into_body().into_data_stream();
            while let Some(frame) = body.next().await {
                if String::from_utf8_lossy(&frame.unwrap()).contains("partial")
                    && phase == "disconnect"
                {
                    break;
                }
            }
        }
        completion(&state, status == "success", status).await;
        let row = &state.store.requests().await.unwrap()[0];
        assert_eq!(
            (row.input_tokens, row.output_tokens, row.cost_micros),
            (6, output, cost),
            "{phase}"
        );
        let totals: (i64, i64) =
            sqlx::query_as("SELECT SUM(tokens), SUM(amount_micros) FROM quota_usage")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(totals, (6 + output, cost), "{phase}");
    }
}

#[tokio::test]
async fn cancelling_while_provider_plugin_is_loading_releases_the_claim() {
    let (state, key, directory) = setup(serve(Router::new()).await).await;
    let output = json!({"body":reply()}).to_string();
    let wasm = wat::parse_str(format!(
        r#"(module (memory (export "memory") 1)
            (data (i32.const 0) {output:?})
            (func (export "handle") (param i32 i32) (result i64) i64.const {}))"#,
        output.len()
    ))
    .unwrap();
    install_guest(&state, "loader", wasm, "provider.fetch", "kv").await;
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite://{}",
        directory.path().join("completed.db").display()
    ))
    .await
    .unwrap();
    sqlx::query("UPDATE providers SET plugin_id = 'loader'")
        .execute(&pool)
        .await
        .unwrap();
    state.snapshots.refresh(&state.store).await.unwrap();

    let claim = uuid::Uuid::new_v4().to_string();
    let submit = || infer_with(&state, &key, false, Some(&claim), "hi");
    let loading = state.plugins.write().await;
    let mut pending = Box::pin(submit());
    // Wait for model admission before exercising the blocked runtime read.
    let id = tokio::select! {
        _ = &mut pending => panic!("plugin fetch must wait for the runtime"),
        result = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let id: Option<String> = sqlx::query_scalar(
                    "SELECT id FROM quota_reservations WHERE model_bound = 1"
                ).fetch_optional(&pool).await.unwrap();
                if let Some(id) = id { break id; }
                tokio::task::yield_now().await;
            }
        }) => result.unwrap(),
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    drop(pending);
    drop(loading);
    tokio::time::timeout(Duration::from_secs(5), async {
        while state
            .store
            .request_record(&id)
            .await
            .unwrap()
            .unwrap()
            .status
            != "cancelled"
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(state.store.attempts(&id).await.unwrap().is_empty());
    assert_eq!(submit().await.status(), 200);
    assert_eq!(
        non_retryable(submit().await).await["code"],
        "duplicate_submission"
    );
}

#[tokio::test]
async fn quota_denied_on_retry_keeps_the_billed_failure_for_replication() {
    let posts = Arc::new(AtomicUsize::new(0));
    let count = posts.clone();
    let upstream = serve(Router::new().fallback(post(move || {
        count.fetch_add(1, Ordering::SeqCst);
        async {
            concat!(
                "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":9}}\n\n",
                "data: [DONE]\n\n"
            )
        }
    }))).await;
    let (state, key, directory) = setup(upstream).await;
    let pool = sqlx::SqlitePool::connect(&format!(
        "sqlite://{}",
        directory.path().join("completed.db").display()
    ))
    .await
    .unwrap();
    // The lifetime limit also denies the second reservation across a minute boundary.
    sqlx::query("UPDATE client_keys SET rpm = 1, token_limit = 1025")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE provider_models SET input_price_micros=1000000,output_price_micros=2000000",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(infer(&state, &key, true).await.status(), 429);
    assert_eq!(posts.load(Ordering::SeqCst), 1);
    completion(&state, false, "failed").await;
    let row = &state.store.requests().await.unwrap()[0];
    assert_eq!(
        (row.input_tokens, row.output_tokens, row.cost_micros),
        (4, 9, 22)
    );
    let totals: (i64, i64) =
        sqlx::query_as("SELECT SUM(tokens), SUM(amount_micros) FROM quota_usage")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(totals, (13, 22));
    assert_eq!(infer(&state, &key, true).await.status(), 429);
    let rows = state.store.requests().await.unwrap();
    assert!(
        rows.iter()
            .any(|row| row.status == "quota_denied" && row.cost_micros == 0)
    );
    assert_eq!(posts.load(Ordering::SeqCst), 1);
}
