use axum::{Router, extract::State, routing::post};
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

#[derive(Clone, Default)]
struct Hits(Arc<Mutex<Vec<(String, String)>>>);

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

async fn dual_upstream(working: &'static str) -> (SocketAddr, Hits) {
    let hits = Hits::default();
    let handler = post(
        move |State(hits): State<Hits>, request: axum::extract::Request| async move {
            let path = request.uri().path().to_string();
            let secret = request
                .headers()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            hits.0.lock().unwrap().push((path.clone(), secret));
            if path.ends_with(working) {
                axum::Json(if working == "/responses" {
                    json!({"id":"resp_1","object":"response","status":"completed","model":"upstream-model","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"recovered"}]}],"usage":{"input_tokens":2,"output_tokens":1}})
                } else {
                    json!({"id":"chat_1","model":"upstream-model","choices":[{"index":0,"message":{"role":"assistant","content":"recovered"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}})
                })
                .into_response()
            } else {
                axum::http::StatusCode::NOT_FOUND.into_response()
            }
        },
    );
    let address = serve(Router::new().fallback(handler).with_state(hits.clone())).await;
    (address, hits)
}

use axum::response::IntoResponse;

// Keep the TempDir alive in the caller: dropping it deletes the SQLite files
// while pooled connections still reference them (disk I/O errors on Linux).
async fn store_with_route(
    db: &str,
    protocol: ProviderProtocol,
    address: SocketAddr,
) -> (Store, String, tempfile::TempDir) {
    store_with_prompt_rules(db, protocol, address, Default::default()).await
}

async fn store_with_prompt_rules(
    db: &str,
    protocol: ProviderProtocol,
    address: SocketAddr,
    rewrite: sepia_gateway::rewrite::RewriteConfig,
) -> (Store, String, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&directory.path().join(db)).await.unwrap();
    let provider = store
        .create_provider(
            NewProvider {
                name: "universal".into(),
                protocol,
                endpoint: format!("http://{address}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "first-secret",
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
            list_members: true,
            candidates: vec![],
            rewrite,
        })
        .await
        .unwrap();
    let key = store
        .create_client_key(UpsertClientKey {
            name: "test".into(),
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
        .plaintext;
    (store, key, directory)
}

async fn gateway(store: &Store) -> SocketAddr {
    serve(app(AppState::for_testing(store.clone()).await)).await
}

#[tokio::test]
async fn explicit_openai_endpoint_policy_applies_to_inference_and_probes() {
    for (policy, inbound, working, expected) in [
        (
            ProviderProtocol::OpenAIChatOnly,
            "/v1/responses",
            "/responses",
            vec!["/v1/chat/completions"],
        ),
        (
            ProviderProtocol::OpenAIResponsesOnly,
            "/v1/chat/completions",
            "/chat/completions",
            vec!["/v1/responses"],
        ),
        (
            ProviderProtocol::OpenAIChatFirst,
            "/v1/responses",
            "/responses",
            vec!["/v1/chat/completions", "/v1/responses"],
        ),
        (
            ProviderProtocol::OpenAIResponses,
            "/v1/chat/completions",
            "/chat/completions",
            vec!["/v1/responses", "/v1/chat/completions"],
        ),
    ] {
        let (upstream, hits) = dual_upstream(working).await;
        let (store, key, _directory) =
            store_with_route("endpoint-policy.db", policy, upstream).await;
        let address = gateway(&store).await;
        let client = reqwest::Client::new();
        let inbound_body = if inbound.ends_with("/responses") {
            json!({"model":"chat","input":"ping","store":false})
        } else {
            json!({"model":"chat","messages":[{"role":"user","content":"ping"}]})
        };
        let response = client
            .post(format!("http://{address}{inbound}"))
            .bearer_auth(&key)
            .json(&inbound_body)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status().is_success(),
            expected.len() == 2,
            "{policy:?}"
        );
        let paths: Vec<_> = std::mem::take(&mut *hits.0.lock().unwrap())
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        assert_eq!(paths, expected, "{policy:?}");

        let provider = &store.providers().await.unwrap()[0];
        store
            .bootstrap("admin", "test-admin-pass", "bootstrap", "bootstrap")
            .await
            .unwrap();
        let token = store.login("admin", "test-admin-pass").await.unwrap().0;
        let response = client
            .post(format!(
                "http://{address}/api/v1/providers/{}/probe",
                provider.id
            ))
            .header("cookie", format!("sepia_session={token}"))
            .json(&json!({"model":"upstream-model"}))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "{policy:?}: {}",
            response.status()
        );
        let value: Value = response.json().await.unwrap();
        assert_eq!(
            value["result"]["ok"],
            expected.len() == 2,
            "{policy:?}: {value}"
        );
        let paths: Vec<_> = hits
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(path, _)| path.clone())
            .collect();
        assert_eq!(paths, expected, "{policy:?}");
    }
}

#[tokio::test]
async fn persistent_reasoning_polls_native_background_and_replays_native_output() {
    use axum::{Json, http::HeaderMap, routing::get};
    let upstream = serve(Router::new()
        .route("/v1/responses", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer first-secret");
            assert_eq!(body["model"], "upstream-model");
            assert_eq!(body["reasoning"]["experimental"]["persistent"]["deadline"], "24h");
            assert_eq!(body["tools"], json!([{"type":"clock"}]));
            assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
            assert_eq!(body["background"], true);
            assert_eq!(body["store"], true);
            assert!(body.get("previous_response_id").is_none());
                let first = body["input"] == "first";
            if !first {
                assert_eq!(body["input"][1]["type"], "reasoning_deadline");
                assert_eq!(body["input"][2]["encrypted_content"], "sealed");
                assert_eq!(body["input"][3]["phase"], "final_answer");
            }
            Json(json!({"status":"queued","id":if first {"resp_first"} else {"resp_next"}}))
        }))
        .route("/v1/responses/{id}", get(|headers: HeaderMap, axum::extract::Path(id): axum::extract::Path<String>| async move {
            assert_eq!(headers["authorization"], "Bearer first-secret");
            Json(if id == "resp_first" {
                json!({"id":id,"status":"completed","output":[{"type":"reasoning_deadline","deadline":"2030-01-01T00:00:00Z"},{"type":"reasoning","summary":[],"encrypted_content":"sealed"},{"type":"message","id":"msg_first","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"answer"}]}],"usage":{"input_tokens":10,"output_tokens":20,"output_tokens_details":{"reasoning_tokens":15}}})
            } else {
                json!({"id":id,"status":"incomplete","output":[],"incomplete_details":{"reason":"reasoning_deadline_exceeded"}})
            })
        }))).await;
    let (store, key, _directory) = store_with_route(
        "persistent.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let client = reqwest::Client::new();
    let mut body = json!({"model":"chat","input":"first","background":true,"reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]});
    for expected in ["completed", "incomplete"] {
        let queued: Value = client
            .post(format!("http://{address}/v1/responses"))
            .bearer_auth(&key)
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(queued["status"], "queued");
        let id = queued["id"].as_str().unwrap();
        assert!(!matches!(id, "resp_first" | "resp_next"));
        let value = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let value: Value = client
                    .get(format!("http://{address}/v1/responses/{id}"))
                    .bearer_auth(&key)
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if !matches!(value["status"].as_str(), Some("queued" | "in_progress")) {
                    break value;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(value["status"], expected, "{value}");
        assert_eq!(queued["created_at"], value["created_at"]);
        assert!(value["created_at"].as_i64().unwrap() > 0);
        assert_eq!(value["completed_at"].is_i64(), expected == "completed");
        if expected == "completed" {
            assert_eq!(value["output"][0]["type"], "reasoning_deadline");
            assert_eq!(value["output"][1]["encrypted_content"], "sealed");
            assert_eq!(value["output"][2]["phase"], "final_answer");
            assert_eq!(
                value["usage"]["output_tokens_details"]["reasoning_tokens"],
                15
            );
        } else {
            assert_eq!(
                value["incomplete_details"]["reason"],
                "reasoning_deadline_exceeded"
            );
        }
        body["previous_response_id"] = id.into();
        body["input"] = "next".into();
    }
}

#[tokio::test]
async fn tool_arguments_survive_stored_native_previous_response() {
    use axum::Json;

    fn calls() -> Value {
        json!([
            {"type":"function_call","call_id":"a","name":"first"},
            {"type":"function_call","call_id":"b","name":"second","arguments":null},
            {"type":"function_call","call_id":"c","name":"third","arguments":{"x":1}},
            {"type":"function_call","call_id":"d","name":"fourth","arguments":"{}"}
        ])
    }

    let upstream = serve(Router::new().route(
        "/v1/responses",
        post(|Json(body): Json<Value>| async move {
            let output = if body["input"] == "start" {
                calls()
            } else {
                let input = body["input"].as_array().unwrap();
                assert_eq!(input.len(), 9);
                assert_eq!(&input[1..5], calls().as_array().unwrap());
                for (call, result) in input[1..5].iter().zip(&input[5..]) {
                    assert_eq!(result["call_id"], call["call_id"]);
                    assert_eq!(result["type"], "function_call_output");
                }
                json!([{"type":"message","role":"assistant",
                    "content":[{"type":"output_text","text":"continued"}]}])
            };
            Json(json!({"id":"resp_native","status":"completed","output":output}))
        }),
    ))
    .await;
    let (store, key, _directory) = store_with_route(
        "native-calls.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let client = reqwest::Client::new();
    let send = async |body: &Value| -> Value {
        client
            .post(format!("http://{address}/v1/responses"))
            .bearer_auth(&key)
            .json(body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    };
    let mut body = json!({
        "model":"chat","input":"start","tools":[{"type":"clock"}],
        "reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}
    });
    let first = send(&body).await;
    assert_eq!(first["output"], calls());
    body["previous_response_id"] = first["id"].clone();
    body["input"] = Value::Array(
        ["a", "b", "c", "d"]
            .map(|id| json!({"type":"function_call_output","call_id":id,"output":"ok"}))
            .into(),
    );
    let second = send(&body).await;
    assert_eq!(second["output"][0]["content"][0]["text"], "continued");
}

#[tokio::test]
async fn persistent_privacy_redacts_the_logged_and_sent_input_and_rechecks_history() {
    use axum::Json;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let captured = sent.clone();
    let upstream = serve(Router::new().route("/v1/responses", post(move |Json(body): Json<Value>| {
        let mut captured = captured.lock().unwrap();
        let text = body["input"].clone();
        captured.push(body);
        let attempt = captured.len();
        async move {
            if attempt == 1 {
                return axum::http::StatusCode::UNAUTHORIZED.into_response();
            }
            let output = if attempt == 2 {
                json!([
                    {"type":"reasoning_deadline","deadline":"2030-01-01T00:00:00Z"},
                    {"type":"reasoning","summary":[{"type":"summary_text","text":text}],"encrypted_content":"sealed"},
                    {"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":text}]}
                ])
            } else {
                json!([])
            };
            Json(json!({"id":"resp_test","status":"completed","output":output,"usage":{"input_tokens":2,"output_tokens":1}})).into_response()
        }
    }))).await;
    let (store, key, _directory) = store_with_route(
        "persistent-privacy.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let provider = store.providers().await.unwrap().remove(0);
    store
        .add_provider_key(
            provider.id,
            &uuid::Uuid::new_v4().to_string(),
            None,
            None,
            &KeyStore::testing(),
        )
        .await
        .unwrap();
    store
        .set_setting("privacy_enabled", &json!(true))
        .await
        .unwrap();
    store.set_setting("log_bodies", &json!(true)).await.unwrap();
    let address = gateway(&store).await;
    let client = reqwest::Client::new();
    let post = |body: Value| {
        client
            .post(format!("http://{address}/v1/responses"))
            .bearer_auth(&key)
            .json(&body)
    };
    let email = "alice@example.com";
    let first: Value = post(json!({
        "model":"chat", "input":email, "tools":[{"type":"clock"}],
        "reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}
    }))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    let record = &store.requests().await.unwrap()[0];
    assert_eq!(
        record.privacy,
        Some(json!({"decision":"redact","findings":{"email":1}}))
    );
    let (logged, _) = store.request_bodies(&record.id).await.unwrap().unwrap();
    assert!(logged.contains("<email_") && !logged.contains(email));
    let submitted = sent.lock().unwrap()[0].clone();
    assert_eq!(sent.lock().unwrap()[1], submitted);
    assert!(
        !submitted.to_string().contains(email),
        "redacted log, plaintext upstream"
    );
    let placeholder = submitted["input"].as_str().unwrap();
    assert!(placeholder.starts_with("<email_") && logged.contains(placeholder));
    assert_eq!(first["output"][1]["summary"][0]["text"], email);
    assert_eq!(first["output"][2]["content"][0]["text"], email);
    let stored = store.response(1, &record.id).await.unwrap().unwrap();
    assert_eq!(stored.output_items[1]["summary"][0]["text"], placeholder);
    assert_eq!(stored.output_items[2]["content"][0]["text"], placeholder);
    assert!(!stored.request_json.to_string().contains(email));
    assert!(!stored.response_json.unwrap().to_string().contains(email));
    let (_, response_log) = store.request_bodies(&record.id).await.unwrap().unwrap();
    assert!(!response_log.unwrap().contains(email));

    // The replayed deadline alone selects the native path on the next turn.
    post(json!({
        "model":"chat", "previous_response_id":first["id"],
        "input":[
            {"type":"function_call","call_id":"c","name":"send","arguments":json!({"to":email}).to_string()},
            {"type":"function_call_output","call_id":"c","output":[{"type":"input_text","text":email}]}
        ],
        "tools":[{"type":"clock"},{"type":"function","name":"send","description":email,
                  "parameters":{"type":"object","description":email},"strict":true}],
        "tool_choice":{"type":"function","name":"send","note":email},
        "reasoning":{"summary":"auto","note":email}, "include":[email], "user":email
    })).send().await.unwrap().error_for_status().unwrap();
    let replay = &sent.lock().unwrap()[2];
    assert!(!replay.to_string().contains(email));
    assert_eq!(replay["input"][0]["content"][0]["text"], placeholder);
    assert_eq!(replay["input"][1]["type"], "reasoning_deadline");
    assert_eq!(replay["input"][2]["encrypted_content"], "sealed");
    assert_eq!(replay["input"][2]["summary"][0]["text"], placeholder);
    assert_eq!(replay["input"][3]["phase"], "final_answer");
    assert_eq!(
        replay["input"][4]["arguments"],
        json!({"to":placeholder}).to_string()
    );
    assert_eq!(replay["input"][5]["output"][0]["text"], placeholder);
    assert_eq!(replay["tools"][0]["type"], "clock");
    assert_eq!(replay["tools"][1]["strict"], true);
    assert_eq!(replay["tools"][1]["parameters"]["description"], placeholder);
    assert_eq!(replay["tool_choice"]["note"], placeholder);
    assert_eq!(replay["reasoning"]["note"], placeholder);
    assert_eq!(
        replay["include"],
        json!([placeholder, "reasoning.encrypted_content"])
    );
    assert_eq!(replay["user"], placeholder);
}

#[tokio::test]
async fn persistent_privacy_blocks_native_only_findings_before_submission() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) = store_with_route(
        "persistent-block.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    store
        .set_setting("privacy_enabled", &json!(true))
        .await
        .unwrap();
    store
        .set_setting("privacy_action", &json!("block"))
        .await
        .unwrap();
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/responses"))
        .bearer_auth(key)
        .json(&json!({
            "model":"chat","input":[{"type":"reasoning_deadline","note":"alice@example.com"}],
            "tools":[{"type":"clock"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert!(hits.0.lock().unwrap().is_empty());
}

async fn assert_persistent_privacy_blocks(cases: &[(&str, Value, &str)]) {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) = store_with_route(
        "persistent-unsafe.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    store
        .set_setting("privacy_enabled", &json!(true))
        .await
        .unwrap();
    let client = reqwest::Client::new();
    for action in ["redact", "block"] {
        store
            .set_setting("privacy_action", &json!(action))
            .await
            .unwrap();
        let address = gateway(&store).await;
        for (case, item, reason) in cases {
            let response = client
                .post(format!("http://{address}/v1/responses"))
                .bearer_auth(&key)
                .json(&json!({
                    "model":"chat", "input":[item], "tools":[{"type":"clock"}],
                    "reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400, "{action} {case}");
            let error: Value = response.json().await.unwrap();
            assert_eq!(
                error["error"]["message"],
                format!("request blocked by the privacy policy: {reason}"),
                "{action} {case}"
            );
            assert!(hits.0.lock().unwrap().is_empty(), "{action} {case}");
        }
    }
}

#[tokio::test]
async fn persistent_privacy_blocks_split_summary_unsafe_arguments_and_data_uri_before_upstream() {
    // Valid 1x1 PNG with a private ancillary chunk whose Base64 matches CnMobile.
    let image = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADXBySXYA/13800138000/AAAktXmbAAAAAxJREFUeJxjYGBgAAAABAAB9hc4VQAAAABJRU5ErkJggg==";
    assert_persistent_privacy_blocks(&[
        (
            "split summary",
            json!({"type":"reasoning","summary":[
                {"type":"summary_text","text":"alice@"},{"type":"summary_text","text":"example.com"}
            ]}),
            "email (1)",
        ),
        (
            "number",
            json!({"type":"function_call","call_id":"c","name":"send",
                "arguments":r#"{"n":13800138000}"#}),
            "cn_mobile (1)",
        ),
        (
            "object key",
            json!({"type":"function_call","call_id":"c","name":"send",
                "arguments":r#"{"alice@example.com":1}"#}),
            "email (1)",
        ),
        (
            "data URI",
            json!({"role":"user","content":[
                {"type":"input_image","image_url":image}
            ]}),
            "cn_mobile (1)",
        ),
    ])
    .await;
}

#[tokio::test]
async fn persistent_privacy_rejects_malformed_escaped_arguments_before_upstream() {
    let cases = [
        ("truncated object", r#"{"to":"alice\u0040example.com""#),
        (
            "unpaired surrogate",
            r#"{"to":"alice\u0040example.com\uD800"}"#,
        ),
        ("invalid key", r#"{"\uD800":true}"#),
        ("no visible finding", "[] trailing"),
    ]
    .map(|(case, raw)| {
        (
            case,
            json!({"type":"function_call","call_id":"c","name":"send","arguments":raw}),
            "invalid function call arguments",
        )
    });
    assert_persistent_privacy_blocks(&cases).await;
}

#[tokio::test]
async fn persistent_privacy_rejects_sensitive_media_references_before_upstream() {
    // The default policy enables all built-in categories, including URLs.
    let cases = [
        (
            "input_image",
            "image_url",
            "https://cdn.example.org/a.png",
            "url (1)",
        ),
        (
            "input_file",
            "file_url",
            "https://cdn.example.org/b.pdf",
            "url (1)",
        ),
        ("input_file", "file_id", "file-13800138000", "cn_mobile (1)"),
    ]
    .map(|(kind, field, value, reason)| {
        (
            field,
            json!({"role":"user","content":[{"type":kind,(field):value}]}),
            reason,
        )
    });
    assert_persistent_privacy_blocks(&cases).await;
}

#[tokio::test]
async fn persistent_privacy_restores_escaped_tool_arguments_on_echo() {
    use axum::Json;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let captured = sent.clone();
    let upstream = serve(Router::new().route(
        "/v1/responses",
        post(move |Json(body): Json<Value>| {
            let call = body["input"][0].clone();
            captured.lock().unwrap().push(call["arguments"].clone());
            async move {
                Json(
                    json!({"id":"resp_echo","status":"completed","output":[call],
                        "usage":{"input_tokens":2,"output_tokens":1}}),
                )
            }
        }),
    ))
    .await;
    let (store, key, _directory) = store_with_route(
        "persistent-echo.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let label = "tag \"first\"\\path\nsecond";
    let rules = json!([{"kind":"account","pattern":regex::escape(label)}]);
    sepia_gateway::privacy::validate_setting("privacy_custom_rules", &rules).unwrap();
    store
        .set_setting("privacy_custom_rules", &rules)
        .await
        .unwrap();
    store
        .set_setting("privacy_enabled", &json!(true))
        .await
        .unwrap();

    let original = json!({"label":label,"to":"alice@example.com"});
    let address = gateway(&store).await;
    let reply: Value = reqwest::Client::new()
        .post(format!("http://{address}/v1/responses"))
        .bearer_auth(&key)
        .json(&json!({
            "model":"chat","input":[{"type":"function_call","call_id":"c","name":"send",
                "arguments":original.to_string()}],
            "tools":[{"type":"clock"}],
            "reasoning":{"experimental":{"persistent":{"deadline":"24h"}}}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 1);
    let redacted: Value = serde_json::from_str(sent[0].as_str().unwrap()).unwrap();
    assert!(redacted["label"].as_str().unwrap().starts_with("<account_"));
    assert!(redacted["to"].as_str().unwrap().starts_with("<email_"));
    let echoed = reply["output"][0]["arguments"].as_str().unwrap();
    assert_eq!(serde_json::from_str::<Value>(echoed).unwrap(), original);
}

#[tokio::test]
async fn persistent_reasoning_never_reaches_dual_endpoint_channels() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) = store_with_route(
        "persistent-strict.db",
        ProviderProtocol::OpenAIResponses,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new().post(format!("http://{address}/v1/responses")).bearer_auth(key)
        .json(&json!({"model":"chat","input":"ping","reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},"tools":[{"type":"clock"}]}))
        .send().await.unwrap();
    assert!(!response.status().is_success());
    assert!(hits.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn deepseek_chat_reasoning_survives_tool_round_trip_via_responses() {
    use axum::Json;
    let upstream = serve(Router::new().route("/v1/chat/completions", post(|Json(body): Json<Value>| async move {
        if body["messages"].as_array().unwrap().len() > 1 {
            assert_eq!(body["messages"][1]["reasoning_content"], "Check weather");
            assert_eq!(body["messages"][1]["tool_calls"][0]["id"], "weather_1");
            assert_eq!(body["messages"][2]["tool_call_id"], "weather_1");
            return Json(json!({"choices":[{"message":{"reasoning_content":"Use result","content":"Sunny"},"finish_reason":"stop"}]})).into_response();
        }
        let frames = [
            json!({"choices":[{"delta":{"reasoning_content":"Check "}}]}),
            json!({"choices":[{"delta":{"reasoning_content":"weather"}}]}),
            json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"weather_1","function":{"name":"weather","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}),
        ];
        let stream: String = frames.iter().map(|frame| format!("data: {frame}\n\n")).collect();
        ([ ("content-type", "text/event-stream") ], stream).into_response()
    }))).await;
    let (store, key, _directory) = store_with_route(
        "deepseek-chat.db",
        ProviderProtocol::OpenAIChatOnly,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let client = reqwest::Client::new();
    let url = format!("http://{address}/v1/responses");
    let tools = json!([{"type":"function","name":"weather","parameters":{"type":"object"}}]);
    let sse = client
        .post(&url)
        .bearer_auth(&key)
        .json(&json!({"model":"chat","input":"Weather?","tools":tools,"stream":true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let events: Vec<Value> = sse
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let terminal = &events.last().unwrap()["response"];
    assert_eq!(terminal["status"], "completed");
    assert_eq!(terminal["output"][0]["content"][0]["text"], "Check weather");
    assert_eq!(terminal["output"][1]["call_id"], "weather_1");
    let next: Value = client.post(url).bearer_auth(key).json(&json!({"model":"chat","previous_response_id":terminal["id"],"input":[{"type":"function_call_output","call_id":"weather_1","output":"sunny"}],"tools":tools})).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(next["output"][0]["content"][0]["type"], "reasoning_text");
    assert_eq!(next["output"][0]["content"][0]["text"], "Use result");
    assert_eq!(next["output"][1]["content"][0]["text"], "Sunny");
}

#[tokio::test]
async fn deepseek_responses_reasoning_streams_as_chat_reasoning_without_duplication() {
    use axum::Json;
    let upstream = serve(Router::new().route("/v1/responses", post(|Json(body): Json<Value>| async move {
        assert_eq!(body["input"][1]["content"][0]["text"], "Earlier reasoning");
        assert_eq!(body["input"][1]["type"], "reasoning");
        assert_eq!(body["input"][2]["content"][0]["text"], "Earlier answer");
        let reasoning = json!({"id":"rs_up","type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"Think first"}]});
        let frames = [
            json!({"type":"response.reasoning_text.delta","output_index":0,"delta":"Think "}),
            json!({"type":"response.reasoning_text.delta","output_index":0,"delta":"first"}),
            json!({"type":"response.reasoning_text.done","output_index":0,"text":"Think first"}),
            json!({"type":"response.output_item.done","output_index":0,"item":reasoning}),
            json!({"type":"response.output_text.delta","output_index":1,"delta":"Answer"}),
            json!({"type":"response.completed","response":{"status":"completed","output":[reasoning]}}),
        ];
        let stream: String = frames.iter().map(|frame| format!("data: {frame}\n\n")).collect();
        ([ ("content-type", "text/event-stream") ], stream).into_response()
    }))).await;
    let (store, key, _directory) = store_with_route(
        "deepseek-responses.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let body = reqwest::Client::new().post(format!("http://{address}/v1/chat/completions")).bearer_auth(key)
        .json(&json!({"model":"chat","stream":true,"messages":[{"role":"user","content":"First"},{"role":"assistant","reasoning_content":"Earlier reasoning","content":"Earlier answer"},{"role":"user","content":"Next"}]}))
        .send().await.unwrap().error_for_status().unwrap().text().await.unwrap();
    let deltas: Vec<Value> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let field = |key: &str| {
        deltas
            .iter()
            .filter_map(|frame| frame["choices"][0]["delta"][key].as_str())
            .collect::<String>()
    };
    assert_eq!(field("reasoning_content"), "Think first");
    assert_eq!(field("content"), "Answer");
}

#[tokio::test]
async fn anthropic_fake_stream_preserves_parallel_tool_calls_in_chat_sse() {
    use axum::Json;
    let upstream = serve(Router::new().route(
        "/v1/messages",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(body["stream"], false);
            Json(json!({
                "id":"msg_1","model":"upstream-model","role":"assistant","type":"message",
                "content":[
                    {"type":"tool_use","id":"a","name":"first","input":{"x":1}},
                    {"type":"text","text":"Also checking the second item."},
                    {"type":"tool_use","id":"b","name":"second","input":{"x":2}}
                ],
                "stop_reason":"tool_use","usage":{"input_tokens":2,"output_tokens":1}
            }))
        }),
    ))
    .await;
    let (store, key, _directory) =
        store_with_route("fake-stream.db", ProviderProtocol::Anthropic, upstream).await;
    store
        .set_setting("anthropic_fake_stream", &json!(true))
        .await
        .unwrap();
    let address = gateway(&store).await;
    let body = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(key)
        .json(&json!({"model":"chat","stream":true,"messages":[{"role":"user","content":"Check both"}]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let frames: Vec<Value> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let mut tool_indices = Vec::new();
    let mut calls = Vec::new();
    for tool in frames
        .iter()
        .filter_map(|frame| frame["choices"][0]["delta"]["tool_calls"].as_array())
        .flatten()
    {
        let function = &tool["function"];
        tool_indices.push(tool["index"].as_u64().unwrap());
        calls.push((
            tool["id"].as_str().unwrap(),
            function["name"].as_str().unwrap(),
            serde_json::from_str::<Value>(function["arguments"].as_str().unwrap()).unwrap(),
        ));
    }
    assert_eq!(tool_indices, [0, 1]);
    assert_eq!(
        calls,
        [
            ("a", "first", json!({"x":1})),
            ("b", "second", json!({"x":2}))
        ]
    );
}

#[tokio::test]
async fn responses_tool_arguments_stream_to_chat_once_per_call() {
    let item = |id: &str, arguments: &str| json!({"type":"function_call","call_id":id,"name":"f","arguments":arguments});
    let first = r#"{"x":1}"#;
    let second = r#"{"x":2}"#;
    let frames = [
        json!({"type":"response.output_item.added","output_index":2,"item":item("a","")}),
        json!({"type":"response.output_item.added","output_index":3,"item":item("b","")}),
        json!({"type":"response.function_call_arguments.delta","output_index":2,"delta":"{\"x\":"}),
        json!({"type":"response.function_call_arguments.done","output_index":3,"arguments":second}),
        json!({"type":"response.function_call_arguments.delta","output_index":3,"delta":"{\"x\":"}),
        json!({"type":"response.function_call_arguments.delta","output_index":3,"delta":"2}"}),
        json!({"type":"response.function_call_arguments.done","output_index":2,"arguments":first}),
        json!({"type":"response.output_item.done","output_index":2,"item":item("a",first)}),
        json!({"type":"response.output_item.done","output_index":3,"item":item("b",second)}),
        json!({"type":"response.completed","response":{"status":"completed","output":[item("a",first),item("b",second)]}}),
    ];
    let upstream = serve(Router::new().route(
        "/v1/responses",
        post(move || async move {
            let stream: String = frames
                .iter()
                .map(|frame| format!("data: {frame}\n\n"))
                .collect();
            ([("content-type", "text/event-stream")], stream)
        }),
    ))
    .await;
    let (store, key, _directory) = store_with_route(
        "responses-tools.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let body = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(key)
        .json(&json!({"model":"chat","stream":true,"messages":[{"role":"user","content":"Hi"}]}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let chunks: Vec<Value> = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    let mut arguments = [String::new(), String::new()];
    for call in chunks
        .iter()
        .filter_map(|chunk| chunk["choices"][0]["delta"]["tool_calls"].as_array())
        .flatten()
    {
        let index = call["index"].as_u64().unwrap() as usize;
        arguments[index].push_str(call["function"]["arguments"].as_str().unwrap());
    }
    assert_eq!(arguments, [first, second]);
    assert!(
        chunks
            .iter()
            .any(|chunk| chunk["choices"][0]["finish_reason"] == "tool_calls")
    );
}

#[tokio::test]
async fn chat_request_retries_to_responses_on_responses_only_upstream() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) =
        store_with_route("chat-to-responses.db", ProviderProtocol::OpenAI, upstream).await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&json!({"model":"chat","messages":[{"role":"user","content":"Hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "recovered"
    );
    let paths: Vec<String> = hits
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, vec!["/v1/chat/completions", "/v1/responses"]);
    let requests = store.requests().await.unwrap();
    assert_eq!(requests[0].status, "success");
    assert_eq!(requests[0].route.as_deref(), Some("chat"));
    let attempts = store.attempts(&requests[0].id).await.unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].status, "retry");
    assert!(
        attempts[0]
            .error
            .as_deref()
            .unwrap()
            .contains("chat/completions")
    );
    assert_eq!(attempts[1].status, "success");
}

#[tokio::test]
async fn responses_request_retries_to_chat_on_chat_only_upstream() {
    let (upstream, hits) = dual_upstream("/chat/completions").await;
    let (store, key, _directory) =
        store_with_route("responses-to-chat.db", ProviderProtocol::OpenAI, upstream).await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/responses"))
        .bearer_auth(&key)
        .json(&json!({"model":"chat","input":"Hello","store":false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let value = response.json::<Value>().await.unwrap();
    assert_eq!(value["status"], "completed");
    assert_eq!(value["output"][0]["content"][0]["text"], "recovered");
    let paths: Vec<String> = hits
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, vec!["/v1/responses", "/v1/chat/completions"]);
    let requests = store.requests().await.unwrap();
    assert_eq!(requests[0].status, "success");
    let attempts = store.attempts(&requests[0].id).await.unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].status, "retry");
    assert_eq!(attempts[1].status, "success");
}

#[tokio::test]
async fn responses_request_targets_responses_endpoint_first_when_available() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) =
        store_with_route("responses-direct.db", ProviderProtocol::OpenAI, upstream).await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/responses"))
        .bearer_auth(&key)
        .json(&json!({"model":"chat","input":"Hello","store":false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let paths: Vec<String> = hits
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, vec!["/v1/responses"]);
}

#[tokio::test]
async fn anthropic_request_converts_to_responses_when_chat_unavailable() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) = store_with_route(
        "anthropic-to-responses.db",
        ProviderProtocol::OpenAI,
        upstream,
    )
    .await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/messages"))
        .header("x-api-key", &key)
        .header("anthropic-version", "2023-06-01")
        .json(
            &json!({"model":"chat","messages":[{"role":"user","content":"Hello"}],"max_tokens":32}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let value = response.json::<Value>().await.unwrap();
    assert_eq!(value["content"][0]["text"], "recovered");
    assert_eq!(value["stop_reason"], "end_turn");
    let paths: Vec<String> = hits
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, vec!["/v1/chat/completions", "/v1/responses"]);
}

#[tokio::test]
async fn gemini_request_converts_to_responses_when_chat_unavailable() {
    let (upstream, hits) = dual_upstream("/responses").await;
    let (store, key, _directory) =
        store_with_route("gemini-to-responses.db", ProviderProtocol::OpenAI, upstream).await;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/models/chat:generateContent"))
        .header("x-goog-api-key", &key)
        .json(&json!({"contents":[{"role":"user","parts":[{"text":"Hello"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let value = response.json::<Value>().await.unwrap();
    assert_eq!(
        value["candidates"][0]["content"]["parts"][0]["text"],
        "recovered"
    );
    let paths: Vec<String> = hits
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, vec!["/v1/chat/completions", "/v1/responses"]);
}

#[tokio::test]
async fn authentication_failures_rotate_keys_before_switching_endpoint() {
    let hits = Hits::default();
    let handler = post(
        |State(hits): State<Hits>, request: axum::extract::Request| async move {
            let path = request.uri().path().to_string();
            let secret = request
                .headers()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            hits.0.lock().unwrap().push((path.clone(), secret.clone()));
            if path.ends_with("/responses") && secret == "Bearer second-secret" {
                axum::Json(json!({"id":"resp_1","object":"response","status":"completed","model":"upstream-model","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"recovered"}]}],"usage":{"input_tokens":2,"output_tokens":1}})).into_response()
            } else {
                axum::http::StatusCode::UNAUTHORIZED.into_response()
            }
        },
    );
    let upstream = serve(Router::new().fallback(handler).with_state(hits.clone())).await;
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&directory.path().join("auth-rotation.db"))
        .await
        .unwrap();
    let keys = KeyStore::testing();
    let provider = store
        .create_provider(
            NewProvider {
                name: "universal".into(),
                protocol: ProviderProtocol::OpenAI,
                endpoint: format!("http://{upstream}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "first-secret",
            &[],
            &keys,
        )
        .await
        .unwrap();
    store
        .add_provider_key(provider.id, "second-secret", None, None, &keys)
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
            list_members: true,
            candidates: vec![],
            rewrite: Default::default(),
        })
        .await
        .unwrap();
    store.set_setting("max_attempts", &json!(4)).await.unwrap();
    let key = store
        .create_client_key(UpsertClientKey {
            name: "test".into(),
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
        .plaintext;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&json!({"model":"chat","messages":[{"role":"user","content":"Hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let seen = hits.0.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![
            (
                "/v1/chat/completions".to_string(),
                "Bearer first-secret".to_string()
            ),
            (
                "/v1/chat/completions".to_string(),
                "Bearer second-secret".to_string()
            ),
            (
                "/v1/responses".to_string(),
                "Bearer first-secret".to_string()
            ),
            (
                "/v1/responses".to_string(),
                "Bearer second-secret".to_string()
            ),
        ]
    );
}

#[tokio::test]
async fn failing_both_endpoints_advances_to_next_candidate() {
    let (broken, _) = dual_upstream("/none").await;
    let success = serve(Router::new().fallback(post(|| async {
        axum::Json(json!({"id":"chat_1","model":"upstream-model","choices":[{"index":0,"message":{"role":"assistant","content":"recovered"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}))
    })))
    .await;
    let directory = tempfile::tempdir().unwrap();
    let store = Store::connect(&directory.path().join("both-fail.db"))
        .await
        .unwrap();
    let keys = KeyStore::testing();
    let first = store
        .create_provider(
            NewProvider {
                name: "broken".into(),
                protocol: ProviderProtocol::OpenAI,
                endpoint: format!("http://{broken}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "upstream-secret",
            &[],
            &keys,
        )
        .await
        .unwrap()
        .id;
    let second = store
        .create_provider(
            NewProvider {
                name: "healthy".into(),
                protocol: ProviderProtocol::OpenAI,
                endpoint: format!("http://{success}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "upstream-secret",
            &[],
            &keys,
        )
        .await
        .unwrap()
        .id;
    store
        .create_route(NewRoute {
            slug: "chat".into(),
            name: "chat".into(),
            description: String::new(),
            patterns: vec!["chat".into()],
            provider_id: first,
            model: "upstream-model".into(),
            is_default: true,
            list_members: true,
            candidates: vec![
                (first, "upstream-model".into()),
                (second, "upstream-model".into()),
            ],
            rewrite: Default::default(),
        })
        .await
        .unwrap();
    let key = store
        .create_client_key(UpsertClientKey {
            name: "test".into(),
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
        .plaintext;
    let address = gateway(&store).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(&key)
        .json(&json!({"model":"chat","messages":[{"role":"user","content":"Hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "recovered"
    );
    let requests = store.requests().await.unwrap();
    let attempts = store.attempts(&requests[0].id).await.unwrap();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0].status, "retry");
    assert!(
        attempts[0]
            .error
            .as_deref()
            .unwrap()
            .contains("chat/completions")
    );
    assert_eq!(attempts[1].status, "retry");
    assert!(attempts[1].error.as_deref().unwrap().contains("responses"));
    assert_eq!(attempts[2].status, "success");
}

#[tokio::test]
async fn cooled_key_does_not_repeat_the_unauthorized_key_before_fallback() {
    let hits = Hits::default();
    let upstream = serve(Router::new().fallback(post(
        |State(hits): State<Hits>, request: axum::extract::Request| async move {
            let path = request.uri().path().to_string();
            let secret = request.headers()["authorization"].to_str().unwrap().to_string();
            hits.0.lock().unwrap().push((path, secret.clone()));
            if secret == "Bearer healthy" {
                axum::Json(json!({"id":"ok","model":"upstream-model","choices":[{"index":0,"message":{"role":"assistant","content":"fallback"},"finish_reason":"stop"}]})).into_response()
            } else {
                axum::http::StatusCode::UNAUTHORIZED.into_response()
            }
        },
    )).with_state(hits.clone())).await;
    let (store, key, _directory) =
        store_with_route("cooled-auth.db", ProviderProtocol::OpenAI, upstream).await;
    let first = store.providers().await.unwrap().remove(0);
    store
        .add_provider_key(first.id, "unauthorized", None, None, &KeyStore::testing())
        .await
        .unwrap();
    let healthy = store
        .create_provider(
            NewProvider {
                name: "healthy".into(),
                protocol: ProviderProtocol::OpenAI,
                endpoint: format!("http://{upstream}"),
                models: vec!["upstream-model".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "healthy",
            &[],
            &KeyStore::testing(),
        )
        .await
        .unwrap();
    let route = store.routes().await.unwrap().remove(0);
    store
        .update_route(
            route.id,
            sepia_gateway::updates::RouteUpdate {
                slug: &route.slug,
                name: &route.name,
                description: &route.description,
                patterns: &route.patterns,
                is_default: true,
                list_members: true,
                enabled: true,
                candidates: &[
                    (first.id, "upstream-model".into()),
                    (healthy.id, "upstream-model".into()),
                ],
                strategy: None,
                weights: None,
                rewrite: &Default::default(),
            },
        )
        .await
        .unwrap();
    let state = AppState::for_testing(store.clone()).await;
    let cooled = store.provider_keys(first.id).await.unwrap()[0].id;
    state
        .key_health
        .lock()
        .await
        .cooldowns
        .insert(cooled, chrono::Utc::now() + chrono::Duration::minutes(1));
    let address = serve(app(state)).await;
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/chat/completions"))
        .bearer_auth(key)
        .json(&json!({"model":"chat","messages":[{"role":"user","content":"Hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["choices"][0]["message"]["content"],
        "fallback"
    );
    assert_eq!(
        *hits.0.lock().unwrap(),
        vec![
            ("/v1/chat/completions".into(), "Bearer unauthorized".into()),
            ("/v1/responses".into(), "Bearer unauthorized".into()),
            ("/v1/chat/completions".into(), "Bearer healthy".into()),
        ]
    );
}

#[tokio::test]
async fn invalid_protocol_shapes_record_each_attempt_and_retain_failover() {
    for recover in [false, true] {
        let upstream = serve(Router::new().fallback(post(
            move |request: axum::extract::Request| async move {
                axum::Json(if recover && request.uri().path().ends_with("/responses") {
                    json!({"id":"recovered","model":"upstream-model","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"recovered"}]}]})
                } else { json!({}) })
            },
        ))).await;
        let (store, key, _directory) =
            store_with_route("shape.db", ProviderProtocol::OpenAI, upstream).await;
        let address = gateway(&store).await;
        let response = reqwest::Client::new()
            .post(format!("http://{address}/v1/chat/completions"))
            .bearer_auth(key)
            .json(&json!({"model":"chat","messages":[{"role":"user","content":"hi"}]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), if recover { 200 } else { 503 });
        let requests = store.requests().await.unwrap();
        let attempts = store.attempts(&requests[0].id).await.unwrap();
        assert_eq!(
            attempts.len(),
            2,
            "every HTTP 200 decode failure must be visible"
        );
        assert_eq!(attempts[0].status, "retry");
        assert_eq!(attempts[0].model, "upstream-model");
        assert!(attempts[0].provider_id.is_some());
        let error = attempts[0].error.as_deref().unwrap();
        assert!(error.contains("missing completion choice"), "{error}");
        assert!(error.contains("chat/completions"), "{error}");
        if recover {
            assert_eq!(attempts[1].status, "success");
            assert_eq!(requests[0].status, "success");
        } else {
            let error = attempts[1].error.as_deref().unwrap();
            assert!(error.contains("missing response output"), "{error}");
            assert!(error.contains("responses"), "{error}");
            assert_eq!(requests[0].status, "failed");
            assert!(!requests[0].errors.is_empty());
        }
    }
}

#[tokio::test]
async fn persistent_rewrites_native_system_parts_once() {
    use axum::Json;
    use sepia_gateway::rewrite::{PromptReplaceRule, RewriteConfig};
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sent = captured.clone();
    let upstream = serve(Router::new().route(
        "/v1/responses",
        post(move |Json(body): Json<Value>| {
            sent.lock().unwrap().push(body);
            async {
                Json(json!({"id":"up","model":"upstream-model","status":"completed","output":[]}))
            }
        }),
    ))
    .await;
    let (store, key, _directory) = store_with_prompt_rules(
        "prompt.db",
        ProviderProtocol::OpenAIResponsesOnly,
        upstream,
        RewriteConfig {
            prompt_replace: vec![PromptReplaceRule {
                pattern: "word".into(),
                replacement: "word!".into(),
            }],
            ..Default::default()
        },
    )
    .await;
    let address = gateway(&store).await;
    for top in [false, true] {
        let mut body = json!({
            "model":"chat","tools":[{"type":"clock"}],
            "reasoning":{"experimental":{"persistent":{"deadline":"24h"}}},
            "input":[{"role":"system","content":"word"},
                {"type":"message","role":"developer","content":[{"type":"input_text","text":"word"}]},
                {"role":"user","content":"word"}]
        });
        if top {
            body["instructions"] = "word".into();
        }
        reqwest::Client::new()
            .post(format!("http://{address}/v1/responses"))
            .bearer_auth(&key)
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let sent = captured.lock().unwrap().pop().unwrap();
        assert_eq!(
            sent.get("instructions").and_then(Value::as_str),
            top.then_some("word!")
        );
        assert_eq!(sent["input"][0]["content"], "word!");
        assert_eq!(sent["input"][1]["content"][0]["text"], "word!");
        assert_eq!(sent["input"][2], body["input"][2]);
    }
}
