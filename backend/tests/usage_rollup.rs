//! The hourly usage rollup (`backend/src/rollup.rs`): windowed aggregates are
//! read from the rollup, a closed hour that still held an in-flight request is
//! re-aggregated once that request finishes, and retention or a cleared
//! history is reflected by the next read.
use chrono::DurationRound;
use sepia_gateway::{
    KeyStore, NewProvider, ProviderProtocol, Store, UpsertClientKey,
    server::{AppState, app},
};
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// The SQLite file behind the gateway, opened with a second pool so the test
/// can write request rows the gateway's own API never writes (backdated,
/// still in flight inside an already closed hour).
async fn sqlite_pool(path: &std::path::Path) -> sqlx::SqlitePool {
    let url = format!("sqlite://{}", path.display().to_string().replace('\\', "/"));
    sqlx::SqlitePool::connect(&url).await.unwrap()
}

fn key_input(name: &str) -> UpsertClientKey {
    UpsertClientKey {
        name: name.into(),
        models: vec!["*".into()],
        token_limit: 0,
        max_amount_micros: 0,
        rpm: 0,
        tpm: 0,
        expires_at: None,
        secret: None,
    }
}

/// The gateway's SQLite file lives inside a `TempDir` that the caller must
/// keep alive for as long as the database is read: dropping it deletes the
/// directory, and on Unix the unlink succeeds even while the pools hold the
/// file open.
async fn harness() -> (
    String,
    reqwest::Client,
    Store,
    std::path::PathBuf,
    tempfile::TempDir,
    tokio::task::JoinHandle<std::io::Result<()>>,
    AppState,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("usage-rollup.db");
    let store = Store::connect(&path).await.unwrap();
    let state = AppState {
        store: store.clone(),
        all_time_cache: sepia_gateway::analytics_cache::AllTimeCache::disabled(),
        keys: KeyStore::testing(),
        http: std::sync::Arc::new(std::sync::Mutex::new((10, reqwest::Client::new()))),
        bootstrap_token: "test".into(),
        data_directory: directory.path().to_path_buf(),
        frontend_directory: "frontend/dist".into(),
        snapshots: std::sync::Arc::new(
            sepia_gateway::snapshot::Snapshots::load(&store)
                .await
                .unwrap(),
        ),
        ai_concurrency: Default::default(),
        key_health: Default::default(),
        routing_stats: sepia_gateway::strategy::RoutingStats::shared(),
        proxies: sepia_gateway::proxy::ProxyRuntime::shared(),
        tunnels: sepia_gateway::tunnel::shared(),
        events: Default::default(),
        live: Default::default(),
        response_tasks: Default::default(),
        secure_cookie: false,
        trusted_proxy: false,
        metadata_source: sepia_gateway::metadata::DEFAULT_SOURCE.into(),
        litellm_source: String::new(),
        openrouter_source: String::new(),
        plugins: sepia_gateway::plugin::shared(
            sepia_gateway::plugin::PluginRuntime::new().unwrap(),
        ),
        ..AppState::for_testing(store.clone()).await
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let served = state.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app(served).into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
    });
    (
        format!("http://{address}"),
        reqwest::Client::new(),
        store,
        path,
        directory,
        server,
        state,
    )
}

async fn bootstrap_and_login(client: &reqwest::Client, base: &str) -> String {
    let response = client
        .post(format!("{base}/api/v1/auth/bootstrap"))
        .json(&json!({"username":"admin","password":"admin-password","token":"test"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let response = client
        .post(format!("{base}/api/v1/auth/login"))
        .json(&json!({"username":"admin","password":"admin-password"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    response
        .headers()
        .get("set-cookie")
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string()
}

/// A request row written directly with an arbitrary `created_at`, so the
/// test can place rows in hours that are already closed.
async fn backdated(
    pool: &sqlx::SqlitePool,
    id: &str,
    key: i64,
    status: &str,
    created_at: chrono::DateTime<chrono::Utc>,
) {
    sqlx::query(
        "INSERT INTO requests (id, client_key_id, protocol, model, status, input_tokens, output_tokens, cost_micros, latency_ms, created_at, route, priced) VALUES (?, ?, 'openai', 'm', ?, 10, 5, 7, 30, ?, 'm', 1)",
    )
    .bind(id)
    .bind(key)
    .bind(status)
    .bind(created_at.to_rfc3339())
    .execute(pool)
    .await
    .unwrap();
}

/// The serving attempt's upstream model, as `SERVED_MODEL` resolves it.
async fn served_model(pool: &sqlx::SqlitePool, id: &str) -> Option<String> {
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT model FROM attempts WHERE request_id = ? AND status IN ('success', 'streaming') ORDER BY id DESC LIMIT 1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
    .flatten()
}

async fn analytics(client: &reqwest::Client, base: &str, cookie: &str) -> Value {
    client
        .get(format!("{base}/api/v1/analytics?period=all"))
        .header("cookie", cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn closed_hours_follow_the_requests_that_were_still_in_flight_inside_them() {
    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let key = store.create_client_key(key_input("rollup")).await.unwrap();
    let provider = store
        .create_provider(
            NewProvider {
                name: "rollup-provider".into(),
                protocol: ProviderProtocol::OpenAI,
                endpoint: "http://127.0.0.1:9/v1".into(),
                models: vec!["m".into()],
                plugin_id: None,
                mode: "single".into(),
                rewrite: Default::default(),
            },
            "upstream-secret",
            &[],
            &KeyStore::testing(),
        )
        .await
        .unwrap();
    // A finished request two hours back (a closed hour) and one that is still
    // in flight there.
    let pool = sqlite_pool(&path).await;
    let two_hours_ago = chrono::Utc::now() - chrono::Duration::hours(2);
    backdated(&pool, "finished", key.id, "success", two_hours_ago).await;
    sqlx::query("INSERT INTO attempts (request_id, provider_id, model, status, latency_ms, created_at) VALUES ('finished', ?, 'm', 'success', 30, ?)")
        .bind(provider.id)
        .bind(two_hours_ago.to_rfc3339())
        .execute(&pool)
        .await
        .unwrap();
    backdated(&pool, "inflight", key.id, "pending", two_hours_ago).await;
    // The background pass rolls the closed hours the read left to it; the
    // one holding the in-flight request is remembered for re-aggregation.
    while store.maintain_usage_rollup_step().await.unwrap() {}

    let first = analytics(&client, &base, &cookie).await;
    assert_eq!(first["requests"], 2, "{first}");
    assert_eq!(first["in_flight"], 1);
    assert_eq!(first["successful"], 1);
    assert_eq!(first["series"][0]["requests"], 2);
    assert_eq!(first["by_provider"][0]["attempts"], 1);

    // The in-flight request finishes an hour later: the closed hour it lives
    // in is re-aggregated by the next read.
    sqlx::query("UPDATE requests SET status = 'success' WHERE id = 'inflight'")
        .execute(&pool)
        .await
        .unwrap();
    let dirty: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly_dirty")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        dirty, 1,
        "the hour with the in-flight request is remembered"
    );
    let second = analytics(&client, &base, &cookie).await;
    assert_eq!(second["in_flight"], 0, "{second}");
    assert_eq!(second["successful"], 2);
    assert_eq!(second["requests"], 2);
    let usage = client
        .get(format!(
            "{base}/api/v1/usage?period=24%20hours&group_by=key"
        ))
        .header("cookie", cookie)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(usage["totals"]["requests"], 2, "{usage}");
    assert_eq!(usage["groups"][0]["successful"], 2);
}

#[tokio::test]
async fn custom_analytics_keeps_partial_hours_inside_each_window() {
    use chrono::{TimeZone, Utc};

    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let key = store.create_client_key(key_input("custom")).await.unwrap();
    let pool = sqlite_pool(&path).await;
    for minute in [5, 15, 25] {
        let at = Utc.with_ymd_and_hms(2025, 1, 20, 10, minute, 0).unwrap();
        backdated(&pool, &format!("r{minute}"), key.id, "success", at).await;
    }

    let scope = format!("&key_id={}", key.id);
    for (from, to, filter, expected) in [
        ("10:20", "10:30", "", (1, 1, 1)),
        ("10:20", "10:30", scope.as_str(), (1, 1, 1)),
        ("10:20", "11:00", "", (1, 2, 1)),
        ("10:20", "11:05", "", (1, 2, 1)),
        // The shared boundary belongs to the current window, and 'to' is excluded.
        ("10:15", "10:25", "", (1, 1, 1)),
    ] {
        let window = format!("from=2025-01-20T{from}:00Z&to=2025-01-20T{to}:00Z{filter}");
        let response = client
            .get(format!("{base}/api/v1/analytics?period=custom&{window}"))
            .header("cookie", &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{window}");
        let body: Value = response.json().await.unwrap();
        let current = body["requests"].as_i64().unwrap();
        let previous = body["previous_totals"]["requests"].as_i64().unwrap();
        let series: i64 = body["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|point| point["requests"].as_i64().unwrap())
            .sum();
        assert_eq!((current, previous, series), expected, "{window}");
    }
}

#[tokio::test]
async fn dirty_hour_exposes_settled_cost_while_another_request_is_in_flight() {
    use chrono::{Duration, DurationRound, Utc};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("in-flight.db");
    let store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let key = store.create_client_key(key_input("client")).await.unwrap();
    let hour = Utc::now().duration_trunc(Duration::hours(1)).unwrap() - Duration::hours(2);
    for id in ["finished", "pending"] {
        store
            .begin_request_with_id(id, key.id, ProviderProtocol::OpenAI, "m")
            .await
            .unwrap();
    }
    sqlx::query("UPDATE requests SET created_at = ?")
        .bind((hour + Duration::minutes(5)).to_rfc3339())
        .execute(&pool)
        .await
        .unwrap();
    while store.maintain_usage_rollup_step().await.unwrap() {}
    store
        .finish_request_with_cost("finished", "success", 1, 1, Some(37), 10)
        .await
        .unwrap();

    let from = hour.to_rfc3339();
    let to = (hour + Duration::hours(1)).to_rfc3339();
    let totals = store
        .analytics_for("custom", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(totals["successful"], 1);
    assert_eq!(totals["in_flight"], 1);
    assert_eq!(totals["cost_micros"], 37);
    let usage = store
        .usage_for("custom", "key", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(usage["groups"][0]["client_key_id"], key.id);
    assert_eq!(usage["groups"][0]["cost_micros"], 37);
}

async fn check_dirty_hours_beyond_limit(settle_all: bool) {
    use chrono::{Duration, DurationRound, Utc};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("many-dirty.db");
    let store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let key = store.create_client_key(key_input("client")).await.unwrap();
    let end = Utc::now().duration_trunc(Duration::hours(1)).unwrap() - Duration::hours(1);
    let first = end - Duration::hours(65);
    for i in 0..65 {
        let at = first + Duration::hours(i) + Duration::minutes(5);
        backdated(&pool, &i.to_string(), key.id, "pending", at).await;
    }
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let dirty = || async {
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM usage_hourly_dirty")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    assert_eq!(dirty().await, 65);
    store
        .finish_request_with_cost("64", "success", 1, 1, Some(37), 10)
        .await
        .unwrap();

    if settle_all {
        sqlx::query(
            "UPDATE requests SET status = 'success', cost_micros = 1 WHERE status = 'pending'",
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    let to = end.to_rfc3339();
    let wide = store
        .usage_for(
            "custom",
            "model",
            Some(&first.to_rfc3339()),
            Some(&to),
            None,
        )
        .await
        .unwrap();
    let earlier = if settle_all { 64 } else { 0 };
    assert_eq!(wide["totals"]["requests"], earlier + 1);
    assert_eq!(wide["totals"]["cost_micros"], earlier + 37);
    assert_eq!(dirty().await, 65 - earlier);
    // Only the requested hour should compete for the repair budget.
    let from = (end - Duration::hours(1)).to_rfc3339();
    let last = store
        .usage_for("custom", "model", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(last["totals"]["requests"], 1);
    assert_eq!(last["totals"]["cost_micros"], 37);
    assert_eq!(dirty().await, 64 - earlier);
}

#[tokio::test]
async fn dirty_hour_after_sixty_four_in_flight_hours_is_visible_and_repaired_in_its_own_window() {
    check_dirty_hours_beyond_limit(false).await;
}

#[tokio::test]
async fn dirty_hour_beyond_the_repair_limit_counts_even_if_all_requests_settled() {
    check_dirty_hours_beyond_limit(true).await;
}

#[tokio::test]
async fn rolled_windows_return_the_same_numbers_as_the_raw_request_rows() {
    use sqlx::Row;
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let mut keys = Vec::new();
    for name in ["k-one", "k-two", "k-three"] {
        keys.push(store.create_client_key(key_input(name)).await.unwrap().id);
    }
    let mut providers = Vec::new();
    for name in ["p-one", "p-two"] {
        providers.push(
            store
                .create_provider(
                    NewProvider {
                        name: name.into(),
                        protocol: ProviderProtocol::OpenAI,
                        endpoint: "http://127.0.0.1:9/v1".into(),
                        models: vec!["m0".into(), "m1".into()],
                        plugin_id: None,
                        mode: "single".into(),
                        rewrite: Default::default(),
                    },
                    "upstream-secret",
                    &[],
                    &KeyStore::testing(),
                )
                .await
                .unwrap()
                .id,
        );
    }
    let pool = sqlite_pool(&path).await;
    let yesterday = chrono::Utc::now()
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        - chrono::Duration::days(2);
    let from = (yesterday - chrono::Duration::hours(3))
        .format("%Y-%m-%dT%H:%M:%S+00:00")
        .to_string();
    // Ends inside the current day: the window has partial hours/days at both
    // ends and whole days in the middle.
    let to_time = chrono::Utc::now() - chrono::Duration::hours(1);
    let to = to_time.format("%Y-%m-%dT%H:%M:%S+00:00").to_string();
    // Rows across three days, including legacy empty-model rows resolved by
    // their serving attempt, failovers, cancelled rows and an in-flight row.
    let statuses = [
        "success",
        "success",
        "failed",
        "cancelled",
        "pending",
        "success",
    ];
    let mut seq = 0usize;
    for day in 0..3i64 {
        for hour in [0i64, 3, 7, 12, 15, 19, 23] {
            for _variant in 0..2usize {
                seq += 1;
                let created =
                    yesterday + chrono::Duration::days(day) + chrono::Duration::hours(hour);
                let status = statuses[seq % statuses.len()];
                let key = keys[seq % keys.len()];
                let legacy = seq.is_multiple_of(7);
                let model = ["m0", "m1", "m2"][seq % 3];
                let id = format!("r-{seq}");
                sqlx::query(
                    "INSERT INTO requests (id, client_key_id, protocol, model, status, input_tokens, output_tokens, cost_micros, latency_ms, created_at, route, priced, first_byte_ms) VALUES (?, ?, 'openai', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&id)
                .bind(key)
                .bind(if legacy { "" } else { model })
                .bind(status)
                .bind(100 + seq as i64)
                .bind(10 + seq as i64)
                .bind(500 + (seq as i64 * 13))
                .bind(50 + seq as i64)
                .bind(created.to_rfc3339())
                .bind(if seq.is_multiple_of(4) { "r2" } else { "r1" })
                .bind(if seq.is_multiple_of(5) { 0i64 } else { 1i64 })
                .bind(if status == "success" { Some(20 + seq as i64) } else { None })
                .execute(&pool)
                .await
                .unwrap();
                if status == "no_route" {
                    continue;
                }
                let provider = providers[seq % providers.len()];
                let attempt_status = if status == "success" {
                    if seq.is_multiple_of(3) {
                        "retry"
                    } else {
                        "success"
                    }
                } else {
                    "failed"
                };
                sqlx::query(
                    "INSERT INTO attempts (request_id, provider_id, model, status, error, latency_ms, created_at) VALUES (?, ?, ?, ?, ?, 15, ?)",
                )
                .bind(&id)
                .bind(provider)
                .bind(model)
                .bind(attempt_status)
                .bind(if attempt_status == "success" { None } else { Some("upstream HTTP 500 (chat)") })
                .bind(created.to_rfc3339())
                .execute(&pool)
                .await
                .unwrap();
                if status == "success" && attempt_status != "success" {
                    // A failover leg on the other provider succeeds.
                    sqlx::query(
                        "INSERT INTO attempts (request_id, provider_id, model, status, latency_ms, created_at) VALUES (?, ?, ?, 'success', 25, ?)",
                    )
                    .bind(&id)
                    .bind(providers[(seq + 1) % providers.len()])
                    .bind(model)
                    .bind((created + chrono::Duration::seconds(1)).to_rfc3339())
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            }
        }
    }
    // Roll every closed hour the way the background task does.
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let rolled_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(rolled_rows > 0);

    // Expected values, folded in Rust from the raw rows.
    struct Raw {
        id: String,
        status: String,
        model: String,
        key: Option<i64>,
        route: Option<String>,
        input: i64,
        output: i64,
        cost: i64,
        latency: i64,
        priced: bool,
        created: String,
    }
    let rows: Vec<Raw> = sqlx::query(
        "SELECT id, status, model, client_key_id, route, input_tokens, output_tokens, cost_micros, latency_ms, priced, created_at FROM requests WHERE created_at >= ? AND created_at < ?",
    )
    .bind(&from)
    .bind(&to)
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| Raw {
        id: row.get("id"),
        status: row.get("status"),
        model: row.get("model"),
        key: row.get("client_key_id"),
        route: row.get("route"),
        input: row.get("input_tokens"),
        output: row.get("output_tokens"),
        cost: row.get("cost_micros"),
        latency: row.get("latency_ms"),
        priced: row.get::<Option<i64>, _>("priced").unwrap_or(0) == 1,
        created: row.get("created_at"),
    })
        .collect();

    let window = format!(
        "period=custom&from={}&to={}",
        from.replace(':', "%3A").replace('+', "%2B"),
        to.replace(':', "%3A").replace('+', "%2B")
    );
    let read = |path: String, cookie: String| {
        let client = client.clone();
        let base = base.clone();
        async move {
            client
                .get(format!("{base}{path}"))
                .header("cookie", cookie)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        }
    };
    let analytics = read(format!("/api/v1/analytics?{window}"), cookie.clone()).await;
    assert_eq!(
        analytics["requests"].as_i64().unwrap() as usize,
        rows.len(),
        "{analytics}"
    );
    assert_eq!(
        analytics["successful"].as_i64().unwrap() as usize,
        rows.iter().filter(|row| row.status == "success").count()
    );
    assert_eq!(
        analytics["in_flight"].as_i64().unwrap() as usize,
        rows.iter().filter(|row| row.status == "pending").count()
    );
    assert_eq!(
        analytics["input_tokens"].as_i64().unwrap(),
        rows.iter().map(|row| row.input).sum::<i64>()
    );
    assert_eq!(
        analytics["output_tokens"].as_i64().unwrap(),
        rows.iter().map(|row| row.output).sum::<i64>()
    );
    // Route section: every non-empty route, all statuses.
    let mut routes: BTreeMap<String, i64> = BTreeMap::new();
    for row in &rows {
        if let Some(route) = &row.route {
            *routes.entry(route.clone()).or_default() += 1;
        }
    }
    let wire_routes: BTreeMap<String, i64> = analytics["by_route"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["route"].as_str().unwrap().to_string(),
                entry["requests"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(wire_routes, routes, "route counts match");
    // Mean terminal latency: sums and counts over terminal rows.
    let terminal: Vec<&Raw> = rows
        .iter()
        .filter(|row| row.status != "pending" && row.status != "routing")
        .collect();
    let mean_latency =
        terminal.iter().map(|row| row.latency).sum::<i64>() as f64 / terminal.len() as f64;
    assert!(
        (analytics["latency_ms"].as_f64().unwrap() - mean_latency).abs() < 1e-9,
        "latency mean {mean_latency} vs {analytics}"
    );
    assert_eq!(
        analytics["cost_micros"].as_i64().unwrap(),
        rows.iter().map(|row| row.cost).sum::<i64>()
    );
    assert_eq!(
        analytics["priced_requests"].as_i64().unwrap() as usize,
        rows.iter()
            .filter(|row| row.status == "success" && row.priced)
            .count()
    );
    // Daily series bucket counts.
    let mut series: BTreeMap<String, i64> = BTreeMap::new();
    for row in &rows {
        let day = format!("{}T00:00:00Z", &row.created[..10]);
        *series.entry(day).or_default() += 1;
    }
    let wire_series: Vec<(String, i64)> = analytics["series"]
        .as_array()
        .unwrap()
        .iter()
        .map(|point| {
            (
                point["time"].as_str().unwrap().to_string(),
                point["requests"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        wire_series,
        series.into_iter().collect::<Vec<_>>(),
        "daily series buckets match"
    );
    // Model dimension (serving attempt resolves legacy rows).
    let models = read(
        format!("/api/v1/usage?{window}&group_by=model"),
        cookie.clone(),
    )
    .await;
    let mut expected_models: BTreeMap<String, i64> = BTreeMap::new();
    for row in &rows {
        if row.status != "success" {
            continue;
        }
        let name = if row.model.is_empty() {
            match served_model(&pool, &row.id).await {
                Some(name) => name,
                None => continue,
            }
        } else {
            row.model.clone()
        };
        *expected_models.entry(name).or_default() += 1;
    }
    let mut wire_models: BTreeMap<String, i64> = BTreeMap::new();
    for group in models["groups"].as_array().unwrap() {
        wire_models.insert(
            group["model"].as_str().unwrap().to_string(),
            group["requests"].as_i64().unwrap(),
        );
    }
    assert_eq!(wire_models, expected_models, "model groups match");
    assert_eq!(
        models["totals"]["requests"].as_i64().unwrap() as usize,
        expected_models.values().sum::<i64>() as usize
    );
    let series_models = read(
        format!("/api/v1/usage/series?{window}&group_by=model"),
        cookie.clone(),
    )
    .await;
    let mut expected_series_models: BTreeMap<(String, String), i64> = BTreeMap::new();
    for row in &rows {
        if row.status != "success" {
            continue;
        }
        let name = if row.model.is_empty() {
            match served_model(&pool, &row.id).await {
                Some(name) => name,
                None => continue,
            }
        } else {
            row.model.clone()
        };
        let day = format!("{}T00:00:00Z", &row.created[..10]);
        *expected_series_models.entry((day, name)).or_default() += 1;
    }
    let wire_series_models: BTreeMap<(String, String), i64> = series_models["series"]
        .as_array()
        .unwrap()
        .iter()
        .map(|point| {
            (
                (
                    point["time"].as_str().unwrap().to_string(),
                    point["model"].as_str().unwrap().to_string(),
                ),
                point["requests"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        wire_series_models, expected_series_models,
        "model series match"
    );

    // Key dimension.
    let keys_usage = read(
        format!("/api/v1/usage?{window}&group_by=key"),
        cookie.clone(),
    )
    .await;
    let mut expected_keys: HashMap<i64, i64> = HashMap::new();
    for row in &rows {
        if row.status != "cancelled" && row.status != "pending" {
            *expected_keys.entry(row.key.unwrap()).or_default() += 1;
        }
    }
    for group in keys_usage["groups"].as_array().unwrap() {
        let id = group["client_key_id"].as_i64().unwrap();
        assert_eq!(
            group["requests"].as_i64().unwrap(),
            expected_keys.get(&id).copied().unwrap_or(0),
            "key {id} requests"
        );
    }

    // Provider attempt counts (distinct requests per provider).
    let attempts = sqlx::query(
        "SELECT a.provider_id, a.request_id, a.status FROM attempts a JOIN requests r ON r.id = a.request_id WHERE r.created_at >= ? AND r.created_at < ? AND r.status NOT IN ('cancelled', 'pending', 'routing')",
    )
    .bind(&from)
    .bind(&to)
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut by_provider: BTreeMap<i64, (i64, BTreeSet<String>, BTreeSet<String>)> = BTreeMap::new();
    for attempt in &attempts {
        let provider: i64 = attempt.get("provider_id");
        let entry = by_provider.entry(provider).or_default();
        entry.0 += 1;
        let id: String = attempt.get("request_id");
        entry.1.insert(id.clone());
        if attempt.get::<String, _>("status") == "success" {
            entry.2.insert(id);
        }
    }
    let by_provider_wire = analytics["by_provider"].as_array().unwrap();
    assert_eq!(
        by_provider_wire.len(),
        by_provider.len(),
        "{by_provider_wire:?}"
    );
    for row in by_provider_wire {
        let provider = row["provider_id"].as_i64().unwrap();
        let expected = &by_provider[&provider];
        assert_eq!(row["attempts"].as_i64().unwrap(), expected.0);
        assert_eq!(row["requests"].as_i64().unwrap(), expected.1.len() as i64);
        assert_eq!(
            row["successful_requests"].as_i64().unwrap(),
            expected.2.len() as i64
        );
    }
}

async fn retention_fixture(
    path: &std::path::Path,
    seeded: i64,
    previous_hour: bool,
    days: u64,
) -> (Store, sqlx::SqlitePool, chrono::DateTime<chrono::Utc>) {
    let store = Store::connect(path).await.unwrap();
    let pool = sqlite_pool(path).await;
    let key = store
        .create_client_key(key_input("retention"))
        .await
        .unwrap();
    store
        .set_setting("body_retention_days", &json!(1))
        .await
        .unwrap();
    let hour = (chrono::Utc::now() - chrono::Duration::days(2))
        .duration_trunc(chrono::Duration::hours(1))
        .unwrap();
    for id in 0..seeded {
        backdated(
            &pool,
            &id.to_string(),
            key.id,
            "success",
            if previous_hour && id == seeded - 1 {
                hour - chrono::Duration::minutes(2)
            } else {
                hour + chrono::Duration::minutes(2)
            },
        )
        .await;
    }
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let rolled: i64 = sqlx::query_scalar(
        "SELECT SUM(requests) FROM usage_hourly WHERE dimension = 'model' AND group_value = 'm'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rolled, seeded);

    // Make the new setting visible with the first batch's commit, without
    // racing the sweep's short pause between batches.
    sqlx::query(&format!(
        "CREATE TRIGGER relax_retention AFTER DELETE ON requests BEGIN
            UPDATE workspace_settings SET value = '{days}' WHERE key = 'body_retention_days' AND value = '1';
         END"
    )).execute(&pool).await.unwrap();
    (store, pool, hour)
}

async fn assert_rolled_requests(
    store: &Store,
    pool: &sqlx::SqlitePool,
    hour: chrono::DateTime<chrono::Utc>,
    hours: i64,
    expected: i64,
) {
    let from = hour.to_rfc3339();
    let to = (hour + chrono::Duration::hours(hours)).to_rfc3339();
    let raw: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM requests WHERE created_at >= ? AND created_at < ?",
    )
    .bind(&from)
    .bind(&to)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(raw, expected);
    let usage = store
        .usage_for("custom", "model", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(usage["totals"]["requests"], raw);
    if raw > 0 {
        assert_eq!(usage["groups"][0]["requests"], raw);
    } else {
        assert!(usage["groups"].as_array().unwrap().is_empty());
    }
}

async fn check_relaxed_retention(seeded: i64, days: u64) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.db");
    let (store, pool, hour) = retention_fixture(&path, seeded, false, days).await;
    let events = sepia_gateway::events::Events::new();
    assert_eq!(store.enforce_retention(&events).await.unwrap(), 100);
    assert_rolled_requests(&store, &pool, hour, 1, seeded - 100).await;
}

#[tokio::test]
async fn unchanged_retention_removes_all_batches() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.db");
    let (store, pool, hour) = retention_fixture(&path, 251, false, 1).await;
    let events = sepia_gateway::events::Events::new();
    assert_eq!(store.enforce_retention(&events).await.unwrap(), 251);
    assert_rolled_requests(&store, &pool, hour, 1, 0).await;
}

#[tokio::test]
async fn failed_dirty_marker_rolls_back_the_request_batch() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.db");
    let (store, pool, hour) = retention_fixture(&path, 101, false, 0).await;
    sqlx::query(
        "CREATE TRIGGER fail_marker BEFORE INSERT ON usage_hourly_dirty BEGIN
            SELECT RAISE(ABORT, 'marker failed');
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let error = store.prune_requests(1).await.unwrap_err();
    assert!(error.contains("marker failed"));
    assert_rolled_requests(&store, &pool, hour, 1, 101).await;
}

// Poll the sweep only until the trigger's change is visible on another
// connection. The caller can then drop or resume it without racing a timer.
async fn first_batch_committed(pool: &sqlx::SqlitePool) {
    loop {
        let days: String = sqlx::query_scalar(
            "SELECT value FROM workspace_settings WHERE key = 'body_retention_days'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if days == "0" {
            return;
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn interrupted_prune_recovers_on_first_read_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.db");
    let (store, pool, hour) = retention_fixture(&path, 101, false, 0).await;
    let events = sepia_gateway::events::Events::new();
    tokio::select! {
        result = store.enforce_retention(&events) => panic!("sweep ended early: {result:?}"),
        () = first_batch_committed(&pool) => {}
    }
    drop(store);
    pool.close().await;
    let store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    assert_eq!(store.enforce_retention(&events).await.unwrap(), 0);
    while store.maintain_usage_rollup_step().await.unwrap() {}
    assert_rolled_requests(&store, &pool, hour, 1, 1).await;
}

#[tokio::test]
async fn late_history_does_not_hide_the_partially_deleted_hour() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.db");
    let (store, pool, hour) = retention_fixture(&path, 101, true, 0).await;
    let events = sepia_gateway::events::Events::new();
    let sweep = store.enforce_retention(&events);
    tokio::pin!(sweep);
    tokio::select! {
        result = &mut sweep => panic!("sweep ended early: {result:?}"),
        () = first_batch_committed(&pool) => {}
    }
    let previous = hour - chrono::Duration::hours(1);
    let dirty: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly_dirty")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(dirty, 2);
    // A late replica write and its dirty marker commit together before pruning.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO requests (id, client_key_id, protocol, model, status, created_at)
         SELECT 'late', client_key_id, protocol, model, status, ? FROM requests",
    )
    .bind(previous.to_rfc3339())
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT OR IGNORE INTO usage_hourly_dirty (hour) VALUES (?)")
        .bind(previous.format("%Y-%m-%dT%H:00:00Z").to_string())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(sweep.await.unwrap(), 100);
    assert_rolled_requests(&store, &pool, hour, 1, 1).await;
    assert_rolled_requests(&store, &pool, previous, 1, 1).await;
    assert_rolled_requests(&store, &pool, previous, 2, 2).await;
}

#[tokio::test]
async fn relaxed_retention_preserves_a_partial_hour_after_extending_to_thirty_days() {
    check_relaxed_retention(101, 30).await;
}

#[tokio::test]
async fn relaxed_retention_preserves_a_partial_hour_after_switching_to_forever() {
    check_relaxed_retention(350, 0).await;
}

#[tokio::test]
async fn clear_rechecks_identity_and_leaves_late_history_in_a_rolled_hour() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot-clear.db");
    let (store, pool, hour) = retention_fixture(&path, 201, false, 0).await;
    let key: i64 = sqlx::query_scalar("SELECT client_key_id FROM requests LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    let future = chrono::Utc::now() + chrono::Duration::days(1);
    backdated(&pool, "future", key, "success", future).await;
    let clear = store.clear_requests(None);
    tokio::pin!(clear);
    tokio::select! {
        result = &mut clear => panic!("clear ended early: {result:?}"),
        () = first_batch_committed(&pool) => {}
    }

    // Pause between batches. Reuse one id with a different time and replay
    // another with its exact original id and timestamp, including new children.
    let ids: Vec<String> = sqlx::query_scalar(
        "DELETE FROM requests WHERE id IN (SELECT id FROM requests WHERE id <> 'future' LIMIT 2)
         RETURNING id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    backdated(
        &pool,
        &ids[0],
        key,
        "success",
        hour + chrono::Duration::minutes(1),
    )
    .await;
    let original = hour + chrono::Duration::minutes(2);
    let replay = &ids[1];
    backdated(&pool, replay, key, "success", original).await;
    store.save_response_body(replay, "{}").await.unwrap();
    sqlx::query(
        "INSERT INTO attempts (request_id, model, status, created_at)
         SELECT id, model, 'success', created_at FROM requests WHERE id = ?",
    )
    .bind(replay)
    .execute(&pool)
    .await
    .unwrap();
    backdated(&pool, "late", key, "success", original).await;
    clear.await.unwrap();
    assert_rolled_requests(&store, &pool, hour, 1, 3).await;
    for id in [ids[0].as_str(), replay.as_str(), "late", "future"] {
        assert!(store.request_record(id).await.unwrap().is_some());
    }
    assert_eq!(store.attempts(replay).await.unwrap().len(), 1);
    assert!(store.request_bodies(replay).await.unwrap().is_some());
}

#[tokio::test]
async fn partial_clear_repairs_the_stored_hour_of_an_offset_timestamp() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("offset-clear.db");
    let store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let hour = (chrono::Utc::now() - chrono::Duration::hours(3))
        .duration_trunc(chrono::Duration::hours(1))
        .unwrap();
    // Keep another request outside the bucket so the clear cannot reset
    // the entire rollup. The offset row is already present when it is rolled.
    sqlx::query(
        "INSERT INTO requests (id, protocol, model, status, created_at) VALUES
         ('offset', 'openai', 'm', 'success', ?), ('keep', 'openai', 'm', 'pending', ?)",
    )
    .bind(hour.format("%Y-%m-%dT%H:30:00+02:00").to_string())
    .bind(chrono::Utc::now().to_rfc3339())
    .execute(&pool)
    .await
    .unwrap();
    while store.maintain_usage_rollup_step().await.unwrap() {}
    assert_rolled_requests(&store, &pool, hour, 1, 1).await;

    store.clear_requests(None).await.unwrap();
    assert!(store.request_record("keep").await.unwrap().is_some());
    assert_rolled_requests(&store, &pool, hour, 1, 0).await;
}

#[tokio::test]
async fn upgrade_repairs_a_lowercase_hour_that_was_rolled_empty_without_a_marker() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("lowercase-upgrade.db");
    let (store, pool, hour) = retention_fixture(&path, 1, false, 0).await;
    drop(store);
    // Recreate the old cache miss without changing the coverage watermarks.
    sqlx::raw_sql(
        "UPDATE requests SET created_at = REPLACE(created_at, 'T', 't');
         DELETE FROM usage_hourly;
         DELETE FROM _sqlx_migrations WHERE version = 57;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::connect(&path).await.unwrap();
    let from = hour.to_rfc3339();
    let to = (hour + chrono::Duration::hours(1)).to_rfc3339();
    let usage = store
        .usage_series("custom", "model", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(usage["series"][0]["requests"], 1);
    assert_eq!(
        usage["series"][0]["time"],
        hour.format("%Y-%m-%dT%H:00:00Z").to_string()
    );
}

#[tokio::test]
async fn clear_keeps_streams_active_at_either_boundary_in_the_rolled_hour() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("active-clear.db");
    let (store, pool, hour) = retention_fixture(&path, 102, false, 0).await;
    sqlx::query(
        "INSERT INTO attempts (request_id, model, status, created_at)
         SELECT id, model, 'streaming', created_at FROM requests WHERE id = '0'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let clear = store.clear_requests(None);
    tokio::pin!(clear);
    tokio::select! {
        result = &mut clear => panic!("clear ended early: {result:?}"),
        () = first_batch_committed(&pool) => {}
    }
    // The first stream ends after admission. The last target acquires
    // a stream between batches. Neither parent may be deleted this round.
    sqlx::query("UPDATE attempts SET status = 'success'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO attempts (request_id, model, status, created_at)
         SELECT id, model, 'streaming', created_at FROM requests WHERE id <> '0'",
    )
    .execute(&pool)
    .await
    .unwrap();
    clear.await.unwrap();
    assert_rolled_requests(&store, &pool, hour, 1, 2).await;
    sqlx::query("UPDATE attempts SET status = 'success'")
        .execute(&pool)
        .await
        .unwrap();
    store.clear_requests(None).await.unwrap();
    assert_rolled_requests(&store, &pool, hour, 1, 0).await;
}

#[tokio::test]
async fn partial_clear_refreshes_provider_stats_when_a_retained_stream_ends() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("stream-clear.db");
    let (store, pool, hour) = retention_fixture(&path, 2, false, 0).await;
    // The attempt starts in a different hour from the already rolled parent.
    let attempt: i64 = sqlx::query_scalar(
        "INSERT INTO attempts (request_id, model, status, latency_ms, created_at)
         VALUES ('0', 'm', 'streaming', 7, ?) RETURNING id",
    )
    .bind(chrono::Utc::now().to_rfc3339())
    .fetch_one(&pool)
    .await
    .unwrap();
    store.clear_requests(None).await.unwrap();
    let from = hour.to_rfc3339();
    let to = (hour + chrono::Duration::hours(1)).to_rfc3339();
    let read = || async {
        store
            .analytics_for("custom", Some(&from), Some(&to), None)
            .await
            .unwrap()
    };
    let live = read().await;
    assert_eq!(live["requests"], 1);
    assert_eq!(live["by_provider"][0]["successful_attempts"], 0);
    assert_eq!(live["by_provider"][0]["latency_ms"], 7.0);

    store
        .conclude_attempt(attempt, "success", None, 0, 0, 42)
        .await
        .unwrap();
    let settled = read().await;
    assert_eq!(settled["by_provider"][0]["attempts"], 1);
    assert_eq!(settled["by_provider"][0]["successful_requests"], 1);
    assert_eq!(settled["by_provider"][0]["successful_attempts"], 1);
    assert_eq!(settled["by_provider"][0]["latency_ms"], 42.0);
}

#[tokio::test]
async fn clear_partial_failure_counts_commits_and_repairs_the_surviving_hour() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("partial-clear.db");
    let (store, pool, hour) = retention_fixture(&path, 101, false, 0).await;
    sqlx::query(
        "CREATE TRIGGER fail_second_batch BEFORE DELETE ON requests
         WHEN (SELECT COUNT(*) FROM requests) = 1 BEGIN
            SELECT RAISE(ABORT, 'second batch failed');
         END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut state = AppState::for_testing(store.clone()).await;
    state.all_time_cache = Default::default();
    state.all_time_cache.store("all", json!(101));
    let mut changes = state.events.subscribe();
    let job = sepia_gateway::request_clear::start_clear(&state)
        .await
        .unwrap();
    let _drain = store
        .maintenance()
        .enter(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    let snapshot = job.snapshot();
    assert_eq!(snapshot.phase, "failed");
    assert_eq!(snapshot.deleted_rows, 100);
    assert!(snapshot.error.unwrap().contains("second batch failed"));
    assert!(state.all_time_cache.stale("all").is_none());
    assert_eq!(
        changes.try_recv().unwrap(),
        sepia_gateway::events::REQUESTS_CHANGED
    );
    assert!(changes.try_recv().is_err());
    assert_rolled_requests(&store, &pool, hour, 1, 1).await;
}

#[tokio::test]
async fn retention_and_a_cleared_history_reach_the_rollup() {
    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let key = store
        .create_client_key(key_input("retention"))
        .await
        .unwrap();
    let pool = sqlite_pool(&path).await;
    let three_days_ago = chrono::Utc::now() - chrono::Duration::days(3);
    backdated(&pool, "old", key.id, "success", three_days_ago).await;
    // The earliest row always sits in a window's leading part hour, which is
    // read raw; a second row two hours later lands in a rolled-up hour.
    backdated(
        &pool,
        "older",
        key.id,
        "success",
        three_days_ago + chrono::Duration::hours(2),
    )
    .await;
    // A first read answers from the raw rows; the background pass rolls the
    // old hours up.
    let first = analytics(&client, &base, &cookie).await;
    assert_eq!(first["requests"], 2);
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let rolled: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(rolled > 0);

    // Retention removes the old requests: the rollup forgets their hours.
    assert_eq!(store.prune_requests(1).await.unwrap(), 2);
    let after_prune = analytics(&client, &base, &cookie).await;
    assert_eq!(after_prune["requests"], 0, "{after_prune}");
    let rolled: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rolled, 0, "pruned hours stay in the rollup");

    // A cleared history empties the rollup with the requests.
    backdated(&pool, "fresh", key.id, "success", chrono::Utc::now()).await;
    assert_eq!(analytics(&client, &base, &cookie).await["requests"], 1);
    store.clear_requests(None).await.unwrap();
    let cleared = analytics(&client, &base, &cookie).await;
    assert_eq!(cleared["requests"], 0, "{cleared}");
    let rolled: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rolled, 0);
    let meta: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_rollup_meta")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(meta, 0);
}

#[tokio::test]
async fn the_history_walk_rolls_one_hour_per_step() {
    use chrono::{DateTime, Duration, DurationRound, Utc};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("walk.db");
    let store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let key = store.create_client_key(key_input("walk")).await.unwrap();
    let now = Utc::now().duration_trunc(Duration::hours(1)).unwrap();
    for hours_back in 1..=3 {
        backdated(
            &pool,
            &hours_back.to_string(),
            key.id,
            "success",
            now - Duration::hours(hours_back) + Duration::minutes(5),
        )
        .await;
    }
    let hour_key = |hour: DateTime<Utc>| hour.format("%Y-%m-%dT%H:00:00Z").to_string();
    let parse = |key: &str| {
        DateTime::parse_from_rfc3339(key)
            .unwrap()
            .with_timezone(&Utc)
    };
    let mut walked: Vec<DateTime<Utc>> = Vec::new();
    let mut previous_rolled: Option<DateTime<Utc>> = None;
    while store.maintain_usage_rollup_step().await.unwrap() {
        let (history, rolled): (String, String) = sqlx::query_as(
            "SELECT (SELECT value FROM usage_rollup_meta WHERE key = 'history_through'),
                    (SELECT value FROM usage_rollup_meta WHERE key = 'rolled_through')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let (history, rolled) = (parse(&history), parse(&rolled));
        if previous_rolled.is_some_and(|before| rolled > before) {
            // The clock crossed an hour boundary during the test: the step
            // was a forward one and left the walk where it was.
            previous_rolled = Some(rolled);
            continue;
        }
        previous_rolled = Some(rolled);
        // The walk starts where the forward watermark is first written, and
        // each hour is walked from the one the step before rolled.
        let upper = walked.last().copied().unwrap_or(rolled);
        assert_eq!(
            upper - history,
            Duration::hours(1),
            "one hour per step: {walked:?} then {history}"
        );
        let below: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly WHERE hour < ?")
            .bind(hour_key(history))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(below, 0, "a step never rolls past its hour");
        walked.push(history);
    }
    assert_eq!(
        walked.last().copied(),
        Some(now - Duration::hours(3)),
        "the walk ends at the first request's hour"
    );
    let hours: Vec<(String, i64)> = sqlx::query_as(
        "SELECT hour, requests FROM usage_hourly WHERE dimension = 'total' AND requests > 0 ORDER BY hour",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        hours,
        (1..=3)
            .rev()
            .map(|back| (hour_key(now - Duration::hours(back)), 1))
            .collect::<Vec<(String, i64)>>(),
        "each closed hour is rolled once, with its request"
    );
}

#[tokio::test]
async fn backfill_commits_one_hour_and_its_watermark_per_step() {
    use chrono::{DateTime, Duration, DurationRound, Utc};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("backfill.db");
    let mut store = Store::connect(&path).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let key = store
        .create_client_key(key_input("backfill"))
        .await
        .unwrap();
    let end = Utc::now().duration_trunc(Duration::hours(1)).unwrap();
    let first = end - Duration::hours(4);
    let mut expected_hours = Vec::new();
    for i in 0..4 {
        let hour = first + Duration::hours(i);
        expected_hours.push(hour.format("%Y-%m-%dT%H:00:00Z").to_string());
        backdated(
            &pool,
            &i.to_string(),
            key.id,
            "success",
            hour + Duration::minutes(5),
        )
        .await;
    }
    let from = first.to_rfc3339();
    let to = end.to_rfc3339();
    let raw = store
        .usage_for("custom", "model", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(raw["totals"]["requests"], 4);
    assert_eq!(raw["totals"]["cost_micros"], 28);

    // Fail the last write of the first step. Both watermarks and all the
    // dimensions must roll back together before the next attempt.
    sqlx::query(
        "CREATE TRIGGER interrupt_walk BEFORE INSERT ON usage_rollup_meta
                 WHEN NEW.key = 'rolled_through' BEGIN SELECT RAISE(ABORT, 'interrupt walk'); END",
    )
    .execute(&pool)
    .await
    .unwrap();
    let error = store.maintain_usage_rollup_step().await.unwrap_err();
    assert!(error.contains("interrupt walk"));
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM usage_rollup_meta), (SELECT COUNT(*) FROM usage_hourly)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(counts, (0, 0));
    sqlx::query("DROP TRIGGER interrupt_walk")
        .execute(&pool)
        .await
        .unwrap();

    let mut previous = None;
    while store.maintain_usage_rollup_step().await.unwrap() {
        let (history, rolled): (String, String) = sqlx::query_as(
            "SELECT (SELECT value FROM usage_rollup_meta WHERE key = 'history_through'),
                    (SELECT value FROM usage_rollup_meta WHERE key = 'rolled_through')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let history = history.parse::<DateTime<Utc>>().unwrap();
        let rolled = rolled.parse::<DateTime<Utc>>().unwrap();
        let (last_history, last_rolled) = previous.unwrap_or((rolled, rolled));
        if rolled > last_rolled {
            // A clock-hour boundary during the test triggers a forward step.
            assert_eq!(history, last_history);
        } else {
            assert_eq!(rolled, last_rolled);
            assert_eq!((last_history - history).num_seconds(), 3600);
        }
        assert!(history >= first);
        if previous.is_none() {
            assert!(rolled >= end);
            drop(store);
            store = Store::connect(&path).await.unwrap();
        }
        previous = Some((history, rolled));
    }
    assert_eq!(previous.unwrap().0, first);
    let hours: Vec<String> =
        sqlx::query_scalar("SELECT hour FROM usage_hourly WHERE dimension = 'total' ORDER BY hour")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(hours, expected_hours);
    let rolled = store
        .usage_for("custom", "model", Some(&from), Some(&to), None)
        .await
        .unwrap();
    assert_eq!(rolled, raw);
}

/// Hours that closed after the history walk's watermark are rolled forward
/// by the background pass and by reads, and a read never takes an hour it
/// has not rolled for rolled. The forward watermark used to stay unwritten,
/// so every hour closed after the walk started was read from an empty
/// rollup.
#[tokio::test]
async fn hours_closed_after_the_history_watermark_are_rolled_before_a_read_trusts_them() {
    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let key = store.create_client_key(key_input("forward")).await.unwrap();
    let pool = sqlite_pool(&path).await;
    let now = chrono::Utc::now();
    let hour = |time: chrono::DateTime<chrono::Utc>| time.format("%Y-%m-%dT%H:00:00Z").to_string();
    let history = now - chrono::Duration::days(3);
    backdated(&pool, "history", key.id, "success", history).await;
    // The state the previous build leaves behind: the history walk wrote its
    // watermark, the forward one was never written.
    sqlx::query("INSERT INTO usage_rollup_meta (key, value) VALUES ('history_through', ?)")
        .bind(hour(history))
        .execute(&pool)
        .await
        .unwrap();
    // Closed hours above that watermark.
    backdated(
        &pool,
        "recent-1",
        key.id,
        "success",
        now - chrono::Duration::hours(3),
    )
    .await;
    backdated(
        &pool,
        "recent-2",
        key.id,
        "success",
        now - chrono::Duration::hours(2),
    )
    .await;

    // Before the background pass has looked at them the read is still exact.
    let totals = analytics(&client, &base, &cookie).await;
    assert_eq!(totals["requests"], 3, "{totals}");

    // The background pass rolls the hours above the history watermark and
    // records how far it got.
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let rolled_through: String =
        sqlx::query_scalar("SELECT value FROM usage_rollup_meta WHERE key = 'rolled_through'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(rolled_through, hour(now));
    let rolled: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM usage_hourly WHERE dimension = 'total' AND hour >= ?",
    )
    .bind(hour(history))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        rolled, 3,
        "the watermark hour and the hours above it are rolled"
    );
    let totals = analytics(&client, &base, &cookie).await;
    assert_eq!(totals["requests"], 3, "{totals}");
}

#[tokio::test]
async fn the_key_panel_reads_only_its_own_key_like_the_unfiltered_read() {
    let (base, client, store, path, _directory, _server, _state) = harness().await;
    let cookie = bootstrap_and_login(&client, &base).await;
    let mut keys = Vec::new();
    for name in ["panel-a", "panel-b", "panel-c"] {
        keys.push(store.create_client_key(key_input(name)).await.unwrap().id);
    }
    let key_b = keys[1];
    let pool = sqlite_pool(&path).await;
    let now = chrono::Utc::now();
    // Every key has rows in several closed hours and in the current one,
    // with a cancelled row, an in-flight row and a legacy row whose stored
    // model is empty.
    let statuses = [
        "success",
        "success",
        "failed",
        "cancelled",
        "pending",
        "success",
    ];
    let mut seq = 0usize;
    for (hours_ago, minute) in [(9, 5), (6, 40), (4, 30), (2, 59), (0, 1)] {
        let created = now - chrono::Duration::minutes(hours_ago * 60 + minute);
        for (index, key) in keys.iter().enumerate() {
            seq += 1;
            let status = statuses[(seq + index) % statuses.len()];
            sqlx::query(
               "INSERT INTO requests (id, client_key_id, protocol, model, status, input_tokens, output_tokens, cost_micros, latency_ms, first_byte_ms, created_at, route, priced) VALUES (?, ?, 'openai', ?, ?, ?, ?, ?, ?, ?, ?, 'r1', 1)",
           )
           .bind(format!("panel-{seq}"))
           .bind(key)
           .bind(if seq.is_multiple_of(7) { "" } else { "m" })
           .bind(status)
           .bind(100 + seq as i64)
           .bind(10 + seq as i64)
           .bind(500 + seq as i64 * 13)
           .bind(50 + seq as i64)
            .bind(if status == "success" { Some(20 + seq as i64) } else { None })
            .bind(created.to_rfc3339())
            .execute(&pool)
           .await
           .unwrap();
        }
    }

    // What the key's own raw rows add up to, under the key dimension's filter.
    let (requests, successful, input, output, cost): (i64, i64, i64, i64, i64) =
       sqlx::query_as(
           "SELECT COUNT(*), COALESCE(SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 0), COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0), COALESCE(SUM(cost_micros), 0) FROM requests WHERE client_key_id = ? AND status != 'cancelled' AND status NOT IN ('pending', 'routing')",
       )
       .bind(key_b)
       .fetch_one(&pool)
       .await
       .unwrap();
    let all_requests: i64 = sqlx::query_scalar(
       "SELECT COUNT(*) FROM requests WHERE status != 'cancelled' AND status NOT IN ('pending', 'routing')",
   )
   .fetch_one(&pool)
   .await
   .unwrap();
    assert!(
        all_requests > requests,
        "the other keys have traffic of their own"
    );

    // The unfiltered `key` grouping: the panel's row must be that read's row
    // for the key, whichever part of the history the rollup covers.
    macro_rules! check {
        () => {{
            let usage = client
                .get(format!("{base}/api/v1/usage?period=all&group_by=key"))
                .header("cookie", &cookie)
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            let row = usage["groups"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["client_key_id"].as_i64() == Some(key_b))
                .unwrap_or_else(|| panic!("the key has a row: {usage}"));
            let panel = store.key_panel_usage(key_b).await.unwrap();
            for measure in [
                "requests",
                "successful",
                "input_tokens",
                "output_tokens",
                "cost_micros",
                "avg_first_byte_ms",
                "last_active",
            ] {
                assert_eq!(panel[measure], row[measure], "{measure}: {panel} vs {row}");
            }
            assert_eq!(panel["requests"], requests, "{panel}");
            assert_eq!(panel["successful"], successful, "{panel}");
            assert_eq!(panel["input_tokens"], input, "{panel}");
            assert_eq!(panel["output_tokens"], output, "{panel}");
            assert_eq!(panel["cost_micros"], cost, "{panel}");
        }};
    }
    // Right after the upgrade nothing is rolled: the whole history is read raw.
    check!();
    // The background task has rolled every closed hour: the panel reads the
    // rollup for them and the current hour raw.
    while store.maintain_usage_rollup_step().await.unwrap() {}
    let rolled: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly WHERE dimension = 'key'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(rolled > 0, "the closed hours are in the rollup");
    check!();

    // A key without traffic answers zeros, not another key's figures.
    let idle = store
        .create_client_key(key_input("panel-idle"))
        .await
        .unwrap()
        .id;
    let panel = store.key_panel_usage(idle).await.unwrap();
    assert_eq!(panel["requests"], 0, "{panel}");
    assert_eq!(panel["last_active"], Value::Null, "{panel}");
}
