use super::*;
use crate::{
    plugin_install::{InstalledReview, start_install_reviewed},
    server::AppState,
};
use std::time::Duration;

const STATUS_COLUMNS: &str =
    "id, enabled, manifest, config, sha256, installed_at, generation, status";
const CONFIG_COLUMNS: &str = "id, installed_at, config";

pub(crate) async fn fixture() -> (tempfile::TempDir, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&dir.path().join("plugins.db"))
        .await
        .unwrap();
    let state = AppState::for_testing(store).await;
    state.store.pool.take_plugin_selects();
    (dir, state)
}

// A guest that calls the host in order and returns the final host response.
pub(crate) fn host_calls(requests: &[Value]) -> Vec<u8> {
    let mut data = String::new();
    let mut calls = String::new();
    let mut offset = 0;
    for request in requests {
        let text = request.to_string();
        data.push_str(&format!(r#"(data (i32.const {offset}) {text:?})"#));
        if offset != 0 {
            calls.push_str(" drop ");
        }
        calls.push_str(&format!(
            "i32.const {offset} i32.const {} call $host",
            text.len()
        ));
        offset += text.len();
    }
    assert!(offset < 1024);
    wat::parse_str(format!(
        r#"(module
          (import "env" "host_call" (func $host (param i32 i32) (result i64)))
          (memory (export "memory") 1)
          {data}
          (func (export "handle") (param i32 i32) (result i64) {calls}))"#
    ))
    .unwrap()
}

// Return the event input so tests can observe the configuration seen by the guest.
pub(crate) fn record(id: &str, priority: i64, enabled: bool) -> PluginRecord {
    let manifest = serde_json::from_value(json!({
        "id":id, "name":id, "version":"1.0.0", "priority":priority,
        "events":["relay.route.filter", "relay.strategy", "http.rpc", "plugin.disabled"],
        "permissions":["relay:write","rpc:read"]
    }))
    .unwrap();
    let wasm = wat::parse_str(
        r#"(module
        (memory (export "memory") 1)
        (func (export "handle") (param i32 i32) (result i64)
          local.get 0 i64.extend_i32_u i64.const 32 i64.shl
          local.get 1 i64.extend_i32_u i64.or))"#,
    )
    .unwrap();
    PluginRecord {
        id: id.into(),
        name: id.into(),
        version: "1.0.0".into(),
        enabled,
        status: if enabled { "enabled" } else { "disabled" }.into(),
        manifest,
        config: json!({}),
        wasm,
        ui_bundle: json!({}),
        sha256: id.into(),
        installed_at: String::new(),
        generation: 0,
        updated_at: String::new(),
    }
}

#[tokio::test]
async fn plugin_lookup_ignores_unrelated_ui() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    for id in ["alpha", "beta"] {
        store
            .insert_plugin(&record(id, 0, true), false)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE plugins SET ui_bundle = 'invalid-json' WHERE id = 'beta'")
        .execute(&store.pool)
        .await
        .unwrap();
    assert_eq!(store.plugin("alpha").await.unwrap().unwrap().id, "alpha");
    assert!(store.plugin("beta").await.is_err());
    assert!(store.plugin("missing").await.unwrap().is_none());
    let selects = store.pool.take_plugin_selects();
    assert_eq!(selects.len(), 3);
    assert!(
        selects
            .iter()
            .all(|(cols, by_id)| *by_id && cols.contains("wasm, ui_bundle"))
    );
    assert_eq!(subscribers(store, "http.rpc").await.unwrap().len(), 2);
    assert!(
        store
            .plugin_call_with_status("beta")
            .await
            .unwrap()
            .unwrap()
            .0
            .enabled
    );
    assert!(
        store
            .plugin_call_with_status("missing")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.pool.take_plugin_selects(),
        [
            (
                "id, enabled, manifest, config, sha256, installed_at, generation".into(),
                false
            ),
            (STATUS_COLUMNS.into(), true),
            (STATUS_COLUMNS.into(), true)
        ]
    );
    reload_shared(&state.plugins, store).await.unwrap();
    assert_eq!(
        store.pool.take_plugin_selects(),
        [(
            "id, enabled, status, manifest, installed_at, wasm, sha256, generation".into(),
            false
        )]
    );
    assert!(state.plugins.read().await.modules.contains_key("beta"));
}

#[tokio::test]
async fn bad_config_only_skips_its_owner_and_query_errors_propagate() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    for id in ["good", "bad", "off"] {
        let mut live = record(id, 0, true);
        live.manifest.permissions.push("kv".into());
        live.wasm =
            host_calls(&[json!({"capability":"kv.set","payload":{"key":"called","value":1}})]);
        store.insert_plugin(&live, false).await.unwrap();
    }
    sqlx::query("UPDATE plugins SET config = 'invalid-json' WHERE id = 'bad'")
        .execute(&store.pool)
        .await
        .unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    store
        .set_plugin_enabled("off", false, "disabled")
        .await
        .unwrap();
    filter_candidates(&state, "model", &[]).await.unwrap();
    assert_eq!(store.plugin_kv_keys("good").await.unwrap(), ["called"]);
    for id in ["bad", "off"] {
        assert!(store.plugin_kv_keys(id).await.unwrap().is_empty());
    }

    sqlx::query("ALTER TABLE plugins RENAME TO unavailable_plugins")
        .execute(&store.pool)
        .await
        .unwrap();
    assert!(matches!(
        filter_candidates(&state, "model", &[]).await,
        Err(HookError::SubscriptionsUnavailable("relay.route.filter"))
    ));
    assert!(matches!(
        rewrite_request(&state, &Default::default()).await,
        Err(HookError::SubscriptionsUnavailable(
            "relay.request.before_route"
        ))
    ));
}

#[tokio::test]
async fn filter_and_strategy_share_one_read() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    for (id, priority, enabled) in [
        ("beta", 1, true),
        ("alpha", 1, true),
        ("early", -1, true),
        ("off", 0, false),
    ] {
        store
            .insert_plugin(&record(id, priority, enabled), false)
            .await
            .unwrap();
    }
    reload_shared(&state.plugins, store).await.unwrap();
    let calls = state
        .plugins
        .read()
        .await
        .ordered_calls(store, &["relay.route.filter", "relay.strategy"])
        .await
        .unwrap();
    assert_eq!(
        route_calls(&calls)
            .map(|(event, r)| (event, r.id.as_str()))
            .collect::<Vec<_>>(),
        [
            ("relay.route.filter", "early"),
            ("relay.route.filter", "alpha"),
            ("relay.route.filter", "beta"),
            ("relay.strategy", "early"),
            ("relay.strategy", "alpha"),
            ("relay.strategy", "beta")
        ]
    );
    assert!(
        !state
            .plugins
            .read()
            .await
            .plugin_call(store, "off")
            .await
            .unwrap()
            .unwrap()
            .enabled
    );
    store.pool.take_plugin_selects();
    let candidates = [(1, "model".into())];
    assert_eq!(
        filter_candidates(&state, "model", &candidates)
            .await
            .unwrap(),
        candidates
    );
    assert_eq!(
        store.pool.take_plugin_selects(),
        [(CONFIG_COLUMNS.into(), false)]
    );

    store
        .set_plugin_config("early", &json!({"revision":2}))
        .await
        .unwrap();
    let calls = state
        .plugins
        .read()
        .await
        .ordered_calls(store, &["http.rpc"])
        .await
        .unwrap();
    let result = state
        .plugins
        .read()
        .await
        .invoke_tracked(
            store,
            &state.keys,
            &state.http(),
            &calls[0],
            "http.rpc",
            json!({}),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(result["config"]["revision"], 2);
}

#[tokio::test]
async fn dispatch_projection_omits_payloads() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    store
        .insert_plugin(&record("off", 0, false), false)
        .await
        .unwrap();
    let provider = crate::Provider {
        id: 1,
        name: "provider".into(),
        protocol: crate::ProviderProtocol::OpenAI,
        endpoint: String::new(),
        models: vec![],
        key_count: 0,
        group_id: String::new(),
        enabled: true,
        plugin_id: Some("off".into()),
        proxy_pool_id: None,
        rewrite: Default::default(),
    };
    let selection = crate::proxy::Selection::direct(state.http());
    let request = crate::protocol::ChatRequest::default();
    let (models, _) = provider_models(&state, &provider, Default::default(), &selection).await;
    assert!(models.unwrap_err().contains("disabled"));
    let fetch = provider_fetch(
        &state,
        &provider,
        Default::default(),
        &request,
        "model",
        Default::default(),
        &provider.rewrite,
        &[],
        None,
        &selection,
    )
    .await
    .unwrap_err();
    assert!(fetch.message.contains("disabled"));
    assert_eq!(
        store.pool.take_plugin_selects(),
        vec![(STATUS_COLUMNS.into(), true); 2]
    );

    // Exercise all five reads of one attempt, including background completion.
    rewrite_request(&state, &request).await.unwrap();
    filter_candidates(&state, "model", &[]).await.unwrap();
    rewrite_upstream(&state, &provider, "model", &json!({}), &[])
        .await
        .unwrap();
    rewrite_response(&state, "model", &json!({})).await.unwrap();
    observe_completion(&state, json!({}));
    let _drained = state
        .maintenance()
        .enter(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        store.pool.take_plugin_selects(),
        vec![(CONFIG_COLUMNS.into(), false); 5]
    );
}

async fn invoke(state: &AppState, record: &PluginRecord, event: &str) -> Result<Value, String> {
    state
        .plugins
        .read()
        .await
        .invoke_tracked(
            &state.store,
            &state.keys,
            &state.http(),
            record,
            event,
            json!({}),
            None,
            None,
            None,
        )
        .await
}

// Pause the first compilation on its blocking thread. The test itself runs on
// a single async worker, so an inline compiler would also stall the caller.
pub(crate) async fn pause_next_compile(
    state: &AppState,
) -> (
    std::sync::mpsc::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let pause = std::sync::Mutex::new(Some((entered, resume)));
    state.plugins.write().await.compiler.before_compile = Some(Arc::new(move || {
        let first = pause.lock().unwrap().take();
        if let Some((entered, resume)) = first {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    }));
    (release, started)
}

async fn pause_reload(
    state: &AppState,
) -> (
    std::sync::mpsc::Sender<()>,
    tokio::task::JoinHandle<Result<(), ReloadError>>,
) {
    let (release, started) = pause_next_compile(state).await;
    let task = spawn_reload(state);
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .unwrap()
        .unwrap();
    (release, task)
}

pub(crate) fn spawn_reload(state: &AppState) -> tokio::task::JoinHandle<Result<(), ReloadError>> {
    let shared = state.plugins.clone();
    let store = state.store.clone();
    tokio::spawn(async move { reload_shared(&shared, &store).await })
}

#[tokio::test]
async fn replica_refresh_drops_the_writer_and_retries_a_stale_publication() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    live.manifest
        .events
        .push("relay.request.before_route".into());
    store.insert_plugin(&live, false).await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    store.pool.take_plugin_selects();

    // A local change cannot slip between applying a snapshot and refreshing.
    let turn = crate::site_sync::sync_turn().await;
    let local = ReloadLease::for_change(&state.plugins);
    tokio::pin!(local);
    assert!(futures_util::poll!(local.as_mut()).is_pending());
    live.sha256 = "synced".into();
    store.insert_plugin(&live, true).await.unwrap();
    let (release, started) = pause_next_compile(&state).await;
    let gate = ReloadLease::acquire(&state.plugins).await;
    let refresh = state.plugins.write().await.reload(store);
    tokio::pin!(refresh);
    assert!(futures_util::poll!(refresh.as_mut()).is_pending());
    assert!(state.plugins.try_write().is_ok());
    drop(gate);
    tokio::select! {
        result = &mut refresh => panic!("refresh returned early: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), started) => result.unwrap().unwrap(),
    }
    assert!(state.plugins.try_write().is_ok());
    rewrite_request(&state, &Default::default()).await.unwrap();
    // Force the generation mismatch independently of the quarantine path.
    state.plugins.write().await.generation += 1;
    release.send(()).unwrap();
    refresh.await.unwrap();
    let reads = store.pool.take_plugin_selects();
    assert_eq!(
        reads
            .iter()
            .filter(|(cols, _)| cols.contains("wasm"))
            .count(),
        2
    );
    assert_eq!(state.plugins.read().await.generation, 3);
    let synced = store.plugin("live").await.unwrap().unwrap();
    invoke(&state, &synced, "http.rpc").await.unwrap();
    drop(turn);
    drop(local.await);
}

#[tokio::test]
async fn dispatch_uses_published_hooks_during_enable_and_upgrade() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, false);
    live.manifest
        .events
        .push("relay.request.before_route".into());
    let output = json!({"request":{"model":"published"}}).to_string();
    live.wasm = wat::parse_str(format!(
        r#"(module (memory (export "memory") 1)
        (data (i32.const 0) {output:?})
        (func (export "handle") (param i32 i32) (result i64) i64.const {}))"#,
        output.len()
    ))
    .unwrap();
    store.insert_plugin(&live, false).await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    let request = crate::protocol::ChatRequest::default();

    store
        .set_plugin_enabled("live", true, "enabled")
        .await
        .unwrap();
    let (release, publishing) = pause_reload(&state).await;
    assert_eq!(rewrite_request(&state, &request).await.unwrap(), request);
    release.send(()).unwrap();
    publishing.await.unwrap().unwrap();
    assert_eq!(
        rewrite_request(&state, &request).await.unwrap().model,
        "published"
    );

    // The replacement no longer subscribes. Until publication the old
    // subscription and old module must both stay live, including config edits.
    let mut replacement = record("live", 0, true);
    replacement.sha256 = "replacement".into();
    store.insert_plugin(&replacement, true).await.unwrap();
    let (release, publishing) = pause_reload(&state).await;
    store
        .set_plugin_config("live", &json!({"revision": 2}))
        .await
        .unwrap();
    assert_eq!(
        rewrite_request(&state, &request).await.unwrap().model,
        "published"
    );
    {
        let runtime = state.plugins.read().await;
        let rpc = runtime.plugin_call(store, "live").await.unwrap().unwrap();
        assert_eq!(rpc.sha256, live.sha256);
        assert_eq!(rpc.config["revision"], 2);
        let calls = runtime
            .ordered_calls(store, &["relay.request.before_route"])
            .await
            .unwrap();
        assert_eq!(calls[0].config, rpc.config);
    }
    release.send(()).unwrap();
    publishing.await.unwrap().unwrap();
    assert_eq!(rewrite_request(&state, &request).await.unwrap(), request);
    let rpc = state
        .plugins
        .read()
        .await
        .plugin_call(store, "live")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rpc.sha256, replacement.sha256);
    assert_eq!(rpc.config["revision"], 2);

    // A withdrawn live row vetoes the old subscription even before a swap.
    store
        .set_plugin_config("live", &json!({"revision":3}))
        .await
        .unwrap();
    store
        .set_plugin_enabled("live", false, "disabled")
        .await
        .unwrap();
    let runtime = state.plugins.read().await;
    assert!(
        runtime
            .ordered_calls(store, &["http.rpc"])
            .await
            .unwrap()
            .is_empty()
    );
    store.delete_plugin("live").await.unwrap();
    assert!(runtime.plugin_call(store, "live").await.unwrap().is_none());
    replacement.installed_at = "new".into();
    store.insert_plugin(&replacement, false).await.unwrap();
    assert!(
        runtime
            .ordered_calls(store, &["http.rpc"])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(runtime.plugin_call(store, "live").await.unwrap().is_none());
}

#[tokio::test]
async fn reload_prepare_allows_live_hook() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let live = record("live", 0, true);
    store.insert_plugin(&live, false).await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    let (release, publishing) = pause_reload(&state).await;
    let second = ReloadLease::acquire(&state.plugins);
    tokio::pin!(second);
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    // Neither the compiler nor a queued publisher holds a runtime guard.
    assert!(state.plugins.try_write().is_ok());
    let result = tokio::time::timeout(Duration::from_secs(5), invoke(&state, &live, "http.rpc"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["event"], "http.rpc");
    release.send(()).unwrap();
    publishing.await.unwrap().unwrap();

    let lease = second.await;
    store
        .set_plugin_enabled("live", false, "disabled")
        .await
        .unwrap();
    lease.publish(store, None).await.unwrap();
    assert_eq!(state.plugins.read().await.generation, 3);
    assert_eq!(
        invoke(&state, &live, "http.rpc").await.unwrap_err(),
        "plugin runtime changing"
    );
    let disabled = store.plugin("live").await.unwrap().unwrap();
    assert_eq!(
        invoke(&state, &disabled, "plugin.disabled").await.unwrap()["event"],
        "plugin.disabled"
    );
    assert!(store.insert_plugin(&live, true).await.is_err());
}

#[tokio::test]
async fn reload_retries_stale_quarantine_once() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut broken = record("race", 0, true);
    broken.wasm.clear();
    store.insert_plugin(&broken, false).await.unwrap();
    let (release, publishing) = pause_reload(&state).await;
    let mut repaired = record("race", 0, true);
    repaired.sha256 = "repaired".into();
    store.insert_plugin(&repaired, true).await.unwrap();
    release.send(()).unwrap();
    publishing.await.unwrap().unwrap();
    assert_eq!(
        store
            .pool
            .take_plugin_selects()
            .iter()
            .filter(|(cols, _)| cols.contains("wasm"))
            .count(),
        2
    );
    let repaired = store.plugin("race").await.unwrap().unwrap();
    assert!(repaired.enabled);
    assert_eq!(
        invoke(&state, &broken, "http.rpc").await.unwrap_err(),
        "plugin runtime changing"
    );
    invoke(&state, &repaired, "http.rpc").await.unwrap();

    store.insert_plugin(&broken, true).await.unwrap();
    sqlx::query("CREATE TRIGGER skip_quarantine BEFORE UPDATE OF status ON plugins WHEN NEW.status = 'error' BEGIN SELECT RAISE(IGNORE); END")
        .execute(&store.pool).await.unwrap();
    store.pool.take_plugin_selects();
    assert!(matches!(
        reload_shared(&state.plugins, store).await,
        Err(ReloadError::Stale)
    ));
    assert_eq!(store.pool.take_plugin_selects().len(), 2);
    assert_eq!(state.plugins.read().await.generation, 1);
    invoke(&state, &repaired, "http.rpc").await.unwrap();
}

#[tokio::test]
async fn reload_failure_preserves_pair() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    live.manifest.permissions.push("session".into());
    store.insert_plugin(&live, false).await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    let hub = state.plugins.read().await.sessions["live"].clone();

    let mut bad = record("broken", 0, true);
    bad.wasm.clear();
    store.insert_plugin(&bad, false).await.unwrap();
    state.plugins.write().await.compiler.before_compile =
        Some(Arc::new(|| panic!("worker stopped")));
    assert!(matches!(
        reload_shared(&state.plugins, store).await,
        Err(ReloadError::Worker(_))
    ));
    state.plugins.write().await.compiler.before_compile = None;
    assert!(store.plugin("broken").await.unwrap().unwrap().enabled);
    sqlx::query("UPDATE plugins SET manifest = 'invalid-json' WHERE id = 'broken'")
        .execute(&store.pool)
        .await
        .unwrap();
    assert!(matches!(
        reload_shared(&state.plugins, store).await,
        Err(ReloadError::Store(_))
    ));
    assert_eq!(state.plugins.read().await.generation, 1);
    assert!(Arc::ptr_eq(
        &hub,
        &state.plugins.read().await.sessions["live"]
    ));
    invoke(&state, &live, "http.rpc").await.unwrap();

    store.insert_plugin(&bad, true).await.unwrap();
    let lease = ReloadLease::acquire(&state.plugins).await;
    assert!(matches!(
        lease
            .publish(store, Some((&bad.id, &bad.sha256, true)))
            .await,
        Err(ReloadError::InvalidModule)
    ));
    let isolated = store.plugin("broken").await.unwrap().unwrap();
    assert_eq!(isolated.status, "error");
    assert!(!isolated.enabled);
    assert_eq!(
        invoke(&state, &bad, "http.rpc").await.unwrap_err(),
        "plugin not loaded"
    );
    reload_shared(&state.plugins, store).await.unwrap();
    assert_eq!(
        store.plugin("broken").await.unwrap().unwrap().updated_at,
        isolated.updated_at
    );
    assert!(Arc::ptr_eq(
        &hub,
        &state.plugins.read().await.sessions["live"]
    ));
    invoke(&state, &live, "http.rpc").await.unwrap();
}

#[tokio::test]
async fn install_cannot_overwrite_a_snapshot_or_write_after_pairing() {
    // A role change alone must stop inserts and replacements. A different
    // package must also stop an upgrade if the site was promoted again.
    for (fresh, promoted, enabled) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, true, true),
    ] {
        let (_dir, state) = fixture().await;
        let store = &state.store;
        let mut live = record("live", 0, enabled);
        if !fresh {
            store.insert_plugin(&live, false).await.unwrap();
        }
        live.manifest.permissions.push("kv".into());
        live.wasm = host_calls(&[
            json!({"capability":"kv.set","payload":{"key":"value","value":"stale"}}),
            json!({"capability":"kv.delete","payload":{"key":"keep"}}),
        ]);
        let (release, validating) = pause_next_compile(&state).await;
        let job = start_install_reviewed(
            &state,
            Package {
                manifest: live.manifest,
                wasm: live.wasm,
                sha256: "local".into(),
                ui: HashMap::new(),
            },
            InstalledReview::Unreviewed,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), validating)
            .await
            .unwrap()
            .unwrap();
        {
            let _turn = crate::site_sync::sync_turn().await;
            sqlx::query("INSERT INTO site_replication (id, site_role) VALUES (1, 'replica') ON CONFLICT (id) DO UPDATE SET site_role = 'replica'")
                .execute(&store.pool).await.unwrap();
            if promoted {
                // Same ID, enabled flag and version, different package.
                sqlx::query("UPDATE plugins SET sha256 = 'synced' WHERE id = 'live'")
                    .execute(&store.pool)
                    .await
                    .unwrap();
                store.plugin_kv_set("live", "keep", "synced").await.unwrap();
            }
            state.plugins.write().await.reload(store).await.unwrap();
            if promoted {
                sqlx::query("UPDATE site_replication SET site_role = 'primary' WHERE id = 1")
                    .execute(&store.pool)
                    .await
                    .unwrap();
            }
        }
        release.send(()).unwrap();
        let _drained = state
            .maintenance()
            .enter(Duration::from_secs(5))
            .await
            .unwrap();
        let result = job.snapshot();
        assert_eq!(result.phase, "failed");
        assert!(!result.stored);
        assert!(
            result
                .error
                .unwrap()
                .contains("changed during installation")
        );
        assert_eq!(state.plugins.read().await.generation, 1);
        if promoted {
            assert_eq!(store.plugin_kv_keys("live").await.unwrap(), ["keep"]);
        }
        let saved = store.plugin("live").await.unwrap();
        if fresh {
            assert!(saved.is_none());
        } else {
            assert_eq!(
                saved.unwrap().sha256,
                if promoted { "synced" } else { "live" }
            );
        }
    }
}

#[tokio::test]
async fn committed_migration_blocks_the_old_guest_before_the_runtime_swap() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    live.manifest
        .permissions
        .extend(["session".to_owned(), "kv".to_owned()]);
    live.wasm = host_calls(&[
        json!({"capability":"kv.set","payload":{"key":"old","value":"resurrected"}}),
        json!({"capability":"kv.delete","payload":{"key":"new"}}),
        json!({"capability":"kv.get","payload":{"key":"new"}}),
    ]);
    store.insert_plugin(&live, false).await.unwrap();
    store.plugin_kv_set("live", "old", "before").await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();
    store
        .insert_plugin(&record("other", 0, false), false)
        .await
        .unwrap();
    sqlx::query("UPDATE plugins SET manifest = 'invalid-json' WHERE id = 'other'")
        .execute(&store.pool)
        .await
        .unwrap();

    // Keep a reader through commit so the writer cannot yet publish. The
    // package changes even though the installation and version stay the same.
    let runtime = state.plugins.read().await;
    let old_hub = runtime.sessions["live"].clone();
    let job = start_install_reviewed(
        &state,
        Package {
            manifest: live.manifest.clone(),
            wasm: host_calls(&[
                json!({"capability":"kv.delete","payload":{"key":"old"}}),
                json!({"capability":"kv.set","payload":{"key":"new","value":"after"}}),
            ]),
            sha256: "replacement".into(),
            ui: HashMap::new(),
        },
        InstalledReview::Present {
            sha256: live.sha256.clone(),
            enabled: live.enabled,
        },
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !job.snapshot().stored {
            assert_ne!(job.snapshot().phase, "failed");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let stale = runtime.plugin_call(store, "live").await.unwrap().unwrap();
    let response = runtime
        .invoke_tracked(
            store,
            &state.keys,
            &state.http(),
            &stale,
            "http.rpc",
            json!({}),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(response["ok"], false);
    assert_eq!(store.plugin_kv_keys("live").await.unwrap(), ["new"]);
    drop(runtime);

    let _drained = state
        .maintenance()
        .enter(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(job.snapshot().phase, "done");
    let runtime = state.plugins.read().await;
    assert_eq!(runtime.modules["live"].call.sha256, "replacement");
    assert!(!Arc::ptr_eq(&runtime.sessions["live"], &old_hub));
}

#[tokio::test]
async fn rpc_cannot_restore_a_migrated_key_after_the_original_package_returns() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    live.manifest.permissions.push("kv".into());
    let delete = json!({"capability":"kv.delete","payload":{"key":"old"}});
    live.wasm = host_calls(&[
        json!({"capability":"kv.get","payload":{"key":"old"}}),
        delete.clone(),
    ]);
    store.insert_plugin(&live, false).await.unwrap();
    reload_shared(&state.plugins, store).await.unwrap();

    // Pin the RPC before releasing the runtime guard, as the admin route does.
    let runtime = state.plugins.read().await;
    let call = runtime.plugin_call(store, "live").await.unwrap().unwrap();
    let rpc = runtime.invocation((&call).into(), "http.rpc").unwrap();
    drop(runtime);
    let write = async |owner: &PluginOwner| {
        dispatch_capability(
            store,
            &state.keys,
            &state.http(),
            owner,
            &live.manifest,
            &rpc.logs,
            "kv.set",
            json!({"key":"old","value":"original"}),
            None,
            None,
        )
        .await
    };
    store
        .set_plugin_config("live", &json!({"edited":true}))
        .await
        .unwrap();
    write(&rpc.owner).await.unwrap();

    for (digest, wasm, generation) in [
        ("other", host_calls(&[delete]), 1),
        ("live", live.wasm.clone(), 2),
    ] {
        let job = start_install_reviewed(
            &state,
            Package {
                manifest: live.manifest.clone(),
                wasm,
                sha256: digest.into(),
                ui: HashMap::new(),
            },
            InstalledReview::Unreviewed,
        )
        .await
        .unwrap();
        let _drained = state
            .maintenance()
            .enter(Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(job.snapshot().phase, "done");
        let saved = store.plugin("live").await.unwrap().unwrap();
        assert_eq!(saved.generation, generation);
        assert_eq!(
            state.plugins.read().await.modules["live"].call.generation,
            generation
        );
    }
    assert_eq!(
        write(&rpc.owner).await.unwrap_err(),
        "plugin changed during invocation"
    );
    assert!(store.plugin_kv_get("live", "old").await.unwrap().is_none());
    let current = state
        .plugins
        .read()
        .await
        .plugin_call(store, "live")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.sha256, call.sha256);
    write(&CallRef::from(&current).owner("http.rpc"))
        .await
        .unwrap();
}

#[tokio::test]
async fn undeliverable_kv_keys_rolls_back_even_when_the_guest_returns_success() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    // Allow the large enumeration to reach the ABI response limit.
    live.manifest.timeout_ms = MAX_TIMEOUT_MS;
    live.manifest
        .permissions
        .extend(["kv".to_owned(), "log".to_owned()]);
    store.insert_plugin(&live, false).await.unwrap();
    // Both enumerations fit the 4 MiB read budget. The first exceeds the
    // guest's single memory page, the second the host's 1 MiB response limit.
    for (first, last) in [(1, 400), (401, 5000)] {
        sqlx::query(
            "WITH RECURSIVE n(i) AS (VALUES(?) UNION ALL SELECT i+1 FROM n WHERE i<?)
             INSERT INTO plugin_kv (plugin_id, key, value) SELECT 'live', printf('%0220d', i), '' FROM n",
        )
        .bind(first)
        .bind(last)
        .execute(&store.pool)
        .await
        .unwrap();
        let job = start_install_reviewed(
            &state,
            Package {
                manifest: live.manifest.clone(),
                wasm: host_calls(&[
                    json!({"capability":"kv.set","payload":{"key":"partial","value":1}}),
                    json!({"capability":"kv.keys"}),
                    // Drop the failed response and return a successful host response.
                    json!({"capability":"log.write","payload":{"message":"done"}}),
                ]),
                sha256: "upgrade".into(),
                ui: HashMap::new(),
            },
            InstalledReview::Present {
                sha256: live.sha256.clone(),
                enabled: live.enabled,
            },
        )
        .await
        .unwrap();
        let _drained = state
            .maintenance()
            .enter(Duration::from_secs(5))
            .await
            .unwrap();
        let result = job.snapshot();
        assert_eq!(result.phase, "failed");
        assert!(!result.stored);
        assert!(
            result
                .error
                .unwrap()
                .contains("migration KV operation failed")
        );
        let saved = store.plugin("live").await.unwrap().unwrap();
        assert_eq!(saved.sha256, live.sha256);
        assert_eq!(saved.generation, live.generation);
        assert!(
            store
                .plugin_kv_get("live", "partial")
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn enabled_upgrade_commits_package_and_kv_together() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    let mut live = record("live", 0, true);
    live.manifest.permissions.push("kv".into());
    store.insert_plugin(&live, false).await.unwrap();
    store.plugin_kv_set("live", "old", "before").await.unwrap();
    // A silent failure on the last key must undo the preceding write and
    // the package update, and release the install slot for retry.
    sqlx::query(
        "CREATE TRIGGER skip_delete BEFORE DELETE ON plugin_kv BEGIN SELECT RAISE(IGNORE); END",
    )
    .execute(&store.pool)
    .await
    .unwrap();
    for retry in [false, true] {
        let job = start_install_reviewed(
            &state,
            Package {
                manifest: live.manifest.clone(),
                wasm: host_calls(&[
                    json!({"capability":"kv.get","payload":{"key":"old"}}),
                    json!({"capability":"kv.set","payload":{"key":"new","value":7}}),
                    json!({"capability":"kv.delete","payload":{"key":"old"}}),
                    json!({"capability":"kv.keys"}),
                ]),
                sha256: "upgrade".into(),
                ui: HashMap::new(),
            },
            InstalledReview::Present {
                sha256: live.sha256.clone(),
                enabled: live.enabled,
            },
        )
        .await
        .unwrap();
        let _drained = state
            .maintenance()
            .enter(Duration::from_secs(5))
            .await
            .unwrap();
        let result = job.snapshot();
        assert_eq!(result.stored, retry, "{result:?}");
        let saved = store.plugin("live").await.unwrap().unwrap();
        assert_eq!(saved.generation, i64::from(retry));
        if retry {
            assert_eq!(result.phase, "done");
            assert_eq!(saved.sha256, "upgrade");
            assert_eq!(store.plugin_kv_keys("live").await.unwrap(), ["new"]);
            assert_eq!(
                store.plugin_kv_get("live", "new").await.unwrap().as_deref(),
                Some("7")
            );
        } else {
            assert_eq!(result.phase, "failed");
            assert!(result.error.unwrap().contains("did not persist"));
            assert_eq!(saved.sha256, live.sha256);
            assert_eq!(store.plugin_kv_keys("live").await.unwrap(), ["old"]);
            sqlx::query("DROP TRIGGER skip_delete")
                .execute(&store.pool)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn install_reports_storage_after_reload_failure() {
    let (_dir, state) = fixture().await;
    let store = &state.store;
    store
        .insert_plugin(&record("broken", 0, true), false)
        .await
        .unwrap();
    sqlx::query("UPDATE plugins SET manifest = 'invalid-json' WHERE id = 'broken'")
        .execute(&store.pool)
        .await
        .unwrap();

    let fresh = record("fresh", 0, false);
    let package = Package {
        manifest: fresh.manifest,
        wasm: fresh.wasm,
        sha256: fresh.sha256,
        ui: HashMap::new(),
    };
    let job = start_install_reviewed(&state, package, InstalledReview::Absent)
        .await
        .unwrap();
    let _drained = state
        .maintenance()
        .enter(Duration::from_secs(5))
        .await
        .unwrap();
    let snapshot = job.snapshot();
    assert_eq!(snapshot.phase, "failed");
    assert!(snapshot.stored);
    assert!(snapshot.error.unwrap().contains("reload failed"));
    assert!(store.plugin("fresh").await.unwrap().is_some());
    assert_eq!(state.plugins.read().await.generation, 0);
}
