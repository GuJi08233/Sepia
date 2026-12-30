use crate::{Provider, proxy::ProxySelectError, server::AppState, store::ProviderMonitor};
use chrono::Utc;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

fn setting_u64(settings: &HashMap<String, Value>, key: &str) -> Option<u64> {
    settings.get(key).and_then(Value::as_u64)
}

fn exempt_status_codes(settings: &HashMap<String, Value>) -> Vec<u16> {
    settings
        .get("provider_monitor_exempt_status_codes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_u64)
        .filter_map(|code| u16::try_from(code).ok())
        .collect()
}

fn http_status_succeeded(status_code: u16, exempt_codes: &[u16]) -> bool {
    (100..400).contains(&status_code) || exempt_codes.contains(&status_code)
}

fn is_connect_407(error: &reqwest::Error) -> bool {
    use hyper_util::client::legacy::connect::{HttpConnector, proxy::Tunnel};
    use std::error::Error;

    // hyper-util exposes TunnelError through Service, without re-exporting it.
    type TunnelError = <Tunnel<HttpConnector> as tower::Service<http::Uri>>::Error;
    let mut source = error.source();
    while let Some(cause) = source {
        if matches!(
            cause.downcast_ref::<TunnelError>(),
            Some(TunnelError::ProxyAuthRequired)
        ) {
            return true;
        }
        source = cause.source();
    }
    false
}

fn is_due(
    last_checked_at: Option<&str>,
    last_skipped: Option<Instant>,
    interval_seconds: i64,
) -> bool {
    if last_skipped.is_some_and(|at| at.elapsed().as_secs() < interval_seconds as u64) {
        return false;
    }
    let Some(last_checked_at) = last_checked_at else {
        return true;
    };
    let Ok(last_checked_at) = chrono::DateTime::parse_from_rfc3339(last_checked_at) else {
        return true;
    };
    Utc::now()
        .signed_duration_since(last_checked_at.with_timezone(&Utc))
        .num_seconds()
        >= interval_seconds
}

pub async fn check_provider(
    state: &AppState,
    provider: Provider,
    mut monitor: ProviderMonitor,
    timeout_seconds: i64,
    exempt_codes: &[u16],
) -> Result<bool, String> {
    monitor.timeout_seconds = timeout_seconds;
    let changed = run_check(state, provider, monitor, exempt_codes).await?;
    Ok(changed.unwrap_or(false))
}

// None means the proxy prevented a provider observation. Only recorded
// checks advance last_checked_at or report a status change.
async fn run_check(
    state: &AppState,
    provider: Provider,
    monitor: ProviderMonitor,
    exempt_codes: &[u16],
) -> Result<Option<bool>, String> {
    let addresses = state.store.provider_endpoints(provider.id).await?;
    let endpoints: Vec<String> = if addresses.is_empty() {
        vec![provider.endpoint.clone()]
    } else {
        addresses
            .into_iter()
            .map(|address| address.endpoint)
            .collect()
    };
    let mut last_error = None;
    let mut last_latency = None;
    for endpoint in &endpoints {
        // Availability is a property of the host, not of one API route: strip
        // the trailing protocol version segment exactly like inference's
        // `api_base` and GET the base address, so gateways that answer 404 on
        // a bare `/v1` are not marked offline while they serve requests.
        let base =
            crate::relay::api_base(endpoint.trim(), crate::relay::outbound_protocol(&provider));
        let parsed = match reqwest::Url::parse(&base) {
            Ok(url) if matches!(url.scheme(), "http" | "https") => url,
            _ => {
                last_error
                    .get_or_insert_with(|| "provider monitor requires an HTTP(S) endpoint".into());
                continue;
            }
        };
        let snapshot = state.snapshots.get();
        // A pooled connection could bypass the connector entirely. Use a
        // one-probe client so this flag belongs to exactly this request.
        let connected = Arc::new(AtomicBool::new(false));
        let selection = state
            .proxies
            .select_with_client(
                &state.store,
                &state.keys,
                provider.proxy_pool_id,
                snapshot.proxy_pool_enabled,
                state.http(),
                |candidate| {
                    let connected = Arc::clone(&connected);
                    candidate
                        .client_builder(snapshot.connect_timeout_seconds, false)?
                        .connector_layer(tower::util::MapResponseLayer::new(move |connection| {
                            // reqwest has completed TCP and any CONNECT/TLS handshake.
                            connected.store(true, Ordering::Relaxed);
                            connection
                        }))
                        .build()
                        .map_err(|error| error.to_string())
                },
            )
            .await;
        let selection = match selection {
            Ok(selection) => selection,
            // A later selection failure cannot invalidate an earlier probe.
            Err(_) if last_latency.is_some() => break,
            Err(ProxySelectError::NoCandidates) => return Ok(None),
            Err(error) => return Err(error.to_string()),
        };
        let started = std::time::Instant::now();
        let mut request = selection
            .client
            .get(parsed)
            .timeout(Duration::from_secs(monitor.timeout_seconds as u64));
        for (name, value) in crate::rewrite::header_pairs(&provider.rewrite) {
            request = request.header(name, value);
        }
        let result = request.send().await;
        let latency = started.elapsed().as_millis() as i64;
        // CONNECT challenges arrive as connector errors, ordinary proxy
        // challenges as responses. Neither is a provider observation.
        if selection.entry_id.is_some()
            && match &result {
                Ok(response) => {
                    response.status() == reqwest::StatusCode::PROXY_AUTHENTICATION_REQUIRED
                }
                Err(error) => is_connect_407(error),
            }
        {
            state
                .proxies
                .record(
                    &state.store,
                    &selection,
                    false,
                    latency,
                    "proxy returned HTTP 407",
                )
                .await;
            continue;
        }
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                let message = error.to_string();
                // The total deadline can expire before the connector's own
                // timeout, in which case reqwest omits the connect error.
                let handshake_timeout = selection.entry_id.is_some()
                    && error.is_timeout()
                    && !connected.load(Ordering::Relaxed);
                if error.is_connect() || handshake_timeout {
                    state
                        .proxies
                        .record(&state.store, &selection, false, latency, &message)
                        .await;
                }
                last_latency = Some(latency);
                last_error = Some(message);
                continue;
            }
        };
        let status_code = response.status().as_u16();
        let ok = http_status_succeeded(status_code, exempt_codes);
        let error = (!ok).then(|| format!("provider endpoint returned HTTP {status_code}"));
        state
            .proxies
            .record(
                &state.store,
                &selection,
                true,
                latency,
                error.as_deref().unwrap_or_default(),
            )
            .await;
        last_latency = Some(latency);
        if ok {
            last_error = None;
            break;
        }
        last_error = error;
    }
    if last_latency.is_none() && last_error.is_none() {
        return Ok(None);
    }
    let ok = last_error.is_none();
    let (_, changed) = state
        .store
        .record_provider_monitor_check_with_thresholds(
            provider.id,
            ok,
            last_latency,
            last_error.as_deref(),
            monitor.failure_threshold,
            monitor.recovery_threshold,
        )
        .await?;
    Ok(Some(changed))
}

pub fn spawn(state: AppState) {
    tokio::spawn(async move {
        let mut skipped_at = HashMap::new();
        loop {
            let settings = match state.store.settings().await {
                Ok(settings) => settings,
                Err(message) => {
                    eprintln!("provider monitor settings read failed: {message}");
                    HashMap::new()
                }
            };
            let exempt_codes = exempt_status_codes(&settings);
            let monitors = match state.store.provider_monitors().await {
                Ok(monitors) => monitors,
                Err(message) => {
                    eprintln!("provider monitor read failed: {message}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            let mut checked = false;
            let mut changed = false;
            // Carry skips only for enabled monitors still waiting out their interval.
            let previous_skips = std::mem::take(&mut skipped_at);
            for mut monitor in monitors.into_iter().filter(|monitor| monitor.enabled) {
                let id = monitor.provider_id;
                let interval = setting_u64(&settings, "provider_monitor_interval_seconds")
                    .map_or(monitor.interval_seconds, |value| value as i64);
                let skipped = previous_skips.get(&id).copied();
                if !is_due(monitor.last_checked_at.as_deref(), skipped, interval) {
                    if let Some(at) = skipped {
                        skipped_at.insert(id, at);
                    }
                    continue;
                }
                monitor.timeout_seconds =
                    setting_u64(&settings, "provider_monitor_timeout_seconds")
                        .map_or(monitor.timeout_seconds, |value| value as i64);
                monitor.failure_threshold =
                    setting_u64(&settings, "provider_monitor_failure_threshold")
                        .map_or(monitor.failure_threshold, |value| value as i64);
                monitor.recovery_threshold =
                    setting_u64(&settings, "provider_monitor_recovery_threshold")
                        .map_or(monitor.recovery_threshold, |value| value as i64);
                let provider = match state.store.provider(monitor.provider_id).await {
                    Ok(provider) if provider.enabled => provider,
                    Ok(_) => continue,
                    Err(message) => {
                        eprintln!("provider monitor provider read failed: {message}");
                        continue;
                    }
                };
                match run_check(&state, provider, monitor, &exempt_codes).await {
                    Ok(Some(status_changed)) => {
                        checked = true;
                        changed |= status_changed;
                    }
                    Ok(None) => {
                        // Throttle proxy-only attempts without writing a fictitious check.
                        skipped_at.insert(id, Instant::now());
                    }
                    Err(message) => eprintln!("provider monitor check failed: {message}"),
                }
            }
            if checked {
                if changed {
                    if let Err(message) = state.snapshots.refresh(&state.store).await {
                        eprintln!("provider monitor snapshot refresh failed: {message}");
                    }
                    state.events.publish(&["providers", "routes"]);
                } else {
                    state.events.publish(&["providers"]);
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{Duration, Instant, http_status_succeeded, is_due};

    #[test]
    fn proxy_only_attempts_respect_the_current_monitor_interval() {
        let skipped = Instant::now() - Duration::from_secs(10);
        assert!(is_due(None, None, 60));
        assert!(!is_due(None, Some(skipped), 60));
        assert!(is_due(None, Some(skipped), 5));
    }

    #[test]
    fn only_non_error_or_exempt_http_statuses_keep_provider_online() {
        let exempt = [401_u16, 403_u16];
        assert!(http_status_succeeded(200, &exempt));
        assert!(http_status_succeeded(302, &exempt));
        assert!(http_status_succeeded(401, &exempt));
        assert!(!http_status_succeeded(401, &[]));
        assert!(!http_status_succeeded(500, &exempt));
    }
}
