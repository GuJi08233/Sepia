use futures_util::TryStreamExt;
use sqlx::Row;
use std::collections::{BTreeSet, HashSet};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};

use crate::{ProviderProtocol, Store};

/// Store-level guard for route candidate weights: a supplied non-empty list
/// must cover every candidate. Management handlers also reject an explicit
/// empty list; direct store callers treat it as omitted (preserving rows).
pub(crate) fn validate_route_weights(
    candidates: usize,
    weights: Option<&[i64]>,
) -> Result<(), String> {
    if let Some(weights) = weights
        && !weights.is_empty()
        && weights.len() != candidates
    {
        return Err("weights must match candidates".into());
    }
    Ok(())
}
pub struct RouteUpdate<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    pub description: &'a str,
    pub patterns: &'a [String],
    pub is_default: bool,
    pub list_members: bool,
    pub enabled: bool,
    pub candidates: &'a [(i64, String)],
    /// `None` keeps the stored strategy.
    pub strategy: Option<&'a str>,
    /// Parallel to `candidates`; `None` keeps stored weights by candidate
    /// identity, missing entries default to weight 1.
    pub weights: Option<&'a [i64]>,
    /// Built-in outbound request rewriting (replaces the stored config).
    pub rewrite: &'a crate::rewrite::RewriteConfig,
}
pub struct ProviderUpdate<'a> {
    pub id: i64,
    pub name: &'a str,
    pub protocol: ProviderProtocol,
    pub endpoint: &'a str,
    pub models: &'a [String],
    pub group: &'a str,
    pub enabled: bool,
    pub plugin_id: Option<&'a str>,
    pub mode: &'a str,
    /// Outbound proxy pool binding; `None` connects directly.
    pub proxy_pool_id: Option<i64>,
    /// Built-in outbound request rewriting (replaces the stored config).
    pub rewrite: &'a crate::rewrite::RewriteConfig,
}
/// Partial provider edit for the MCP surface: only the fields an agent may
/// change are exposed, everything else (plugin binding, channel mode, enabled
/// state) is read back and preserved. `None` keeps the stored value; an
/// explicit empty `models` list is rejected, never a wipe.
#[derive(Debug, Default)]
pub struct ProviderPatch<'a> {
    pub name: Option<&'a str>,
    pub endpoint: Option<&'a str>,
    pub models: Option<&'a [String]>,
    pub group: Option<&'a str>,
    /// Upstream protocol; `None` keeps the stored one.
    pub protocol: Option<ProviderProtocol>,
    /// Outbound proxy pool binding, three-state: `None` keeps the stored
    /// binding, `Some(None)` connects directly, `Some(Some(id))` binds a pool
    /// that must exist.
    pub proxy_pool_id: Option<Option<i64>>,
    /// Built-in outbound request rewriting; `None` keeps the stored rules.
    pub rewrite: Option<RewritePatch>,
    pub monitor: Option<ProviderMonitorPatch>,
    pub auto_sync_models: Option<bool>,
}

#[derive(Debug, serde::Deserialize)]
pub struct ProviderMonitorPatch {
    pub enabled: bool,
    pub interval_seconds: Option<i64>,
    pub timeout_seconds: Option<i64>,
    pub failure_threshold: Option<i64>,
    pub recovery_threshold: Option<i64>,
}

#[derive(Default)]
pub struct RoutePatch<'a> {
    pub slug: Option<&'a str>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
    pub patterns: Option<&'a [String]>,
    pub is_default: Option<bool>,
    pub list_members: Option<bool>,
    pub candidates: Option<&'a [(i64, String)]>,
    pub strategy: Option<&'a str>,
    pub weights: Option<&'a [i64]>,
    pub max_attempts: Option<Option<i64>>,
    pub rewrite: Option<RewritePatch>,
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct RewritePatch {
    #[serde(default)]
    pub headers: Option<Vec<crate::rewrite::HeaderRule>>,
    #[serde(default)]
    pub param_replace: Option<Vec<crate::rewrite::ParamReplaceRule>>,
    #[serde(default)]
    pub prompt_replace: Option<Vec<crate::rewrite::PromptReplaceRule>>,
    #[serde(default)]
    pub param_defaults: Option<Vec<crate::rewrite::ParamDefaultRule>>,
}

fn apply_rewrite_patch(
    mut stored: crate::rewrite::RewriteConfig,
    patch: RewritePatch,
) -> Result<crate::rewrite::RewriteConfig, String> {
    if let Some(headers) = patch.headers {
        let previous = stored.headers.clone();
        stored.headers = headers;
        crate::rewrite::restore_redacted_headers(&mut stored.headers, &previous);
    }
    if let Some(values) = patch.param_replace {
        stored.param_replace = values;
    }
    if let Some(values) = patch.prompt_replace {
        stored.prompt_replace = values;
    }
    if let Some(values) = patch.param_defaults {
        stored.param_defaults = values;
    }
    crate::rewrite::validate(&stored)?;
    Ok(stored)
}

pub(crate) fn validate_provider_fields(
    name: &str,
    endpoint: &str,
    models: &[String],
    plugin_id: Option<&str>,
    mode: &str,
) -> Result<(), String> {
    if name.trim().is_empty() {
        return Err("provider name required".into());
    }
    if models.is_empty() {
        return Err("provider models required".into());
    }
    if mode != "single" && mode != "unified" {
        return Err("mode must be single or unified".into());
    }
    validate_provider_endpoint(endpoint, plugin_id)
}

pub(crate) fn validate_provider_endpoint(
    endpoint: &str,
    plugin_id: Option<&str>,
) -> Result<(), String> {
    let endpoint = endpoint.trim();
    if plugin_id.is_some() && endpoint.is_empty() {
        return Ok(());
    }
    let parsed = url::Url::parse(endpoint).map_err(|_| "invalid provider endpoint")?;
    if plugin_id.is_some() && parsed.scheme() == "plugin" {
        if parsed.host_str().is_some_and(|host| !host.is_empty()) {
            return Ok(());
        }
        return Err("plugin provider endpoint must name a plugin".into());
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err("provider endpoint must be HTTP(S)".into());
    }
    validate_http_userinfo(&parsed)
}

pub(crate) fn validate_http_userinfo(parsed: &url::Url) -> Result<(), String> {
    if matches!(parsed.scheme(), "http" | "https")
        && (!parsed.username().is_empty() || parsed.password().is_some())
    {
        return Err("provider endpoint must not contain user information".into());
    }
    Ok(())
}

impl Store {
    /// `group` names a channel group a provider can be on: a built-in one, or
    /// one saved in the console.
    pub(crate) async fn ensure_channel_group(&self, group: &str) -> Result<(), String> {
        if crate::policy::is_builtin_channel_group(group) {
            return Ok(());
        }
        let saved = sqlx::query("SELECT id FROM channel_groups WHERE id = ?")
            .bind(group)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        if saved.is_none() {
            return Err("channel group not found".into());
        }
        Ok(())
    }

    /// A provider moves only onto a channel group that exists; one on a group
    /// that is gone stays on it through an edit that keeps it there. Read
    /// before the caller's transaction, not in it: a read inside a deferred
    /// transaction that then writes fails with SQLITE_BUSY_SNAPSHOT when a
    /// request wrote in between, instead of waiting for that writer.
    pub(crate) async fn check_provider_group(
        &self,
        provider_id: i64,
        group: &str,
    ) -> Result<(), String> {
        let stored: Option<String> =
            sqlx::query_scalar("SELECT group_id FROM providers WHERE id = ?")
                .bind(provider_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| e.to_string())?;
        if stored.as_deref() != Some(group) {
            self.ensure_channel_group(group).await?;
        }
        Ok(())
    }

    pub async fn update_provider(&self, input: ProviderUpdate<'_>) -> Result<(), String> {
        self.check_provider_group(input.id, input.group).await?;
        let mut tx = self.pool.begin().await.map_err(|e| e.to_string())?;
        Self::update_provider_tx(&mut tx, input).await?;
        tx.commit().await.map_err(|e| e.to_string())
    }

    pub(crate) async fn update_provider_tx(
        tx: &mut crate::database::DatabaseTransaction<'_>,
        input: ProviderUpdate<'_>,
    ) -> Result<(), String> {
        let ProviderUpdate {
            id,
            name,
            protocol,
            endpoint,
            models,
            group,
            enabled,
            plugin_id,
            mode,
            proxy_pool_id,
            rewrite,
        } = input;
        validate_provider_fields(name, endpoint, models, plugin_id, mode)?;
        sqlx::query(
            "UPDATE providers SET name = ?, protocol = ?, endpoint = ?, group_id = ?, enabled = ?, plugin_id = ?, mode = ?, headers = ?, param_replace = ?, prompt_replace = ?, param_defaults = ?, proxy_pool_id = ? WHERE id = ?",
        )
        .bind(name)
        .bind(protocol.as_str())
        .bind(endpoint)
        .bind(group)
        .bind(enabled)
        .bind(plugin_id)
        .bind(mode)
        .bind(serde_json::to_string(&rewrite.headers).map_err(|e| e.to_string())?)
        .bind(serde_json::to_string(&rewrite.param_replace).map_err(|e| e.to_string())?)
        .bind(serde_json::to_string(&rewrite.prompt_replace).map_err(|e| e.to_string())?)
        .bind(serde_json::to_string(&rewrite.param_defaults).map_err(|e| e.to_string())?)
        .bind(proxy_pool_id)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        let mut added: Vec<String> = Vec::new();
        for model in models {
            let inserted = sqlx::query("INSERT INTO provider_models (provider_id, model) VALUES (?, ?) ON CONFLICT(provider_id, model) DO NOTHING").bind(id).bind(model).execute(&mut *tx).await.map_err(|e| e.to_string())?;
            if inserted.rows_affected() > 0 {
                added.push(model.clone());
            }
        }
        // Pruning is resolved against the stored rows in Rust instead of a
        // JSON table function, so the same statement works on every supported
        // dialect. Membership is exact string equality, which is what the
        // previous SQLite `NOT IN` comparison did.
        let keep: HashSet<&str> = models.iter().map(String::as_str).collect();
        let stored_models: Vec<String> =
            sqlx::query_scalar("SELECT model FROM provider_models WHERE provider_id = ?")
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        for model in &stored_models {
            if keep.contains(model.as_str()) {
                continue;
            }
            sqlx::query("DELETE FROM provider_models WHERE provider_id = ? AND model = ?")
                .bind(id)
                .bind(model)
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        }
        // Only NEWLY added models backfill reference prices from the stored
        // catalog: an existing channel keeps every stored price, including
        // cache columns an operator explicitly cleared to 0.
        if !added.is_empty() {
            Self::backfill_new_models(tx, id, &added).await?;
        }
        // Models removed from the catalog can no longer be served: drop their
        // route candidates, then remove only the affected routes left without
        // any candidate. Pre-existing empty routes (update_route accepts an
        // empty candidate list) are unrelated to this save and stay untouched.
        let mut affected: Vec<i64> = Vec::new();
        let mut removed: Vec<String> = Vec::new();
        let candidates =
            sqlx::query("SELECT route_id, model FROM route_candidates WHERE provider_id = ?")
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        for row in candidates {
            let model: String = row.get("model");
            if keep.contains(model.as_str()) {
                continue;
            }
            let route_id: i64 = row.get("route_id");
            if !affected.contains(&route_id) {
                affected.push(route_id);
            }
            if !removed.contains(&model) {
                removed.push(model);
            }
        }
        // Deleting by (provider, model) instead of by the collected row ids
        // keeps one statement per removed model and prunes every visible row
        // still holding that model.
        for model in &removed {
            sqlx::query("DELETE FROM route_candidates WHERE provider_id = ? AND model = ?")
                .bind(id)
                .bind(model.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        }
        for route_id in affected {
            sqlx::query(
                "DELETE FROM routes WHERE id = ? AND NOT EXISTS (SELECT 1 FROM route_candidates WHERE route_id = ?)",
            )
            .bind(route_id)
            .bind(route_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    /// Applies a partial provider edit through the same full-row update the
    /// console uses, so model pruning and route-candidate cascades stay
    /// identical. Address edits reach `provider_endpoints` too — inference reads
    /// that row, not `providers.endpoint` — in the same transaction, so a
    /// rejected address reconciliation cannot leave a half-applied edit behind.
    /// Unified channels own several addresses with per-address keys, so their
    /// addresses stay console-only.
    pub async fn patch_provider(
        &self,
        id: i64,
        patch: ProviderPatch<'_>,
    ) -> Result<crate::Provider, String> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        let row = sqlx::query("SELECT name, protocol, endpoint, group_id, enabled, plugin_id, mode, proxy_pool_id, headers, param_replace, prompt_replace, param_defaults FROM providers WHERE id = ? AND deleting_at IS NULL")
            .bind(id)
            .fetch_optional(&mut tx)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("provider not found")?;
        let existing_models: Vec<String> = sqlx::query_scalar(
            "SELECT model FROM provider_models WHERE provider_id = ? ORDER BY model",
        )
        .bind(id)
        .fetch_all(&mut tx)
        .await
        .map_err(|e| e.to_string())?;
        let existing = crate::Provider {
            id,
            name: row.get("name"),
            protocol: ProviderProtocol::parse(row.get("protocol"))?,
            endpoint: row.get("endpoint"),
            models: existing_models,
            key_count: 0,
            group_id: row.get("group_id"),
            enabled: row.get("enabled"),
            plugin_id: row.get("plugin_id"),
            proxy_pool_id: row.get("proxy_pool_id"),
            rewrite: crate::rewrite::RewriteConfig {
                headers: crate::rewrite::parse_column(row.get::<String, _>("headers"))?,
                param_replace: crate::rewrite::parse_column(row.get::<String, _>("param_replace"))?,
                prompt_replace: crate::rewrite::parse_column(
                    row.get::<String, _>("prompt_replace"),
                )?,
                param_defaults: crate::rewrite::parse_column(
                    row.get::<String, _>("param_defaults"),
                )?,
            },
        };
        let mode: String = row.get("mode");
        if let Some(models) = patch.models
            && models.is_empty()
        {
            return Err("provider models must not be empty".into());
        }
        let endpoint = patch
            .endpoint
            .map(|value| value.trim_end_matches('/').to_string());
        let name = patch.name.unwrap_or(&existing.name);
        let models = patch.models.unwrap_or(&existing.models);
        let endpoint_value = endpoint.as_deref().unwrap_or(&existing.endpoint);
        let protocol = patch.protocol.unwrap_or(existing.protocol);
        let proxy_pool_id = patch.proxy_pool_id.unwrap_or(existing.proxy_pool_id);
        if let Some(pool_id) = proxy_pool_id
            && sqlx::query("SELECT id FROM proxy_pools WHERE id = ?")
                .bind(pool_id)
                .fetch_optional(&mut tx)
                .await
                .map_err(|e| e.to_string())?
                .is_none()
        {
            return Err("proxy pool not found".into());
        }
        let rewrite = match patch.rewrite {
            Some(rewrite) => apply_rewrite_patch(existing.rewrite.clone(), rewrite)?,
            None => existing.rewrite.clone(),
        };
        validate_provider_fields(
            name,
            endpoint_value,
            models,
            existing.plugin_id.as_deref(),
            &mode,
        )?;
        if let Some(endpoint) = endpoint.as_deref() {
            if mode != "single" {
                return Err("unified channel addresses must be edited in the console".into());
            }
            let parsed = url::Url::parse(endpoint).map_err(|e| e.to_string())?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err("provider endpoint must be HTTP(S)".into());
            }
        }
        let group = patch.group.unwrap_or(&existing.group_id);
        if group != existing.group_id {
            let group_exists = crate::policy::is_builtin_channel_group(group)
                || sqlx::query("SELECT id FROM channel_groups WHERE id = ?")
                    .bind(group)
                    .fetch_optional(&mut tx)
                    .await
                    .map_err(|e| e.to_string())?
                    .is_some();
            if !group_exists {
                return Err("channel group not found".into());
            }
        }
        Self::update_provider_tx(
            &mut tx,
            ProviderUpdate {
                id,
                name,
                protocol,
                endpoint: endpoint.as_deref().unwrap_or(&existing.endpoint),
                models,
                group,
                enabled: existing.enabled,
                plugin_id: existing.plugin_id.as_deref(),
                mode: &mode,
                proxy_pool_id,
                rewrite: &rewrite,
            },
        )
        .await?;
        if let Some(endpoint) = endpoint.as_deref() {
            Self::sync_provider_endpoints_tx(&mut tx, id, &[(None, endpoint)]).await?;
        }
        if let Some(monitor) = patch.monitor {
            let current = sqlx::query("SELECT interval_seconds, timeout_seconds, failure_threshold, recovery_threshold FROM provider_monitor WHERE provider_id = ?")
                .bind(id)
                .fetch_optional(&mut tx)
                .await
                .map_err(|e| e.to_string())?;
            let defaults = Store::default_provider_monitor(id);
            let interval = monitor.interval_seconds.unwrap_or_else(|| {
                current
                    .as_ref()
                    .map(|row| row.get("interval_seconds"))
                    .unwrap_or(defaults.interval_seconds)
            });
            let timeout = monitor.timeout_seconds.unwrap_or_else(|| {
                current
                    .as_ref()
                    .map(|row| row.get("timeout_seconds"))
                    .unwrap_or(defaults.timeout_seconds)
            });
            let failure = monitor.failure_threshold.unwrap_or_else(|| {
                current
                    .as_ref()
                    .map(|row| row.get("failure_threshold"))
                    .unwrap_or(defaults.failure_threshold)
            });
            let recovery = monitor.recovery_threshold.unwrap_or_else(|| {
                current
                    .as_ref()
                    .map(|row| row.get("recovery_threshold"))
                    .unwrap_or(defaults.recovery_threshold)
            });
            Store::validate_provider_monitor_policy(interval, timeout, failure, recovery)?;
            Store::upsert_provider_monitor_tx(
                &mut tx,
                id,
                monitor.enabled,
                interval,
                timeout,
                failure,
                recovery,
            )
            .await?;
        }
        if let Some(enabled) = patch.auto_sync_models {
            sqlx::query("INSERT INTO provider_model_sync (provider_id, enabled) VALUES (?, ?) ON CONFLICT(provider_id) DO UPDATE SET enabled = excluded.enabled")
                .bind(id).bind(enabled).execute(&mut tx).await.map_err(|e| e.to_string())?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        self.provider(id).await
    }
    pub async fn update_route(&self, id: i64, input: RouteUpdate<'_>) -> Result<(), String> {
        self.update_route_with_max_attempts(id, input, None).await
    }

    /// Updates the route and, when supplied, its attempt-budget override in
    /// the same transaction as the candidates and strategy.
    pub async fn update_route_with_max_attempts(
        &self,
        id: i64,
        input: RouteUpdate<'_>,
        max_attempts: Option<Option<i64>>,
    ) -> Result<(), String> {
        let RouteUpdate {
            slug,
            name,
            description,
            patterns,
            is_default,
            list_members,
            enabled,
            candidates,
            strategy,
            weights,
            rewrite,
        } = input;
        if let Some(strategy) = strategy
            && crate::strategy::Strategy::parse(strategy).is_none()
        {
            return Err(format!("unknown route strategy: {strategy}"));
        }
        if max_attempts
            .is_some_and(|value| value.is_some_and(|attempts| !(0..=64).contains(&attempts)))
        {
            return Err(
                "route max_attempts must be an integer between 0 and 64 (0 = unlimited)".into(),
            );
        }
        validate_route_weights(candidates.len(), weights)?;
        let weights = weights.filter(|weights| !weights.is_empty());
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        let (stored_strategy, stored_max_attempts): (String, Option<i64>) =
            sqlx::query_as("SELECT strategy, max_attempts FROM routes WHERE id = ?")
                .bind(id)
                .fetch_optional(&mut tx)
                .await
                .map_err(|e| e.to_string())?
                .ok_or("unknown route")?;
        let stored_weights: Vec<(i64, String, i64)> = if weights.is_none() {
            sqlx::query_as(
                "SELECT provider_id, model, weight FROM route_candidates WHERE route_id = ?",
            )
            .bind(id)
            .fetch_all(&mut tx)
            .await
            .map_err(|e| e.to_string())?
        } else {
            Vec::new()
        };
        let strategy = strategy.unwrap_or(&stored_strategy);
        let max_attempts = max_attempts.unwrap_or(stored_max_attempts);
        sqlx::query("UPDATE routes SET slug = ?, name = ?, description = ?, patterns = ?, is_default = ?, list_members = ?, enabled = ?, strategy = ?, max_attempts = ?, headers = ?, param_replace = ?, prompt_replace = ?, param_defaults = ? WHERE id = ?").bind(slug).bind(name).bind(description).bind(serde_json::to_string(patterns).map_err(|e| e.to_string())?).bind(is_default).bind(list_members).bind(enabled).bind(strategy).bind(max_attempts).bind(serde_json::to_string(&rewrite.headers).map_err(|e| e.to_string())?).bind(serde_json::to_string(&rewrite.param_replace).map_err(|e| e.to_string())?).bind(serde_json::to_string(&rewrite.prompt_replace).map_err(|e| e.to_string())?).bind(serde_json::to_string(&rewrite.param_defaults).map_err(|e| e.to_string())?).bind(id).execute(&mut tx).await.map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM route_candidates WHERE route_id = ?")
            .bind(id)
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        for (position, (provider, model)) in candidates.iter().enumerate() {
            let weight = match weights {
                Some(weights) => weights.get(position).copied().unwrap_or(1),
                None => stored_weights
                    .iter()
                    .find(|(saved_provider, saved_model, _)| {
                        saved_provider == provider && saved_model == model
                    })
                    .map(|(_, _, weight)| *weight)
                    .unwrap_or(1),
            }
            .clamp(1, 100);
            sqlx::query("INSERT INTO route_candidates (route_id, provider_id, model, position, weight) VALUES (?, ?, ?, ?, ?)").bind(id).bind(provider).bind(model).bind(position as i64).bind(weight).execute(&mut tx).await.map_err(|e| e.to_string())?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    pub async fn patch_route(&self, id: i64, patch: RoutePatch<'_>) -> Result<(), String> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        let row = sqlx::query("SELECT slug, name, description, patterns, is_default, list_members, enabled, strategy, max_attempts, headers, param_replace, prompt_replace, param_defaults FROM routes WHERE id = ?")
            .bind(id)
            .fetch_optional(&mut tx)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("route not found")?;
        let stored_candidates: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT provider_id, model, weight FROM route_candidates WHERE route_id = ? ORDER BY position",
        )
        .bind(id)
        .fetch_all(&mut tx)
        .await
        .map_err(|e| e.to_string())?;
        let stored_pairs: Vec<(i64, String)> = stored_candidates
            .iter()
            .map(|(provider, model, _)| (*provider, model.clone()))
            .collect();
        let patterns: Vec<String> =
            serde_json::from_str(&row.get::<String, _>("patterns")).map_err(|e| e.to_string())?;
        let stored_rewrite = crate::rewrite::RewriteConfig {
            headers: crate::rewrite::parse_column(row.get::<String, _>("headers"))?,
            param_replace: crate::rewrite::parse_column(row.get::<String, _>("param_replace"))?,
            prompt_replace: crate::rewrite::parse_column(row.get::<String, _>("prompt_replace"))?,
            param_defaults: crate::rewrite::parse_column(row.get::<String, _>("param_defaults"))?,
        };
        let rewrite = match patch.rewrite {
            Some(rewrite) => apply_rewrite_patch(stored_rewrite, rewrite)?,
            None => stored_rewrite,
        };
        let candidates = patch.candidates.unwrap_or(&stored_pairs);
        let effective_weights: Vec<i64> =
            if let Some(weights) = patch.weights.filter(|v| !v.is_empty()) {
                weights.to_vec()
            } else {
                candidates
                    .iter()
                    .map(|(provider, model)| {
                        stored_candidates
                            .iter()
                            .find(|(saved_provider, saved_model, _)| {
                                saved_provider == provider && saved_model == model
                            })
                            .map(|(_, _, weight)| *weight)
                            .unwrap_or(1)
                    })
                    .collect()
            };
        let weights = (!effective_weights.is_empty()).then_some(effective_weights.as_slice());
        let patterns = patch.patterns.unwrap_or(&patterns);
        let strategy = patch.strategy.unwrap_or(row.get("strategy"));
        if crate::strategy::Strategy::parse(strategy).is_none() {
            return Err(format!("unknown route strategy: {strategy}"));
        }
        let max_attempts = patch.max_attempts.unwrap_or(row.get("max_attempts"));
        if max_attempts.is_some_and(|attempts| !(0..=64).contains(&attempts)) {
            return Err("route max_attempts must be between 0 and 64".into());
        }
        validate_route_weights(candidates.len(), weights)?;
        if patch.candidates.is_some() {
            for (provider_id, model) in candidates {
                let available: Option<i64> = sqlx::query_scalar(
                    "SELECT p.id FROM providers p JOIN provider_models pm ON pm.provider_id = p.id WHERE p.id = ? AND p.deleting_at IS NULL AND pm.model = ?",
                )
                .bind(provider_id)
                .bind(model)
                .fetch_optional(&mut tx)
                .await
                .map_err(|e| e.to_string())?;
                if available.is_none() {
                    return Err("route candidate provider/model is no longer available".into());
                }
            }
        }
        sqlx::query("UPDATE routes SET slug = ?, name = ?, description = ?, patterns = ?, is_default = ?, list_members = ?, strategy = ?, max_attempts = ?, headers = ?, param_replace = ?, prompt_replace = ?, param_defaults = ? WHERE id = ?")
            .bind(patch.slug.unwrap_or(row.get("slug")))
            .bind(patch.name.unwrap_or(row.get("name")))
            .bind(patch.description.unwrap_or(row.get("description")))
            .bind(serde_json::to_string(patterns).map_err(|e| e.to_string())?)
            .bind(patch.is_default.unwrap_or(row.get("is_default")))
            .bind(patch.list_members.unwrap_or(row.get("list_members")))
            .bind(strategy)
            .bind(max_attempts)
            .bind(serde_json::to_string(&rewrite.headers).map_err(|e| e.to_string())?)
            .bind(serde_json::to_string(&rewrite.param_replace).map_err(|e| e.to_string())?)
            .bind(serde_json::to_string(&rewrite.prompt_replace).map_err(|e| e.to_string())?)
            .bind(serde_json::to_string(&rewrite.param_defaults).map_err(|e| e.to_string())?)
            .bind(id)
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM route_candidates WHERE route_id = ?")
            .bind(id)
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        for (position, (provider, model)) in candidates.iter().enumerate() {
            let weight = weights
                .and_then(|values| values.get(position))
                .copied()
                .unwrap_or(1)
                .clamp(1, 100);
            sqlx::query("INSERT INTO route_candidates (route_id, provider_id, model, position, weight) VALUES (?, ?, ?, ?, ?)")
                .bind(id).bind(provider).bind(model).bind(position as i64).bind(weight)
                .execute(&mut tx).await.map_err(|e| e.to_string())?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Keep the same short write transactions and pauses as retention. Large
    /// captured bodies cascade with each request and can otherwise starve writes.
    pub async fn clear_requests(
        &self,
        job: Option<&crate::request_clear::RequestClearJob>,
    ) -> Result<(), String> {
        self.clear_requests_inner(job, || {}).await
    }

    pub(crate) async fn clear_requests_inner(
        &self,
        job: Option<&crate::request_clear::RequestClearJob>,
        on_boundary: impl FnOnce(),
    ) -> Result<(), String> {
        let targets = self.capture_clear_targets(on_boundary).await?;
        let mut committed = false;
        let deletion = self
            .delete_clear_targets(targets, job, &mut committed)
            .await;
        if deletion.is_err() && !committed {
            return deletion;
        }
        // A replay can land after any committed batch, even if the next
        // batch fails. Finish the rollup but keep the original delete error.
        let rollup = self.reset_usage_rollup_if_empty().await;
        deletion.and(rollup)
    }

    async fn delete_clear_targets(
        &self,
        targets: ClearTargets,
        job: Option<&crate::request_clear::RequestClearJob>,
        committed: &mut bool,
    ) -> Result<(), String> {
        if let Some(mut file) = targets.file {
            file.flush().await.map_err(|_| SPOOL_ERROR)?;
            file.rewind().await.map_err(|_| SPOOL_ERROR)?;
            let mut reader = BufReader::new(file);
            let mut line = String::new();
            for _ in 0..targets.spilled_batches {
                line.clear();
                reader.read_line(&mut line).await.map_err(|_| SPOOL_ERROR)?;
                let batch: Vec<ClearTarget> =
                    serde_json::from_str(&line).map_err(|_| SPOOL_ERROR)?;
                if !line.ends_with('\n') || batch.len() != CLEAR_BATCH {
                    return Err(SPOOL_ERROR.into());
                }
                self.delete_clear_batch(&batch, job).await?;
                *committed = true;
                // We only spill full batches with at least one more row to go.
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        if !targets.tail.is_empty() {
            self.delete_clear_batch(&targets.tail, job).await?;
        }
        Ok(())
    }

    async fn capture_clear_targets(
        &self,
        on_boundary: impl FnOnce(),
    ) -> Result<ClearTargets, String> {
        // One cursor fixes visibility even for backdated inserts. CASE lets
        // an in-flight first row establish the snapshot without a full scan.
        let sql = format!(
            "SELECT CASE WHEN {CLEARABLE} THEN id END, created_at, row_generation FROM requests"
        );
        let mut rows =
            sqlx::query_as::<_, (Option<String>, String, String)>(&sql).fetch(&self.pool);
        let mut row = rows.try_next().await.map_err(|e| e.to_string())?;
        let accepted_at = chrono::Utc::now();
        on_boundary();
        let mut targets = ClearTargets::default();
        while let Some((id, created_at, generation)) = row {
            if let Some(id) = id
                && chrono::DateTime::parse_from_rfc3339(&created_at)
                    .map_err(|_| "invalid request creation time")?
                    < accepted_at
            {
                targets.push((id, created_at, generation)).await?;
            }
            row = rows.try_next().await.map_err(|e| e.to_string())?;
        }
        Ok(targets)
    }

    async fn delete_clear_batch(
        &self,
        batch: &[ClearTarget],
        job: Option<&crate::request_clear::RequestClearJob>,
    ) -> Result<(), String> {
        use crate::rollup::{hour_key, hour_of, remember_dirty_hours};

        // Retention can remove a target and a replica can replay its exact
        // id and timestamp between batches. Only the original insert qualifies.
        let targets =
            vec!["(id = ? AND created_at = ? AND row_generation = ?)"; batch.len()].join(" OR ");
        let sql = format!("DELETE FROM requests WHERE ({targets}) AND {CLEARABLE}");
        let mut query = sqlx::query(&sql);
        let mut hours = BTreeSet::new();
        for (id, created_at, generation) in batch {
            query = query.bind(id).bind(created_at).bind(generation);
            hours.insert(hour_key(
                hour_of(created_at).ok_or("invalid request creation time")?,
            ));
        }

        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        if self.pool.kind() != crate::database::DatabaseKind::Sqlite {
            // Serialize with foreign-key checks on new attempts and sessions.
            // The subsequent DELETE sees children committed while we waited.
            let lock_sql = format!("SELECT id FROM requests WHERE {targets} FOR UPDATE");
            let mut lock = sqlx::query(&lock_sql);
            for (id, created_at, generation) in batch {
                lock = lock.bind(id).bind(created_at).bind(generation);
            }
            lock.fetch_all(&mut tx).await.map_err(|e| e.to_string())?;
        }
        let affected = query
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?
            .rows_affected();
        remember_dirty_hours(&mut tx, self.pool.kind(), hours).await?;
        tx.commit().await.map_err(|e| e.to_string())?;
        if let Some(job) = job {
            job.add_deleted(affected);
        }
        Ok(())
    }
}

// A parent can settle before its stream or realtime session. Require a
// known terminal state and no active children both at admission and at delete.
const CLEARABLE: &str =
    "status IN ('success', 'failed', 'cancelled', 'invalid', 'denied', 'no_route', 'quota_denied',
                'quota', 'observability')
    AND NOT EXISTS (SELECT 1 FROM attempts a
                    WHERE a.request_id = requests.id AND a.status = 'streaming')
    AND NOT EXISTS (SELECT 1 FROM realtime_sessions s
                    WHERE s.request_id = requests.id AND s.status IN ('connecting', 'open'))";
const CLEAR_BATCH: usize = 100;
const SPOOL_ERROR: &str = "could not buffer request history for clearing";
type ClearTarget = (String, String, String);

/// Keep small clears in memory. Larger ones spill only identifiers and raw
/// timestamps, in whole batches, to a private file removed on close.
#[derive(Default)]
struct ClearTargets {
    tail: Vec<ClearTarget>,
    file: Option<tokio::fs::File>,
    spilled_batches: usize,
}

impl ClearTargets {
    async fn push(&mut self, target: ClearTarget) -> Result<(), String> {
        if self.tail.len() == CLEAR_BATCH {
            if self.file.is_none() {
                let file = tokio::task::spawn_blocking(tempfile::tempfile)
                    .await
                    .map_err(|_| SPOOL_ERROR)?
                    .map_err(|_| SPOOL_ERROR)?;
                self.file = Some(tokio::fs::File::from_std(file));
            }
            let mut line = serde_json::to_vec(&self.tail).map_err(|_| SPOOL_ERROR)?;
            line.push(b'\n');
            self.file
                .as_mut()
                .unwrap()
                .write_all(&line)
                .await
                .map_err(|_| SPOOL_ERROR)?;
            self.spilled_batches += 1;
            self.tail.clear();
        }
        self.tail.push(target);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn models() -> Vec<String> {
        vec!["model".into()]
    }

    #[test]
    fn provider_validation_is_shared_by_create_and_update_paths() {
        assert!(
            validate_provider_fields("name", "https://example.test", &models(), None, "single")
                .is_ok()
        );
        assert!(
            validate_provider_fields(" ", "https://example.test", &models(), None, "single")
                .is_err()
        );
        assert!(
            validate_provider_fields("name", "https://example.test", &[], None, "single").is_err()
        );
        assert!(
            validate_provider_fields("name", "file:///tmp/provider", &models(), None, "single")
                .is_err()
        );
        assert!(validate_provider_fields("name", "", &models(), Some("plugin"), "single").is_ok());
    }

    #[test]
    fn provider_endpoint_validation_rejects_invalid_unified_addresses() {
        assert!(validate_provider_endpoint("https://one.example", None).is_ok());
        assert!(validate_provider_endpoint("plugin://provider", None).is_err());
    }

    #[test]
    fn provider_endpoint_checks_parsed_http_authority_only() {
        for scheme in ["http", "https"] {
            let mut url = url::Url::parse(&format!("{scheme}://example.org/a@b?q=@")).unwrap();
            assert!(validate_provider_endpoint(url.as_str(), None).is_ok());
            let value = uuid::Uuid::new_v4().to_string();
            url.set_password(Some(&value)).unwrap();
            assert!(validate_provider_endpoint(url.as_str(), Some("adapter")).is_err());
            url.set_password(None).unwrap();
            url.set_username(&value).unwrap();
            assert!(
                validate_provider_fields("name", url.as_str(), &models(), None, "single").is_err()
            );
        }
        assert!(validate_provider_endpoint("", Some("adapter")).is_ok());
        assert!(validate_provider_endpoint("plugin://adapter", Some("adapter")).is_ok());
        assert!(validate_provider_endpoint("plugin:///path", Some("adapter")).is_err());
    }
}
