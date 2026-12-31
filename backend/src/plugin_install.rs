//! The console's plugin installation as a background job. `POST
//! /plugins/install` reads and unpacks the package — a malformed package is
//! still refused at once — and answers `202` with the job; validating the
//! module, the `plugin.migrate` hook of an enabled replacement, storing the
//! record and reloading the runtime run off the request.
//!
//! There is no cancellation: a WASM migration cannot be interrupted safely,
//! and a half-stored plugin is worse than a finished one. A failed migration
//! stores nothing — the record is inserted only after the migration
//! succeeded, so the previously installed version stays active.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde::Serialize;

use crate::{
    plugin::Package,
    server::AppState,
    store::{PluginRecord, PluginRevision},
};

/// The installed package state shown alongside a reviewed candidate.
pub enum InstalledReview {
    Unreviewed,
    Absent,
    Present { sha256: String, enabled: bool },
}

impl InstalledReview {
    fn matches(&self, existing: Option<&PluginRecord>) -> bool {
        match self {
            Self::Unreviewed => true,
            Self::Absent => existing.is_none(),
            Self::Present { sha256, enabled } => existing.is_some_and(|record| {
                record.sha256 == *sha256
                    && record.enabled == *enabled
                    && record.status != "uninstalling"
            }),
        }
    }
}

/// Why a plugin change was refused before it started.
#[derive(Debug)]
pub enum InstallRefusal {
    /// An installation or management change already owns this plugin.
    Busy,
    /// The candidate or installed package changed since review.
    ReviewChanged,
    /// Invalid plugin ID or incompatible package (a downgrade).
    Rejected(String),
    /// The installed plugin could not be read.
    Unavailable(String),
}

/// The plugin installation job as the console follows it.
#[derive(Debug, Clone, Serialize)]
pub struct PluginInstallSnapshot {
    pub started_at: String,
    pub plugin_id: String,
    pub version: String,
    /// The version the package replaces; `null` for a fresh install.
    pub from_version: Option<String>,
    /// `validating`, `migrating`, `storing`, `reloading`, `done` or `failed`.
    pub phase: &'static str,
    /// A reload can fail after the package was committed.
    pub stored: bool,
    pub error: Option<String>,
}

#[derive(Default)]
struct Progress {
    phase: &'static str,
    stored: bool,
    outcome: Option<Result<(), String>>,
}

pub struct PluginInstallJob {
    plugin_id: String,
    version: String,
    from_version: Option<String>,
    started_at: String,
    progress: Mutex<Progress>,
}

impl PluginInstallJob {
    pub fn snapshot(&self) -> PluginInstallSnapshot {
        let progress = self.progress.lock().unwrap();
        PluginInstallSnapshot {
            started_at: self.started_at.clone(),
            plugin_id: self.plugin_id.clone(),
            version: self.version.clone(),
            from_version: self.from_version.clone(),
            phase: progress.phase,
            stored: progress.stored,
            error: progress
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.clone().err()),
        }
    }

    fn set_phase(&self, phase: &'static str) {
        self.progress.lock().unwrap().phase = phase;
    }

    fn stored(&self) {
        let mut progress = self.progress.lock().unwrap();
        progress.stored = true;
        progress.phase = "reloading";
    }

    fn end(&self, phase: &'static str, outcome: Result<(), String>) -> bool {
        let mut progress = self.progress.lock().unwrap();
        progress.phase = phase;
        progress.outcome = Some(outcome);
        progress.stored
    }
}

/// The plugin installations of this process: the one started last overall,
/// the one started last per plugin, and the plugins with one running now.
/// Progress lives here only — the stored record is the outcome.
#[derive(Clone, Default)]
pub struct PluginInstallJobs {
    latest: Arc<Mutex<Option<Arc<PluginInstallJob>>>>,
    by_plugin: Arc<Mutex<HashMap<String, Arc<PluginInstallJob>>>>,
    running: Arc<Mutex<HashSet<String>>>,
}

impl PluginInstallJobs {
    fn set(&self, job: Arc<PluginInstallJob>) {
        *self.latest.lock().unwrap() = Some(job.clone());
        self.by_plugin
            .lock()
            .unwrap()
            .insert(job.plugin_id.clone(), job);
    }

    /// The installation started last in this process, if any.
    pub fn get(&self) -> Option<Arc<PluginInstallJob>> {
        self.latest.lock().unwrap().clone()
    }

    /// The installation started last for this plugin in this process, if any.
    pub fn get_for(&self, plugin_id: &str) -> Option<Arc<PluginInstallJob>> {
        self.by_plugin.lock().unwrap().get(plugin_id).cloned()
    }

    /// Share the installation slot with configuration and lifecycle changes.
    pub(crate) fn try_change(&self, id: &str) -> Result<PluginChange, InstallRefusal> {
        // Some SQL collations ignore trailing spaces. Reject aliases before
        // they can claim a different slot for the same row.
        if !crate::plugin::valid_id(id) {
            return Err(InstallRefusal::Rejected("invalid plugin id".into()));
        }
        self.running
            .lock()
            .unwrap()
            .insert(id.to_owned())
            .then(|| PluginChange {
                running: self.running.clone(),
                id: id.to_owned(),
            })
            .ok_or(InstallRefusal::Busy)
    }
}

pub(crate) struct PluginChange {
    running: Arc<Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for PluginChange {
    fn drop(&mut self) {
        self.running.lock().unwrap().remove(&self.id);
    }
}

/// The record an install stores: an upgrade keeps the installed plugin's
/// config and enabled state; a fresh install starts disabled.
fn install_record(
    existing: Option<PluginRecord>,
    parsed: &Package,
) -> Result<(PluginRecord, Option<PluginRevision>), String> {
    let mut ui_bundle = serde_json::Map::new();
    for (path, bytes) in &parsed.ui {
        use base64::Engine;
        ui_bundle.insert(
            path.clone(),
            serde_json::json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
        );
    }
    let now = crate::store::plugin_revision();
    let Some(mut record) = existing else {
        return Ok((
            PluginRecord {
                id: parsed.manifest.id.clone(),
                name: parsed.manifest.name.clone(),
                version: parsed.manifest.version.clone(),
                enabled: false,
                status: "disabled".into(),
                manifest: parsed.manifest.clone(),
                config: serde_json::json!({}),
                wasm: parsed.wasm.clone(),
                ui_bundle: serde_json::Value::Object(ui_bundle),
                sha256: parsed.sha256.clone(),
                installed_at: now.clone(),
                generation: 0,
                updated_at: now,
            },
            None,
        ));
    };
    if record.status == "uninstalling" {
        return Err("plugin is uninstalling".into());
    }
    let old = semver::Version::parse(&record.version).ok();
    let new = semver::Version::parse(&parsed.manifest.version).ok();
    if let (Some(old), Some(new)) = (old, new)
        && new < old
    {
        return Err("downgrade not allowed".into());
    }
    let previous = PluginRevision {
        generation: record.generation,
        version: record.version,
        sha256: record.sha256,
        status: record.status,
        updated_at: record.updated_at,
    };
    // The guarded UPDATE increments exactly this generation before publication.
    record.generation = previous
        .generation
        .checked_add(1)
        .ok_or("plugin generation exhausted")?;
    record.name = parsed.manifest.name.clone();
    record.version = parsed.manifest.version.clone();
    record.manifest = parsed.manifest.clone();
    record.wasm = parsed.wasm.clone();
    record.ui_bundle = serde_json::Value::Object(ui_bundle);
    record.sha256 = parsed.sha256.clone();
    record.updated_at = now;
    record.status = if record.enabled {
        "enabled"
    } else {
        "disabled"
    }
    .into();
    Ok((record, Some(previous)))
}

/// Starts the installation of the unpacked package and returns at once. The
/// job publishes `plugins` when it stored the plugin: the install request
/// already answered `202` before anything existed, so this later publish is
/// the one other consoles need.
///
/// One installation of a plugin runs at a time. The installed record is read
/// once the slot is claimed, so the package is checked against what an
/// installation that finished meanwhile stored, never against the version
/// the uploading console had seen; a package offered while one runs is
/// refused rather than queued behind it.
pub async fn start_install(
    state: &AppState,
    parsed: Package,
) -> Result<Arc<PluginInstallJob>, InstallRefusal> {
    start_install_reviewed(state, parsed, InstalledReview::Unreviewed).await
}

/// Start an installation after the console's candidate and installed-state
/// review have been checked against the same row used for the guarded commit.
pub async fn start_install_reviewed(
    state: &AppState,
    parsed: Package,
    review: InstalledReview,
) -> Result<Arc<PluginInstallJob>, InstallRefusal> {
    let plugin_id = parsed.manifest.id.clone();
    // Claim before the first lookup. Dropping an interrupted lookup also
    // releases its slot, while an admitted job takes ownership until the end.
    let change = state.plugin_install_jobs.try_change(&plugin_id)?;
    let existing = state
        .store
        .plugin(&plugin_id)
        .await
        .map_err(InstallRefusal::Unavailable)?;
    if !review.matches(existing.as_ref()) {
        drop(change);
        return Err(InstallRefusal::ReviewChanged);
    }
    let (record, previous) = install_record(existing, &parsed).map_err(InstallRefusal::Rejected)?;
    let job = Arc::new(PluginInstallJob {
        plugin_id,
        version: parsed.manifest.version.clone(),
        from_version: previous.as_ref().map(|revision| revision.version.clone()),
        started_at: chrono::Utc::now().to_rfc3339(),
        progress: Progress {
            phase: "validating",
            ..Default::default()
        }
        .into(),
    });
    state.plugin_install_jobs.set(job.clone());
    let (task_state, task_job) = (state.clone(), job.clone());
    let activity = state.maintenance().track();
    tokio::spawn(async move {
        let _activity = activity;
        let outcome = run(
            &task_state,
            &task_job,
            parsed.wasm,
            &record,
            previous.as_ref(),
            &review,
        )
        .await;
        let done = outcome.is_ok();
        let stored = task_job.end(if done { "done" } else { "failed" }, outcome);
        drop(change);
        if stored {
            // Plugins are mirrored to replicas: they learn of the newer
            // configuration here, since the install request's own bump
            // happened before the plugin existed.
            task_state.store.notify_replicas().await;
            task_state.events.publish(&["plugins"]);
        }
    });
    Ok(job)
}

async fn run(
    state: &AppState,
    job: &PluginInstallJob,
    wasm: Vec<u8>,
    record: &PluginRecord,
    previous: Option<&PluginRevision>,
    review: &InstalledReview,
) -> Result<(), String> {
    job.set_phase("validating");
    let compiler = state.plugins.read().await.compiler();
    let module = compiler.compile(wasm).await.map_err(|e| e.to_string())?;
    let reviewed_sha256 = match review {
        InstalledReview::Present { sha256, .. } => Some(sha256.as_str()),
        _ => None,
    };
    // The migration runs the NEW module against the installed record before
    // anything is stored: when it fails, the previous version stays active.
    let migration = if let Some(previous) = previous
        && record.enabled
    {
        if let Some(sha256) = reviewed_sha256
            && !state
                .store
                .reviewed_plugin_is_enabled(&record.id, sha256)
                .await?
        {
            return Err("plugin changed before migration, review it again".into());
        }
        if state.store.site_role().await == crate::replication::SiteRole::Replica {
            return Err("site became a replica during installation".into());
        }
        job.set_phase("migrating");
        let selection = crate::plugin::host_http_client(state).await;
        let invocation =
            state
                .plugins
                .read()
                .await
                .with_module(record.into(), module.clone(), "plugin.migrate");
        Some(
            invocation
                .stage_migration(state, &selection.client, previous)
                .await
                .map_err(|message| format!("plugin migration failed: {message}"))?,
        )
    } else {
        None
    };
    job.set_phase("storing");
    let lease = crate::plugin::ReloadLease::for_change(&state.plugins).await;
    state
        .store
        .commit_plugin_install(record, previous, migration.as_deref())
        .await?;
    job.stored();
    if migration.is_some() {
        lease.publish_upgrade(record, module).await;
        return Ok(());
    }
    drop(module);
    lease
        .publish(
            &state.store,
            Some((&record.id, &record.sha256, record.enabled)),
        )
        .await
        .map_err(|e| format!("plugin stored, reload failed: {e}"))
}
