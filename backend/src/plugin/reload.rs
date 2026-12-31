//! Serialize online mutations through publication. Readers keep using the old
//! module/session pair while the next pair is prepared.
use super::{Engine, HashMap, LoadedModule, Module, PluginRuntime, Store};
use crate::plugin_session::Hub;
use crate::store::{PluginCall, PluginRecord};
use std::{collections::HashSet, sync::Arc};
use tokio::sync::{
    Mutex, MutexGuard, OwnedMutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, Semaphore,
};

type Hubs = HashMap<String, Arc<Hub>>;
type Modules = HashMap<String, LoadedModule>;

#[derive(Clone)]
pub(crate) struct PluginCompiler {
    pub(super) engine: Engine,
    slots: Arc<Semaphore>,
    #[cfg(test)]
    pub(super) before_compile: Option<Arc<dyn Fn() + Send + Sync>>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CompileError {
    #[error("invalid plugin module: {0}")]
    Invalid(String),
    #[error("plugin compiler unavailable: {0}")]
    Worker(String),
}

impl PluginCompiler {
    pub(super) fn new(engine: Engine) -> Self {
        Self {
            engine,
            slots: Arc::new(Semaphore::new(2)),
            #[cfg(test)]
            before_compile: None,
        }
    }

    pub(crate) async fn compile(&self, wasm: Vec<u8>) -> Result<Module, CompileError> {
        let permit = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| CompileError::Worker(e.to_string()))?;
        let compiler = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            #[cfg(test)]
            if let Some(before_compile) = compiler.before_compile {
                before_compile();
            }
            Module::new(&compiler.engine, wasm).map_err(|e| CompileError::Invalid(e.to_string()))
        })
        .await
        .map_err(|e| CompileError::Worker(e.to_string()))?
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ReloadError {
    #[error("plugin reload storage failure: {0}")]
    Store(String),
    #[error("plugin compiler unavailable: {0}")]
    Worker(String),
    #[error("plugin state changed during reload")]
    Stale,
    #[error("invalid plugin module quarantined")]
    InvalidModule,
    #[error("plugin runtime published but session cleanup failed: {0}")]
    Retire(String),
}

struct PreparedReload {
    modules: Modules,
    sessions: Hubs,
    reused: HashSet<String>,
    invalid_target: bool,
}

struct Retired {
    modules: Modules,
    sessions: Hubs,
    reused: HashSet<String>,
}

impl Retired {
    async fn close(self) {
        drop(self.modules);
        for (id, hub) in self.sessions {
            if !self.reused.contains(&id) {
                hub.close().await;
            }
        }
    }
}

fn same_installation(hub: &Hub, call: &PluginCall) -> bool {
    hub.sha256 == call.sha256
        && hub.installed_at == call.installed_at
        && hub.generation == call.generation
}

async fn prepare_reload(
    store: &Store,
    compiler: &PluginCompiler,
    previous: &Hubs,
    target: Option<(&str, &str, bool)>,
) -> Result<PreparedReload, ReloadError> {
    let mut modules = Modules::new();
    let mut sessions = Hubs::new();
    let mut reused = HashSet::new();
    let mut bad = Vec::new();
    for row in store.plugin_loads().await.map_err(ReloadError::Store)? {
        let call = row.call;
        let module = match compiler.compile(row.wasm).await {
            Ok(module) => module,
            Err(CompileError::Invalid(_)) => {
                bad.push((
                    call.id,
                    call.sha256,
                    call.generation,
                    call.enabled,
                    row.status,
                ));
                continue;
            }
            Err(CompileError::Worker(message)) => return Err(ReloadError::Worker(message)),
        };
        if call.enabled && call.manifest.has_permission("session") {
            let hub = match previous
                .get(&call.id)
                .filter(|hub| same_installation(hub, &call))
            {
                Some(hub) => {
                    reused.insert(call.id.clone());
                    hub.clone()
                }
                None => Arc::new(Hub::new(&call)),
            };
            sessions.insert(call.id.clone(), hub);
        }
        modules.insert(call.id.clone(), LoadedModule { module, call });
    }

    // Only deterministic failures reach here. A worker failure must never
    // disable a package, and a replaced package must never inherit the error.
    let mut invalid_target = false;
    for (id, sha256, generation, enabled, status) in bad {
        if target.is_some_and(|(expected, digest, _)| expected == id && digest == sha256) {
            invalid_target = true;
        }
        if !enabled && status == "error" {
            continue;
        }
        if !store
            .quarantine_plugin_if_current(&id, &sha256, generation, enabled, &status)
            .await
            .map_err(ReloadError::Store)?
        {
            return Err(ReloadError::Stale);
        }
        eprintln!("plugin {id} quarantined: invalid module");
    }
    if let Some((id, sha256, enabled)) = target
        && !invalid_target
        && !modules
            .get(id)
            .is_some_and(|m| m.call.sha256 == sha256 && m.call.enabled == enabled)
    {
        return Err(ReloadError::Stale);
    }
    Ok(PreparedReload {
        modules,
        sessions,
        reused,
        invalid_target,
    })
}

impl PluginRuntime {
    pub(crate) fn compiler(&self) -> PluginCompiler {
        self.compiler.clone()
    }

    fn swap_prepared(&mut self, next: PreparedReload) -> Retired {
        self.generation = self.generation.wrapping_add(1);
        Retired {
            modules: std::mem::replace(&mut self.modules, next.modules),
            sessions: std::mem::replace(&mut self.sessions, next.sessions),
            reused: next.reused,
        }
    }

    /// Exclusive startup path. Online callers use a lease instead.
    pub async fn reload(&mut self, store: &Store) -> Result<(), String> {
        let prepare = || prepare_reload(store, &self.compiler, &self.sessions, None);
        let next = match prepare().await {
            Err(ReloadError::Stale) => prepare().await,
            result => result,
        }
        .map_err(|e| e.to_string())?;
        self.swap_prepared(next).close().await;
        Ok(())
    }
}

/// The gate belongs to the shared handle, so waiting for it never needs a
/// runtime guard. Only the unshared startup runtime reloads in place.
#[derive(Clone)]
pub struct SharedRuntime {
    runtime: Arc<RwLock<PluginRuntime>>,
    gate: Arc<Mutex<()>>,
}

pub fn shared(runtime: PluginRuntime) -> SharedRuntime {
    SharedRuntime {
        runtime: Arc::new(RwLock::new(runtime)),
        gate: Default::default(),
    }
}

impl SharedRuntime {
    pub async fn read(&self) -> RwLockReadGuard<'_, PluginRuntime> {
        self.runtime.read().await
    }

    pub async fn write(&self) -> RuntimeWriteGuard<'_> {
        RuntimeWriteGuard {
            shared: self,
            guard: self.runtime.write().await,
        }
    }

    pub fn try_write(&self) -> Result<RuntimeWriteGuard<'_>, tokio::sync::TryLockError> {
        Ok(RuntimeWriteGuard {
            shared: self,
            guard: self.runtime.try_write()?,
        })
    }
}

pub struct RuntimeWriteGuard<'a> {
    shared: &'a SharedRuntime,
    guard: RwLockWriteGuard<'a, PluginRuntime>,
}

impl std::ops::Deref for RuntimeWriteGuard<'_> {
    type Target = PluginRuntime;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl std::ops::DerefMut for RuntimeWriteGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl RuntimeWriteGuard<'_> {
    /// Replica refresh already owns the sync turn. Consume the legacy
    /// write().await.reload(...) guard before waiting for the publication gate.
    pub async fn reload(self, store: &Store) -> Result<(), String> {
        let Self { shared, guard } = self;
        drop(guard);
        reload_shared(shared, store)
            .await
            .map_err(|e| e.to_string())
    }
}

pub(crate) struct ReloadLease {
    shared: SharedRuntime,
    _guard: OwnedMutexGuard<()>,
    _sync_turn: Option<MutexGuard<'static, ()>>,
}

impl ReloadLease {
    pub(crate) async fn acquire(shared: &SharedRuntime) -> Self {
        Self {
            shared: shared.clone(),
            _guard: shared.gate.clone().lock_owned().await,
            _sync_turn: None,
        }
    }

    /// Local writes and replica snapshot application share the same ordering:
    /// sync turn, publication gate, then the brief runtime swap. Both guards
    /// are released before waiting for retired sessions.
    pub(crate) async fn for_change(shared: &SharedRuntime) -> Self {
        let turn = crate::site_sync::sync_turn().await;
        let mut lease = Self::acquire(shared).await;
        lease._sync_turn = Some(turn);
        lease
    }

    async fn try_publish(
        &self,
        store: &Store,
        target: Option<(&str, &str, bool)>,
    ) -> Result<(Retired, bool), ReloadError> {
        let (generation, compiler, previous) = {
            let runtime = self.shared.read().await;
            (
                runtime.generation,
                runtime.compiler(),
                runtime.sessions.clone(),
            )
        };
        let next = prepare_reload(store, &compiler, &previous, target).await?;
        let invalid_target = next.invalid_target;
        let retired = {
            let mut runtime = self.shared.write().await;
            if runtime.generation != generation {
                return Err(ReloadError::Stale);
            }
            runtime.swap_prepared(next)
        };
        Ok((retired, invalid_target))
    }

    pub(crate) async fn publish(
        self,
        store: &Store,
        target: Option<(&str, &str, bool)>,
    ) -> Result<(), ReloadError> {
        self.publish_inner(store, target, None).await
    }

    /// An enabled replacement already has a compiled module which ran its
    /// migration. Publish that pair under the same lease as the commit, without
    /// waiting on unrelated packages. Old invocations recheck the parent row.
    pub(crate) async fn publish_upgrade(self, record: &PluginRecord, module: Module) {
        let call = PluginCall {
            id: record.id.clone(),
            installed_at: record.installed_at.clone(),
            generation: record.generation,
            sha256: record.sha256.clone(),
            enabled: record.enabled,
            manifest: record.manifest.clone(),
            config: serde_json::Value::Null,
        };
        let hub = call
            .manifest
            .has_permission("session")
            .then(|| Arc::new(Hub::new(&call)));
        let (old_module, old_hub) = {
            let mut runtime = self.shared.write().await;
            let old_hub = match hub {
                None => runtime.sessions.remove(&call.id),
                Some(_)
                    if runtime
                        .sessions
                        .get(&call.id)
                        .is_some_and(|old| same_installation(old, &call)) =>
                {
                    None
                }
                Some(next) => runtime.sessions.insert(call.id.clone(), next),
            };
            let old_module = runtime
                .modules
                .insert(call.id.clone(), LoadedModule { module, call });
            runtime.generation = runtime.generation.wrapping_add(1);
            (old_module, old_hub)
        };
        drop(self);
        drop(old_module);
        // The detached install job tracks this cleanup through maintenance.
        if let Some(hub) = old_hub {
            hub.close().await;
        }
    }

    pub(crate) async fn publish_revocation(
        self,
        store: &Store,
        id: &str,
    ) -> Result<(), ReloadError> {
        self.publish_inner(store, None, Some(id)).await
    }

    async fn publish_inner(
        self,
        store: &Store,
        target: Option<(&str, &str, bool)>,
        revoked: Option<&str>,
    ) -> Result<(), ReloadError> {
        let result = match self.try_publish(store, target).await {
            Err(ReloadError::Stale) => self.try_publish(store, target).await,
            result => result,
        };
        let (retired, invalid_target) = match result {
            Ok(pair) => pair,
            Err(error) => {
                // A bad unrelated row must not keep a revoked hub alive or
                // let a later enable expose the old code before publication.
                if let Some(id) = revoked {
                    let (module, hub) = {
                        let mut runtime = self.shared.write().await;
                        runtime.generation = runtime.generation.wrapping_add(1);
                        (runtime.modules.remove(id), runtime.sessions.remove(id))
                    };
                    drop(self);
                    drop(module);
                    if let Some(hub) = hub {
                        hub.close().await;
                    }
                }
                return Err(error);
            }
        };
        drop(self);
        // No suspension between publication and spawning cleanup. Cancellation
        // of the request cannot strand old peers or let maintenance skip them.
        let activity = store.maintenance().track();
        tokio::spawn(async move {
            let _activity = activity;
            retired.close().await;
        })
        .await
        .map_err(|e| ReloadError::Retire(e.to_string()))?;
        if invalid_target {
            return Err(ReloadError::InvalidModule);
        }
        Ok(())
    }
}

pub async fn reload_shared(shared: &SharedRuntime, store: &Store) -> Result<(), ReloadError> {
    ReloadLease::acquire(shared)
        .await
        .publish(store, None)
        .await
}
