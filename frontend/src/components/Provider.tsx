import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { Activity, AlertCircle, Check, ChevronDown, Copy, Play, Plus, RefreshCw, Search, Settings2, Trash2, X } from 'lucide-react'
import { DialogActions, Field, InfoTip, Modal, Toggle } from './UI'
import { Dropdown } from './Dropdown'
import { api, ApiError, mapModelSyncJob, modelSyncStatusOf, needsEndpointEdit, type ApiModelSyncJob, type ApiProxyPool, type ModelSyncJob, type ProviderKeyDraft } from '../api'
import { pollSyncJob } from '../sync-poll'
import { openAIEndpointPolicies, protocolOf, useTranslation, useWorkspace, type OpenAIEndpointPolicy, type Provider, type ProviderEndpoint, type ProviderModelSyncStatus } from '../workspace'
import { addSelectedModels, catalogProgress, clearKeyResults, createProbeSession, keyProgress, mergeDetectedModels, searchCatalog, type KeyDetection, type ProbeRun } from '../fetch-models'
import { RewriteEditor } from './RewriteEditor'
import { ChannelGroupsDialog } from './ChannelGroupsDialog'
import { rewriteCount, rewriteOf, validateRewrite, type RewriteConfig } from '../rewrite'
import { detectedKeyScope, planProviderKeySave, providerTestTargets, updateProviderKeyValue, type ProviderEndpointDraftState, type ProviderKeyDraftState } from '../key-drafts'
import { copyText } from '../clipboard'
export type { Provider } from '../workspace'
export type { ProviderKeyDraft } from '../api'

type KeyCheck = { ok: boolean; models: string[]; latency_ms: number; error: string | null }
type KeyProbe = { ok: boolean; model: string; latency_ms: number; endpoint: string; error: string | null }
type KeyDraft = ProviderKeyDraftState<KeyCheck, KeyProbe>
type EndpointDraft = ProviderEndpointDraftState & { endpoint: string; endpointRequiresEdit?: boolean }
type EditorOperation = {
  kind: 'idle' | 'saving' | 'toggling' | 'starting' | 'polling' | 'cancelling' | 'merging' | 'reloaded' | 'interrupted'
}
const MODEL_SYNC_TIMEOUT_MS = 5 * 60_000
let keyDraftId = 0
let endpointDraftId = 0
const createKeyDraft = (endpointId: number, configured = false, models: string[] | null = null, storedId: number | null = null): KeyDraft => ({ id: ++keyDraftId, value: '', configured, models, scopeError: null, check: null, probe: null, endpointId, storedId })
const initialDrafts = (provider?: Provider | null): { endpoints: EndpointDraft[]; keys: KeyDraft[] } => {
  if (!provider) {
    const first = ++endpointDraftId
    return { endpoints: [{ id: first, storedId: null, endpoint: '' }], keys: [createKeyDraft(first)] }
  }
  const entries = provider.endpoints.length
    ? provider.endpoints
    : [{ id: -1, endpoint: provider.endpoint, endpointRequiresEdit: provider.endpointRequiresEdit, keys: (provider.keyScopes || []).map((scope) => ({ id: scope.id, models: scope.models })) }]
  const endpoints: EndpointDraft[] = entries.map((entry, index) => ({
    id: ++endpointDraftId, storedId: entry.id > 0 ? entry.id : null, endpoint: entry.endpoint,
    endpointRequiresEdit: entry.endpointRequiresEdit || (index === 0 && provider.endpointRequiresEdit),
  }))
  const keys = entries.flatMap((entry, index) => {
    const local = endpoints[index].id
    if (entry.keys.length) return entry.keys.map((scope) => createKeyDraft(local, true, scope.models, scope.id > 0 ? scope.id : null))
    return Array.from({ length: Math.max(provider.keyCount || 1, 1) }, () => createKeyDraft(local, true))
  })
  return { endpoints, keys }
}
const maskKey = (value: string) => value.length > 12 ? `${value.slice(0, 4)}…${value.slice(-4)}` : '••••'
const MODEL_SYNC_MERGE_TIMEOUT_MS = 15_000
type PendingModelSync = {
  kind: 'tracking' | 'cancelling' | 'merging'
  job: ModelSyncJob | null
  owner: number
}
// Model sync jobs live in the gateway, so their client-side lock must survive
// a dialog unmount and be keyed by provider rather than by one dialog instance.
const pendingModelSync = new Map<number, PendingModelSync>()
let modelSyncSessionSequence = 0

async function withRecoverableTimeout<Value>(operation: () => Promise<Value>, timeoutMs: number): Promise<Value> {
  const pending = operation()
  // The underlying refresh has no abort signal. Keep a late rejection handled
  // after the recoverable timeout returns control to the dialog.
  void pending.catch(() => {})
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      pending,
      new Promise<Value>((_, reject) => {
        timer = setTimeout(() => reject(new Error('workspace refresh timed out')), timeoutMs)
      }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}

export function ProviderMark({ name, short, color, small = false }: Pick<Provider, 'name' | 'short' | 'color'> & { small?: boolean }) {
  return <span className={`provider-mark ${small ? 'small' : ''}`} style={{ background: `${color}14`, color }} aria-label={name}>{short}</span>
}

type PoolOption = Pick<ApiProxyPool, 'id' | 'name' | 'entry_count'>
type PoolRead = { target: number | null; epoch: number }
type PoolLoad =
  | { status: 'idle' }
  | (PoolRead & { status: 'loading' })
  | (PoolRead & { status: 'ready'; pools: PoolOption[] })
  | (PoolRead & { status: 'error'; message: 'plazaUnavailable' })

function validPools(value: unknown): value is PoolOption[] {
  if (!Array.isArray(value)) return false
  const ids = new Set<number>()
  for (const pool of value) {
    if (!pool || !Number.isSafeInteger(pool.id) || pool.id <= 0 || ids.has(pool.id) ||
        typeof pool.name !== 'string' || !pool.name.trim() ||
        !Number.isSafeInteger(pool.entry_count) || pool.entry_count < 0) return false
    ids.add(pool.id)
  }
  return true
}

function useProxyPools(open: boolean, target: number | null) {
  const [load, setLoad] = useState<PoolLoad>({ status: 'idle' })
  const [retryRevision, setRetryRevision] = useState(0)
  const currentEpoch = useRef(0)

  useLayoutEffect(() => {
    if (!open) {
      setLoad({ status: 'idle' })
      return
    }
    const epoch = ++currentEpoch.current
    const controller = new AbortController()
    setLoad({ status: 'loading', target, epoch })
    // Each target, open and retry owns a read. Retire it before aborting,
    // including when the transport ignores cancellation on timeout.
    const retire = () => {
      if (currentEpoch.current === epoch) currentEpoch.current++
      window.clearTimeout(timer)
      controller.abort()
    }
    const fail = () => {
      if (currentEpoch.current !== epoch) return
      retire()
      setLoad({ status: 'error', target, epoch, message: 'plazaUnavailable' })
    }
    const timer = window.setTimeout(fail, 15_000)
    void api<unknown>('/api/v1/proxy-pools', { signal: controller.signal }).then((pools) => {
      if (currentEpoch.current !== epoch) return
      if (!validPools(pools)) return fail()
      window.clearTimeout(timer)
      setLoad({ status: 'ready', target, epoch, pools })
    }, fail)
    return retire
  }, [open, target, retryRevision])

  // Check again inside event handlers: an open menu can outlive its render.
  const isCurrent = () => open && load.status === 'ready' && load.target === target && load.epoch === currentEpoch.current
  const pools = load.status === 'ready' && isCurrent() ? load.pools : null
  return { load, pools, isCurrent, retry: () => setRetryRevision((revision) => revision + 1) }
}

export function ProviderDialog({ open, saving, onClose, onSave, onDelete, onTest, provider }: {
  open: boolean
  saving: boolean
  onClose: () => void
  onSave: (provider: Provider, keys: ProviderKeyDraft[], removedKeyIds: number[]) => Promise<void>
  onDelete?: () => void
  onTest?: (provider: Provider, keyId?: number, secret?: string, signal?: AbortSignal) => Promise<string[]>
  provider?: Provider | null
}) {
  const [name, setName] = useState('')
  const { channelGroups, plugins, providers, refresh, notify, run } = useWorkspace()
  const t = useTranslation()
  const [family, setFamily] = useState<'openai' | 'anthropic' | 'gemini'>('openai')
  const [openAIPolicy, setOpenAIPolicy] = useState<OpenAIEndpointPolicy>('openai')
  const type = family === 'openai' ? openAIPolicy : family
  const [group, setGroup] = useState('official')
  const [mode, setMode] = useState<'single' | 'unified'>('single')
  const [pluginId, setPluginId] = useState('')
  const [endpointDrafts, setEndpointDrafts] = useState<EndpointDraft[]>(() => initialDrafts(provider).endpoints)
  const [enabled, setEnabled] = useState(provider?.enabled ?? true)
  const [runs, setRuns] = useState<ProbeRun[]>([])
  const [probes] = useState(() => createProbeSession(setRuns, (cause) => {
    notify(cause instanceof Error ? cause.message : String(cause))
  }))
  const testing = runs.find((run) => run.kind === 'check')
  const probing = runs.find((run) => run.kind === 'probe')
  const fetching = runs.some((run) => run.kind === 'fetch')
  const busy = saving || runs.length > 0
  const [keyDrafts, setKeyDrafts] = useState<KeyDraft[]>(() => initialDrafts(provider).keys)
  const [groupOpen, setGroupOpen] = useState(false)
  const [models, setModels] = useState<string[]>(provider?.modelsList || [])
  const [autoSyncModels, setAutoSyncModels] = useState(provider?.autoSyncModels ?? false)
  const syncedModels = useRef(new Set<string>())
  const [operation, setOperation] = useState<EditorOperation>({ kind: 'idle' })
  // Claim the editor before React renders the disabled controls. A previous
  // handler (including a poll racing cancellation) cannot release a newer claim.
  const active = useRef<EditorOperation | null>(operation)
  const transition = (kind: EditorOperation['kind']) => {
    const next = { kind }
    active.current = next
    setOperation(next)
    return () => active.current === next
  }
  const locked = busy || operation.kind !== 'idle'
  // Outcome of the sync run inside this dialog, a clean run included; the
  // provider row the dialog was opened from keeps the status from before it.
  const [modelSyncRun, setModelSyncRun] = useState<{ status: ProviderModelSyncStatus | null } | null>(null)
  // The sync job this dialog follows: the gateway probes the keys off the
  // request and the dialog reads the job's progress until it ends.
  const [modelSyncJob, setModelSyncJob] = useState<ModelSyncJob | null>(null)
  const modelSyncSession = useRef(0)
  const [modelDraft, setModelDraft] = useState('')
  // null closes the dialog. Expanding a row only reveals its checkboxes:
  // the saved scope changes on a detection result or an explicit edit.
  const [expandedScopes, setExpandedScopes] = useState<number[] | null>(null)
  const modelSettingsOpen = expandedScopes !== null
  const [fetchOpen, setFetchOpen] = useState(false)
  const [fetchQuery, setFetchQuery] = useState('')
  const [fetchResults, setFetchResults] = useState<KeyDetection[]>([])
  const [removedKeyIds, setRemovedKeyIds] = useState<number[]>([])
  const [selectedModels, setSelectedModels] = useState<string[]>([])
  const [rewrite, setRewrite] = useState<RewriteConfig>(() => rewriteOf(provider))
  const [proxyPoolId, setProxyPoolId] = useState<number | null>(provider?.proxyPoolId ?? null)
  const { load: poolLoad, pools, isCurrent: poolsCurrent, retry: retryPools } = useProxyPools(open, provider?.id ?? null)
  const [monitorEnabled, setMonitorEnabled] = useState(provider?.monitor?.enabled ?? false)
  const [advancedOpen, setAdvancedOpen] = useState(false)
  const [autoSyncOpen, setAutoSyncOpen] = useState(true)
  const [monitorOpen, setMonitorOpen] = useState(true)
  const [rewriteOpen, setRewriteOpen] = useState(false)
  useLayoutEffect(() => {
    setRuns([])
    setFetchOpen(false)
    setExpandedScopes(null)
    if (!open) return
    const session = ++modelSyncSessionSequence
    modelSyncSession.current = session
    const nextType = provider ? protocolOf(provider) : 'openai'
    const drafts = initialDrafts(provider)
    setName(provider?.name || '')
    if (nextType === 'anthropic' || nextType === 'gemini') {
      setFamily(nextType)
      setOpenAIPolicy('openai')
    } else {
      setFamily('openai')
      setOpenAIPolicy(nextType)
    }
    setGroup(provider?.group || 'official')
    setMode(provider?.mode || 'single')
    setPluginId(provider?.pluginId || '')
    setEndpointDrafts(drafts.endpoints)
    setEnabled(provider?.enabled ?? true)
    setKeyDrafts(drafts.keys)
    setModels([...(provider?.modelsList || [])])
    setAutoSyncModels(provider?.autoSyncModels ?? false)
    syncedModels.current = new Set(provider?.modelsList)
    const pendingSync = provider ? pendingModelSync.get(provider.id) : undefined
    if (provider && pendingSync) pendingModelSync.set(provider.id, { ...pendingSync, owner: session })
    const resumedJob = pendingSync?.job ?? (pendingSync && provider ? { providerId: provider.id, startedAt: '', phase: 'running' as const, keys: [], result: null, error: '' } : null)
    setModelSyncJob(resumedJob)
    transition(pendingSync?.kind === 'merging' && pendingSync.job ? 'merging' : pendingSync ? 'polling' : 'idle')
    setModelSyncRun(null)
    setModelDraft('')
    setFetchResults([])
    setSelectedModels([])
    setRemovedKeyIds([])
    setGroupOpen(false)
    setRewrite(rewriteOf(provider))
    setProxyPoolId(provider?.proxyPoolId ?? null)
    setMonitorEnabled(provider?.monitor?.enabled ?? false)
    setAdvancedOpen(false)
    setAutoSyncOpen(true)
    setMonitorOpen(true)
    setRewriteOpen(false)
    if (pendingSync?.kind === 'merging' && pendingSync.job) {
      queueMicrotask(() => { void settleModelSyncRef.current(pendingSync.job as ModelSyncJob, session) })
    }
    return () => {
      active.current = null
      probes.reset()
    }
  }, [open, provider?.id, probes])
  // Invalidate before paint, including results that already landed. Scope and
  // feedback edits replace key objects without changing the request inputs.
  useLayoutEffect(() => {
    probes.revise('config')
    setKeyDrafts((current) => clearKeyResults(current, 'all'))
    setFetchResults([])
  }, [probes, endpointDrafts, type, mode, pluginId, proxyPoolId, rewrite.headers])
  useLayoutEffect(() => {
    probes.revise('target')
    setKeyDrafts((current) => clearKeyResults(current, 'probe'))
  }, [probes, models[0]])
  const firstEndpoint = endpointDrafts[0]
  const endpoint = firstEndpoint?.endpoint || ''
  const firstKeys = keyDrafts.filter((key) => key.endpointId === firstEndpoint?.id)
  const visibleEndpoints = mode === 'unified' ? endpointDrafts : [firstEndpoint]
  const visibleKeys = mode === 'unified' ? keyDrafts : firstKeys
  const testDrafts = providerTestTargets(visibleKeys, visibleEndpoints, !!pluginId)
  const pluginAdapters = plugins.filter((item) => item.enabled && item.events.includes('provider.fetch'))
  const selectedPlugin = pluginAdapters.find((item) => item.id === pluginId)
  const bindingChanged = Boolean(provider && (provider.pluginId || '') !== pluginId)
  const canDiscover = !bindingChanged && (!pluginId || selectedPlugin?.events.includes('provider.models'))
  const pluginHint = bindingChanged ? 'pluginBindingChanged' : !selectedPlugin ? 'pluginUnavailable'
    : canDiscover ? 'pluginProviderHint' : 'pluginModelsUnavailable'
  const addModel = () => {
    const id = modelDraft.trim()
    if (!id) { notify(t('modelIdRequired')); return }
    if (models.includes(id)) { notify(t('modelExists')); return }
    setModels((current) => [...current, id])
    setModelDraft('')
    notify(t('modelAdded', { name: id }))
  }
  // Detection always targets the first address: unified channels share one
  // model catalog, so every key of the first address is probed and later
  // addresses only participate in inference failover.
  const discoverKey = (key: KeyDraft, address: string, signal: AbortSignal) => {
    const secret = key.value.trim()
    if (provider && !bindingChanged && onTest && key.storedId !== null) return onTest({ ...provider, type, endpoint: address, proxyPoolId, headers: rewrite.headers }, key.storedId, secret || undefined, signal)
    if (!secret) return Promise.reject(new Error(t('apiKeyRequired')))
    return api<{ models: string[] }>('/api/v1/providers/test', {
      method: 'POST', signal,
      body: JSON.stringify({ protocol: type, endpoint: address, secret, plugin_id: pluginId || undefined, proxy_pool_id: proxyPoolId, headers: rewrite.headers }),
    }).then((result) => result.models)
  }
  const detectModels = async (key: KeyDraft, signal: AbortSignal): Promise<KeyDetection> => {
    const address = endpointDrafts.find((entry) => entry.id === key.endpointId)?.endpoint || ''
    try {
      return { keyId: key.id, models: await discoverKey(key, address, signal), error: null }
    } catch (cause) {
      return { keyId: key.id, models: null, error: cause instanceof Error ? cause.message : String(cause) }
    }
  }
  // A key can only serve the provider models its own catalog lists, so a
  // limited scope starts from that intersection instead of every model.
  // A manual scope edit cancels the row's run (see `toggleKeyModel`), so a late
  // detection can never replace the operator's own selection.
  const detectKeyScope = (key: KeyDraft) => {
    setKeyDrafts((current) => clearKeyResults(current, 'scope', [key]))
    void probes.run(key.id, provider?.id ?? null, [key], detectModels, (result) => {
      const scope = result.models && detectedKeyScope(models, result.models)
      setKeyDrafts((current) => current.map((item) => {
        if (item.id !== key.id) return item
        if (!scope) return { ...item, scopeError: result.error }
        return { ...item, models: scope, scopeError: scope.length ? null : t('keyScopeNoMatch') }
      }))
    })
  }
  const closeModelSettings = () => {
    for (const { kind } of runs) if (typeof kind === 'number') probes.cancel(kind)
    setExpandedScopes(null)
  }
  // The click itself limits the key, so a detection that never starts or fails
  // leaves a deliberately empty scope instead of silently saving "all models".
  const limitKeyModels = (key: KeyDraft) => {
    setExpandedScopes((current) => current && [...current, key.id])
    const limited = { ...key, models: [], scopeError: null }
    setKeyDrafts((current) => current.map((item) => item.id === key.id ? limited : item))
    const address = endpointDrafts.find((entry) => entry.id === key.endpointId)?.endpoint || ''
    if (canDiscover && (pluginId || address.trim())) detectKeyScope(limited)
  }
  const closeFetch = () => {
    probes.cancel('fetch')
    if (fetching) setFetchResults([])
    setFetchOpen(false)
  }
  const openFetch = () => {
    if (!pluginId && !endpoint.trim()) { notify(t('endpointRequired')); return }
    if (!provider && !firstKeys.some((key) => key.value.trim())) { notify(t('apiKeyRequired')); return }
    setFetchQuery('')
    setFetchOpen(true)
    setFetchResults([])
    setSelectedModels([])
    void probes.run('fetch', provider?.id ?? null, firstKeys, detectModels,
      (result) => setFetchResults((current) => [...current, result]),
      (results) => {
        setFetchResults(results)
        const union = mergeDetectedModels(results)
        setSelectedModels(models.filter((model) => union.includes(model)))
        const failed = results.find((result) => result.error)
        if (failed?.error && !union.length) notify(failed.error)
      })
  }
  const toggleAutoSyncModels = async (checked: boolean) => {
    if (!provider || locked || active.current !== operation) return
    const current = transition('toggling')
    try {
      await run(() => api(`/api/v1/providers/${provider.id}/model-sync`, {
        method: 'PUT',
        body: JSON.stringify({ enabled: checked }),
      }), ['providers'], current)
      if (!current()) return
      setAutoSyncModels(checked)
      notify(checked ? t('providerModelAutoSyncEnabled') : t('providerModelAutoSyncDisabled'))
    } catch (cause) {
      if (current()) notify(cause instanceof Error ? cause.message : String(cause))
    } finally {
      if (current()) transition('idle')
    }
  }
  const mergeSyncedModels = (models: string[]) => {
    // Preserve additions against the last applied catalog, not the opening
    // snapshot. As before, every model returned by the sync is included.
    const previous = syncedModels.current
    syncedModels.current = new Set(models)
    setModels((draft) => [...new Set([...models, ...draft.filter((model) => !previous.has(model))])])
  }
  const refreshCatalog = async () => {
    if (await refresh(undefined, ['providers', 'routes'], { background: true }) === false) {
      throw new Error('Workspace refresh superseded')
    }
  }
  // Reports how a sync job ended, once: a cancelled one changed nothing, a
  // failed one says why, and an applied one re-reads the lists it changed.
  const settleModelSync = async (job: ModelSyncJob, session = modelSyncSession.current) => {
    if (pendingModelSync.get(job.providerId)?.owner !== session) return
    const result = job.result
    if (job.phase === 'cancelled') {
      pendingModelSync.delete(job.providerId)
      transition('idle')
      notify(t('providerModelSyncCancelled'))
      return
    }
    if (job.phase !== 'done' || !result) {
      // A done job without a result is ambiguous. The gateway may have applied
      // its catalog before a later runtime refresh failed, so never release the
      // save lock against the dialog's opening snapshot.
      pendingModelSync.set(job.providerId, { kind: 'merging', job, owner: session })
      const current = transition('merging')
      try {
        await withRecoverableTimeout(refreshCatalog, MODEL_SYNC_MERGE_TIMEOUT_MS)
        if (current()) transition('reloaded')
      } catch {
        if (current()) interruptSync()
      }
      return
    }
    pendingModelSync.set(job.providerId, { kind: 'merging', job, owner: session })
    const current = transition('merging')
    try {
      await withRecoverableTimeout(
        () => run(async () => undefined, ['providers', 'routes'], current),
        MODEL_SYNC_MERGE_TIMEOUT_MS,
      )
    } catch (cause) {
      // The completed job still carries the committed catalog.
      if (current() && cause instanceof Error && cause.message === 'workspace refresh timed out') {
        interruptSync()
        return
      }
      if (current()) notify(cause instanceof Error ? cause.message : String(cause))
    }
    if (!current()) return
    pendingModelSync.delete(job.providerId)
    setModelSyncRun({ status: modelSyncStatusOf(result.status) })
    mergeSyncedModels(result.models)
    transition('idle')
    if (job.error) {
      notify(job.error)
      return
    }
    // Keys that failed (for example a revoked one) did not block the sync:
    // name them so the operator knows which key to fix.
    const summary = t('providerModelSyncComplete', { added: result.addedModels, removed: result.removedModels, routesAdded: result.addedCandidates, routesRemoved: result.removedCandidates })
    notify(result.keyErrors.length
      ? `${summary} ${t('providerModelSyncPartial', { failed: result.keyErrors.length })} ${result.keyErrors.map((item) => t('providerModelSyncKeyError', { number: item.index, message: item.message })).join(' ')}`
      : summary)
  }
  // The polling effect outlives renders; it settles through the latest reporter.
  const settleModelSyncRef = useRef(settleModelSync)
  settleModelSyncRef.current = settleModelSync
  const requestModelSync = async (method: 'POST' | 'DELETE') => {
    if (!provider || active.current !== operation) return
    const providerId = provider.id
    const session = modelSyncSession.current
    const cancelling = method === 'DELETE'
    if (cancelling ? operation.kind !== 'polling' : locked) return
    const current = transition(cancelling ? 'cancelling' : 'starting')
    pendingModelSync.set(providerId, { kind: cancelling ? 'cancelling' : 'tracking', job: modelSyncJob, owner: session })
    try {
      const job = mapModelSyncJob(await api<ApiModelSyncJob>(`/api/v1/providers/${providerId}/models/sync`, { method }))
      if (pendingModelSync.get(providerId)?.owner !== session) return
      pendingModelSync.set(providerId, { kind: job.phase === 'running' ? 'tracking' : 'merging', job, owner: session })
      setModelSyncJob(job)
      if (job.phase === 'cancelled') {
        pendingModelSync.delete(providerId)
        if (current()) {
          transition('idle')
          notify(t('providerModelSyncCancelled'))
        }
        return
      }
      if (!current()) return
      if (job.phase === 'running') transition('polling')
      else void settleModelSyncRef.current(job, session)
    } catch (cause) {
      if (pendingModelSync.get(providerId)?.owner !== session) return
      const explicitFailure = cause instanceof ApiError && cause.status >= 400 && cause.status < 500
      if (cancelling && cause instanceof ApiError && cause.status === 409) {
        pendingModelSync.set(providerId, { kind: 'tracking', job: modelSyncJob, owner: session })
      } else if (!cancelling && !explicitFailure) {
        // The POST may have been accepted even though its response was lost.
        pendingModelSync.set(providerId, { kind: 'tracking', job: modelSyncJob, owner: session })
        if (!modelSyncJob) {
          const synthetic: ModelSyncJob = { providerId, startedAt: '', phase: 'running', keys: [], result: null, error: '' }
          setModelSyncJob(synthetic)
        }
      } else {
        pendingModelSync.delete(providerId)
      }
      if (!current()) return
      transition(cancelling || (!explicitFailure && !cancelling) ? 'polling' : 'idle')
      notify(cancelling && cause instanceof ApiError && cause.status === 409
        ? t('syncCancelConflict')
        : cause instanceof Error ? cause.message : String(cause))
    }
  }
  const syncRunning = operation.kind === 'polling' || operation.kind === 'cancelling'
  const syncProviderId = modelSyncJob?.providerId ?? null
  const interrupted = operation.kind === 'interrupted'
  const interruptSync = () => {
    if (provider) pendingModelSync.set(provider.id, { kind: 'tracking', job: modelSyncJob, owner: modelSyncSession.current })
    transition('interrupted')
    setAdvancedOpen(true)
    setAutoSyncOpen(true)
    notify(t('providerModelSyncInterrupted'))
  }
  // A missing job has no result to merge. Read the refreshed workspace after
  // React commits it, since the dialog's original provider prop is a snapshot.
  useLayoutEffect(() => {
    if (operation.kind !== 'reloaded' || active.current !== operation) return
    const fresh = providers.find((item) => item.id === syncProviderId)
    if (!fresh) return interruptSync()
    const pending = pendingModelSync.get(fresh.id)
    mergeSyncedModels(fresh.modelsList)
    setModelSyncRun({ status: fresh.modelSyncStatus ?? null })
    pendingModelSync.delete(fresh.id)
    transition('idle')
    if (pending?.job?.error) notify(pending.job.error)
  }, [operation, providers, syncProviderId])
  useEffect(() => {
    // Pause during DELETE so a conflict resumes with a fresh status read.
    if (operation.kind !== 'polling' || syncProviderId === null || active.current !== operation) return
    const controller = new AbortController()
    const stop = pollSyncJob(
      async () => {
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)])
        const job = await api<ApiModelSyncJob | null>(`/api/v1/providers/${syncProviderId}/models/sync`, { signal })
        return job && mapModelSyncJob(job)
      },
      (job) => {
        if (active.current !== operation) return false
        pendingModelSync.set(syncProviderId, { kind: job.phase === 'running' ? 'tracking' : 'merging', job, owner: modelSyncSession.current })
        setModelSyncJob(job)
        if (job.phase === 'running') return true
        void settleModelSyncRef.current(job)
        return false
      },
      async (reason) => {
        if (active.current !== operation) return
        // A timed-out job could still commit. Offer a status retry even if
        // the background workspace refresh is also stalled.
        if (reason === 'interrupted') {
          interruptSync()
          void refresh(undefined, ['providers', 'routes'], { background: true }).catch(() => {})
          return
        }
        const current = transition('merging')
        pendingModelSync.set(syncProviderId, { kind: 'merging', job: modelSyncJob, owner: modelSyncSession.current })
        try {
          await withRecoverableTimeout(refreshCatalog, MODEL_SYNC_MERGE_TIMEOUT_MS)
          if (current()) transition('reloaded')
        } catch {
          if (current()) interruptSync()
        }
      },
      MODEL_SYNC_TIMEOUT_MS,
    )
    return () => { stop(); controller.abort() }
  }, [operation, syncProviderId, open])
  const applyFetch = () => {
    if (!selectedModels.length) return
    setModels((current) => addSelectedModels(current, selectedModels))
    notify(t('modelsAddedCount', { count: selectedModels.length }))
    closeFetch()
  }
  const toggleSelected = (model: string) => setSelectedModels((current) => current.includes(model) ? current.filter((item) => item !== model) : [...current, model])
  const testKeys = async () => {
    if (!testDrafts.length) return
    setKeyDrafts((current) => clearKeyResults(current, 'check', testDrafts))
    await probes.run('check', provider?.id ?? null, testDrafts,
      async (key, signal) => {
        const address = visibleEndpoints.find((entry) => entry.id === key.endpointId)
        const started = Date.now()
        try {
          const discovered = await discoverKey(key, address?.endpoint ?? '', signal)
          const check: KeyCheck = { ok: discovered.length > 0, models: discovered, latency_ms: Date.now() - started, error: discovered.length ? null : t('keyTestNoModels') }
          return { id: key.id, check }
        } catch (cause) {
          return { id: key.id, check: { ok: false, models: [], latency_ms: Date.now() - started, error: cause instanceof Error ? cause.message : String(cause) } }
        }
      },
      (result) => setKeyDrafts((current) => current.map((key) => key.id === result.id ? { ...key, check: result.check } : key)),
      (results) => notify(t('keyTestSummary', { ok: results.filter((result) => result.check.ok).length, total: results.length })))
  }
  // Inference probe: a key can list models while /chat/completions is broken,
  // so catalog detection and a real minimal inference ping are shown separately.
  const probeKeys = async () => {
    if (!provider) { notify(t('probeSaveFirst')); return }
    if (!models.length) { notify(t('modelsRequired')); return }
    if (!pluginId && !endpoint.trim()) { notify(t('endpointRequired')); return }
    setKeyDrafts((current) => clearKeyResults(current, 'probe', firstKeys))
    await probes.run('probe', provider.id, firstKeys,
      async (key, signal) => {
        const started = Date.now()
        try {
          const response = await api<{ model: string; result: { ok: boolean; latency_ms: number; endpoint: string; error: string | null } }>(`/api/v1/providers/${provider.id}/probe`, {
            method: 'POST', signal,
            body: JSON.stringify({ model: models[0], protocol: type, endpoint: endpoint.trim(), secret: key.value.trim() || undefined, key_id: key.value.trim() ? undefined : key.storedId ?? undefined, proxy_pool_id: proxyPoolId, headers: rewrite.headers }),
          })
          return { id: key.id, probe: { ok: response.result.ok, model: response.model, latency_ms: response.result.latency_ms, endpoint: response.result.endpoint, error: response.result.error } as KeyProbe }
        } catch (cause) {
          return { id: key.id, probe: { ok: false, model: models[0], latency_ms: Date.now() - started, endpoint: '', error: cause instanceof Error ? cause.message : String(cause) } as KeyProbe }
        }
      },
      (result) => setKeyDrafts((current) => current.map((key) => key.id === result.id ? { ...key, probe: result.probe } : key)),
      (results) => notify(t('keyProbeSummary', { ok: results.filter((result) => result.probe.ok).length, total: results.length })))
  }
  const clearModels = () => {
    setModels([])
    notify(t('modelsCleared'))
  }
  const addKey = (endpointId: number) => setKeyDrafts((current) => [...current, createKeyDraft(endpointId)])
  const reviseKey = (id: number) => {
    probes.revise(id)
    // Cancelling a partial run must not turn its successful subset into a pass.
    if (testing?.ids.has(id)) setKeyDrafts((current) => clearKeyResults(current, 'check', testDrafts))
    if (probing?.ids.has(id)) setKeyDrafts((current) => clearKeyResults(current, 'probe'))
    setFetchResults([])
  }
  const updateKey = (id: number, value: string) => {
    reviseKey(id)
    setKeyDrafts((current) => updateProviderKeyValue(current, id, value))
  }
  const removeKey = (id: number) => {
    const key = keyDrafts.find((item) => item.id === id)
    if (!key || keyDrafts.filter((item) => item.endpointId === key.endpointId).length <= 1) return
    reviseKey(id)
    if (key.storedId !== null) setRemovedKeyIds((current) => [...current, key.storedId as number])
    setKeyDrafts((current) => current.filter((item) => item.id !== id))
  }
  const addEndpoint = () => {
    const id = ++endpointDraftId
    setEndpointDrafts((current) => [...current, { id, storedId: null, endpoint: '' }])
    setKeyDrafts((current) => [...current, createKeyDraft(id)])
  }
  const updateEndpoint = (id: number, value: string) => {
    setEndpointDrafts((current) => current.map((entry) => entry.id === id ? { ...entry, endpoint: value } : entry))
  }
  const removeEndpoint = (id: number) => {
    if (endpointDrafts.length <= 1) return
    const removed = keyDrafts.filter((key) => key.endpointId === id).flatMap((key) => key.storedId === null ? [] : [key.storedId])
    setRemovedKeyIds((current) => [...current, ...removed])
    setEndpointDrafts((current) => current.filter((entry) => entry.id !== id))
    setKeyDrafts((current) => current.filter((key) => key.endpointId !== id))
  }
  const toggleKeyModel = (id: number, model: string) => {
    probes.cancel(id)
    setKeyDrafts((current) => current.map((key) => {
      if (key.id !== id) return key
      const scope = key.models || []
      return { ...key, scopeError: null, models: scope.includes(model) ? scope.filter((item) => item !== model) : [...scope, model] }
    }))
  }
  const clearKeyScope = (id: number) => {
    probes.cancel(id)
    setExpandedScopes((current) => current && current.filter((item) => item !== id))
    setKeyDrafts((current) => current.map((key) => key.id === id ? { ...key, models: null, scopeError: null } : key))
  }
  const missingPool = pools !== null && proxyPoolId !== null && !pools.some((pool) => pool.id === proxyPoolId)
  const canSubmit = () => !locked && poolsCurrent() && !missingPool
  const changePool = (value: string) => {
    if (busy || !poolsCurrent() || !pools) return
    if (value === 'direct') {
      setProxyPoolId(null)
      return
    }
    const pool = pools.find((item) => String(item.id) === value)
    if (pool) setProxyPoolId(pool.id)
  }
  const submit = async (event: React.FormEvent) => {
    event.preventDefault()
    if (active.current !== operation || !canSubmit()) return
    if (!name.trim()) { notify(t('channelNameRequired')); return }
    if (!provider && !visibleKeys.some((key) => key.value.trim())) { notify(t('apiKeyRequired')); return }
    if (!pluginId && !endpoint.trim()) { notify(t('endpointRequired')); return }
    if (endpointDrafts.some(needsEndpointEdit)) { notify(t('endpointRequiresEdit')); return }
    if (mode === 'unified' && endpointDrafts.some((entry) => !entry.endpoint.trim())) { notify(t('endpointRequired')); return }
    if (!models.length) { notify(t('modelsRequired')); return }
    const rewriteIssues = validateRewrite(rewrite)
    if (rewriteIssues.length) { notify(t(rewriteIssues[0].key, rewriteIssues[0].values)); return }
    const current = transition('saving')
    try {
      // Single-address channels keep only the first address; keys of dropped
      // addresses are deleted by the endpoint cascade, so never submit them.
      // Stored keys with a new value are replaced in place by key id; blank
      // stored keys keep their row and model scope.
      const { activeDrafts, submitKeys, wireKeys, removed } = planProviderKeySave(keyDrafts, endpointDrafts, mode, removedKeyIds, Boolean(provider))
      if (activeDrafts.some((entry) => !submitKeys.some((key) => key.endpointId === entry.id))) {
        notify(t('apiKeyRequired'))
        return
      }
      const endpoints: ProviderEndpoint[] = activeDrafts.map((entry) => ({
        id: entry.storedId ?? -entry.id, endpoint: entry.endpoint.trim(), endpointRequiresEdit: entry.endpointRequiresEdit,
        keys: submitKeys.filter((key) => key.endpointId === entry.id).map((key) => ({ id: key.storedId ?? 0, models: key.models, endpointId: entry.storedId ?? -entry.id })),
      }))
      const saved: Provider = { id: provider?.id || Date.now(), name: name.trim(), short: name.trim().charAt(0).toUpperCase(), type, group, models: models.length, latency: provider?.latency || 0, success: provider?.success || '—', requests: provider?.requests || '0', attempts: provider?.attempts || '0', color: provider?.color || '#c4f4aa', enabled, endpoint: endpoint.trim(), mode, endpoints, modelsList: models, autoSyncModels, modelSyncLastAttemptAt: provider?.modelSyncLastAttemptAt, modelSyncLastError: provider?.modelSyncLastError, keyCount: submitKeys.length, keyScopes: provider?.keyScopes, pluginId: pluginId || (provider?.pluginId ? null : undefined), proxyPoolId, monitor: { providerId: provider?.id || 0, enabled: monitorEnabled, intervalSeconds: provider?.monitor?.intervalSeconds ?? 60, timeoutSeconds: provider?.monitor?.timeoutSeconds ?? 10, failureThreshold: provider?.monitor?.failureThreshold ?? 1, recoveryThreshold: provider?.monitor?.recoveryThreshold ?? 1, status: provider?.monitor?.status || 'unknown', consecutiveFailures: provider?.monitor?.consecutiveFailures || 0, consecutiveSuccesses: provider?.monitor?.consecutiveSuccesses || 0, lastCheckedAt: provider?.monitor?.lastCheckedAt || null, lastSuccessAt: provider?.monitor?.lastSuccessAt || null, lastError: provider?.monitor?.lastError || '', lastLatencyMs: provider?.monitor?.lastLatencyMs || null }, ...rewrite }
      await onSave(saved, wireKeys, removed)
    } catch (cause) {
      if (current()) notify(cause instanceof Error ? cause.message : String(cause))
    } finally {
      if (current()) transition('idle')
    }
  }
  const openGroupManager = () => setGroupOpen(true)
  const groupLabel = (id: string) => {
    if (id === 'official') return t('officialChannels')
    if (id === 'free') return t('freeChannels')
    if (id === 'team') return t('teamChannels')
    return channelGroups.find((item) => item.id === id)?.name || t('noGroup')
  }
  const protocolOptions = [
    { value: 'openai', label: t('openaiCompatible'), description: t('openaiProtocolHint'), badge: 'OpenAI' },
    { value: 'anthropic', label: t('anthropicCompatible'), description: t('anthropicProtocolHint'), badge: 'Claude' },
    { value: 'gemini', label: t('geminiCompatible'), description: t('geminiProtocolHint'), badge: 'Gemini' },
  ]
  const selectPlugin = (nextId: string) => {
    setPluginId(nextId)
    setEndpointDrafts((current) => current.map((entry) => {
      if (needsEndpointEdit(entry)) return entry
      if (entry.endpoint && entry.endpoint !== `plugin://${pluginId}`) return entry
      return { ...entry, endpoint: nextId ? `plugin://${nextId}` : '' }
    }))
  }
  const syncStatus = modelSyncRun ? modelSyncRun.status : (provider?.modelSyncStatus ?? null)
  // The gateway's own status is translated. Text it stored without a status
  // this console knows shows as-is until a sync runs here.
  const syncStatusText = syncStatus
    ? (syncStatus.kind === 'failed'
      ? t('providerModelSyncFailed')
      : syncStatus.kind === 'cancelled'
        ? t('providerModelSyncCancelledStatus')
        : t('providerModelSyncPartialStatus', { answered: syncStatus.answered, total: syncStatus.total, keys: syncStatus.failed.join(', ') }))
    : (modelSyncRun ? '' : provider?.modelSyncLastError || '')
  const checks = keyProgress(testDrafts, 'check', testing)
  const inferences = keyProgress(firstKeys, 'probe', probing)
  const { models: fetchUnion, showUnion, failed } = catalogProgress(fetchResults, fetching)
  const { visible: visibleUnion, showEmpty: showEmptyUnion } = searchCatalog(fetchUnion, fetchQuery, fetching)
  // A completed fetch that found nothing must not leave a SAVED provider's
  // model list looking freshly verified — it is labeled prior configuration.
  // A brand-new channel has no saved configuration, so the note never applies.
  const fetchFailed = !!provider && failed
  const renderKeys = (endpointId: number) => {
    const keys = keyDrafts.filter((key) => key.endpointId === endpointId)
    return <div className="key-input-list">{keys.map((key, index) => <div className="key-input-item" key={key.id}>
      <div className="key-input-row">
        <input
          className="field"
          type="password"
          value={key.value}
          onChange={(event) => updateKey(key.id, event.target.value)}
          placeholder={key.configured ? t('keepStoredKey') : t('apiKeyPlaceholder')}
          aria-label={t('apiKeyNumber', { number: index + 1 })}
          autoComplete="new-password"
        />
        <button type="button" className="icon-button" disabled={keys.length === 1} onClick={() => removeKey(key.id)} aria-label={t('removeApiKey', { number: index + 1 })}>
          <X size={14} />
        </button>
      </div>
      {key.configured && key.value.trim() && <small className="field-hint">{t('keyReplacesStored')}</small>}
      {key.models === null
        ? <small className="field-hint">{key.configured && !key.value.trim() ? t('keyScopeStored') : t('keyScopeAll')}</small>
        : <small className="field-hint">{t('keyScopeCount', { count: key.models.length })} · <button type="button" className="button text-button key-scope-edit" onClick={() => setExpandedScopes([])}>{t('keyModelsEdit')}</button></small>}
      {key.scopeError && <small className="key-scope-error">{key.scopeError}</small>}
    </div>)}</div>
  }
  const keyLabel = (
    <span className="field-label">
      {t('apiKeys')}
      <InfoTip text={`${t('multipleKeysHint')} ${t('keyScopeHint')}`} />
    </span>
  )
  const testButton = (
    <button
      type="button"
      className="button text-button"
      disabled={busy || !canDiscover || !testDrafts.length}
      onClick={testKeys}
    >
      <Play size={13} />{testing ? t('keyTesting') : t('testKeys')}
    </button>
  )
  const addKeyButton = (endpointId: number) => (
    <button type="button" className="button text-button" onClick={() => addKey(endpointId)}>
      <Plus size={14} />{t('addKey')}
    </button>
  )
  if (!open) return null
  const closeDialog = () => {
    active.current = null
    probes.reset()
    setRuns([])
    onClose()
  }
  return <>{!groupOpen && !modelSettingsOpen && !fetchOpen && <Modal open={open} onClose={closeDialog} title={provider ? t('manageProvider', { name: provider.name }) : t('connectProviderTitle')} description={t('providerDialogSubtitle')} descriptionTip size="channel-dialog">
    <form className="channel-form" onSubmit={submit}>
      <div className="channel-scroll">
      <div className="channel-section-title">
        <h3>{t('basicInformation')}</h3>
        <label className="channel-enabled">
          {t('enableProvider')}
          <Toggle label={t('enableProvider')} checked={enabled} onChange={() => setEnabled(!enabled)} />
        </label>
      </div>
      <div className="channel-fields">
        <Field label={t('channelName')} value={name} onChange={setName} required placeholder={t('channelNamePlaceholder')} />
        <Dropdown
          label={t('providerConnectionType')}
          value={pluginId}
          options={[
            { value: '', label: t('httpProvider') },
            ...(provider?.pluginId && !pluginAdapters.some((item) => item.id === provider.pluginId)
              ? [{ value: provider.pluginId, label: provider.pluginId, description: t('pluginUnavailable') }]
              : []),
            ...pluginAdapters.map((item) => ({
              value: item.id,
              label: item.name,
              description: item.id,
            })),
          ]}
          onChange={selectPlugin}
          disabled={busy}
        />
        {(pluginId || bindingChanged) && (
          <p className="setting-note plugin-provider-hint">{t(pluginHint)}</p>
        )}
        <div className={`provider-type-fields${family === 'openai' ? ' has-policy' : ''}`}>
          <Dropdown label={t('providerType')} value={family} options={protocolOptions} onChange={(value) => { setFamily(value as typeof family) }} />
          {family === 'openai' && <Dropdown label={t('openaiEndpointPolicy')} value={openAIPolicy} options={Object.entries(openAIEndpointPolicies).map(([value, label]) => ({ value, label: t(label) }))} onChange={(value) => { setOpenAIPolicy(value as OpenAIEndpointPolicy) }} />}
        </div>
        <Dropdown label={t('channelGroup')} value={group} options={channelGroups.map((item) => ({ value: item.id, label: groupLabel(item.id), description: item.id === 'official' ? t('officialGroupHint') : item.id === 'free' ? t('freeGroupHint') : item.id === 'team' ? t('teamGroupHint') : item.description }))} onChange={setGroup} onCreate={openGroupManager} />
        <Dropdown label={t('channelMode')} value={mode} options={[{ value: 'single', label: t('singleChannel'), description: t('singleChannelHint') }, { value: 'unified', label: t('unifiedChannel'), description: t('unifiedChannelHint') }]} onChange={(value) => setMode(value as 'single' | 'unified')} />
        <div>
          <Dropdown
            key={poolLoad.status === 'idle' ? 'idle' : poolLoad.epoch}
            label={t('proxyPoolBinding')}
            value={proxyPoolId === null ? 'direct' : String(proxyPoolId)}
            placeholder={proxyPoolId === null ? t('proxyPoolDirect') : String(proxyPoolId)}
            disabled={busy || pools === null}
            options={pools === null ? [] : [
              { value: 'direct', label: t('proxyPoolDirect'), description: t('proxyPoolDirectHint') },
              ...pools.map((pool) => ({
                value: String(pool.id), label: pool.name,
                description: t('proxyPoolEntryCount', { count: pool.entry_count }),
              })),
            ]}
            onChange={changePool}
          />
          {poolLoad.status === 'loading' && <p className="setting-note" role="status">{t('loading')}</p>}
          {pools?.length === 0 && <p className="setting-note">{t('proxyPoolEmpty')}</p>}
          {(poolLoad.status === 'error' || missingPool) && (
            <div className="setting-note" role="alert">
              {poolLoad.status === 'error'
                ? <span>{t('proxyPoolServices')} · {t(poolLoad.message)}</span>
                : <span>{t('proxyPoolBinding')} #{proxyPoolId} · {t('plazaUnavailable')}</span>}
              {' '}<button type="button" className="button text-button" onClick={retryPools}>{t('retry')}</button>
            </div>
          )}
        </div>
      </div>
      <section className="channel-connections">
        {mode === 'unified' && (
          <div className="channel-section-title">
            <h3>{t('unifiedAddresses')}<InfoTip text={t('unifiedChannelHint')} /></h3>
            <div className="key-manager-actions">
              {testButton}
              <button type="button" className="button text-button" onClick={addEndpoint}>
                <Plus size={14} />{t('addEndpoint')}
              </button>
            </div>
          </div>
        )}
        {visibleEndpoints.map((entry, addressIndex) => (
          <div className={mode === 'unified' ? 'unified-endpoint-card' : undefined} key={entry.id}>
            {mode === 'unified' && (
              <div className="unified-endpoint-head">
                <strong>{t('endpointNumber', { number: addressIndex + 1 })}</strong>
                <button
                  type="button"
                  className="icon-button"
                  disabled={endpointDrafts.length === 1}
                  onClick={() => removeEndpoint(entry.id)}
                  aria-label={t('removeEndpoint', { number: addressIndex + 1 })}
                >
                  <X size={15} />
                </button>
              </div>
            )}
            <div className="channel-connection-fields">
              <Field label={t('baseUrl')} type={pluginId ? 'text' : 'url'} value={entry.endpoint}
                onChange={(value) => updateEndpoint(entry.id, value)}
                placeholder={pluginId ? 'plugin://' + pluginId : 'https://api.example.com'}
                hint={needsEndpointEdit(entry) ? t('endpointRequiresEdit') : pluginId ? t('pluginProviderHint') : t('baseUrlHint')} />
              <div className="key-manager">
                <div className="key-manager-heading">
                  {keyLabel}
                  <div className="key-manager-actions">
                    {mode === 'single' && testButton}
                    {mode === 'single' && provider && (
                      <button type="button" className="button text-button" disabled={busy || bindingChanged || (!!pluginId && !selectedPlugin) || !models.length} onClick={probeKeys}>
                        <Activity size={13} />{probing ? t('keyProbing') : t('probeKeys')}
                      </button>
                    )}
                    {addKeyButton(entry.id)}
                  </div>
                </div>
                {renderKeys(entry.id)}
              </div>
            </div>
          </div>
        ))}
        {checks.rows.length > 0 && <div className="key-test-panel">
          <div className={`key-test-panel-head${checks.waiting ? '' : checks.passed ? ' pass' : ' fail'}`}>{!checks.waiting && (checks.passed ? <Check size={14} /> : <X size={14} />)}<strong>{checks.waiting ? t('keyTesting') : checks.passed ? t('keyTestPassed') : t('keyTestFailed')}</strong><small>{t('keyTestResultCount', { count: checks.count })}</small></div>
          {checks.rows.map((key) => {
            const check = key.check
            const address = (endpointDrafts.find((entry) => entry.id === key.endpointId)?.endpoint || '').replace(/\/+$/, '')
            const badge = key.value.trim() ? maskKey(key.value.trim()) : t('apiKeyNumber', { number: keyDrafts.filter((item) => item.endpointId === key.endpointId).findIndex((item) => item.id === key.id) + 1 })
            // A key still waiting for its answer keeps its row under the keys
            // that already landed.
            if (!check) return <div className="key-test-row" key={key.id}>
              <div className="key-test-row-top"><code>{address}</code><span className="key-test-badge">{badge}</span><span className="key-test-status">{t('keyTestPending')}</span></div>
            </div>
            return <div className="key-test-row" key={key.id}>
              <div className="key-test-row-top"><code>{address}</code><span className="key-test-badge">{badge}</span><span className={`key-test-status ${check.ok ? 'pass' : 'fail'}`}>{check.ok ? <Check size={12} /> : <X size={12} />}{check.latency_ms} ms · {check.ok ? t('testPassed') : t('testFailed')}</span></div>
              <p className={`key-test-row-note ${check.ok ? '' : 'error'}`}>{check.ok ? t('keyTestCatalogOk', { count: check.models.length }) : check.error}</p>
            </div>
          })}
        </div>}
        {mode === 'single' && inferences.rows.length > 0 && <div className="key-test-panel">
          <div className={`key-test-panel-head${inferences.waiting ? '' : inferences.passed ? ' pass' : ' fail'}`}>{!inferences.waiting && (inferences.passed ? <Check size={14} /> : <X size={14} />)}<strong>{inferences.waiting ? t('keyProbing') : inferences.passed ? t('keyProbePassed') : t('keyProbeFailed')}</strong><small>{t('keyTestResultCount', { count: inferences.count })}</small></div>
          {inferences.rows.map((key) => {
            const probe = key.probe
            const badge = key.value.trim() ? maskKey(key.value.trim()) : t('apiKeyNumber', { number: firstKeys.findIndex((item) => item.id === key.id) + 1 })
            if (!probe) return <div className="key-test-row" key={key.id}>
              <div className="key-test-row-top"><code>{models[0]}</code><span className="key-test-badge">{badge}</span><span className="key-test-status">{t('keyTestPending')}</span></div>
            </div>
            return <div className="key-test-row" key={key.id}>
              <div className="key-test-row-top"><code>{probe.model}</code><span className="key-test-badge">{badge}</span><span className={`key-test-status ${probe.ok ? 'pass' : 'fail'}`}>{probe.ok ? <Check size={12} /> : <X size={12} />}{probe.latency_ms} ms · {probe.ok ? t('testPassed') : t('testFailed')}</span></div>
              <p className={`key-test-row-note ${probe.ok ? '' : 'error'}`}>{probe.ok ? t('keyProbeOk', { model: probe.model }) : probe.error}</p>
            </div>
          })}
        </div>}
      </section>
      <section className="model-manager">
        <div className="channel-section-title">
          <h3>{t('modelManagement')}<span className="model-count tabular">{models.length}</span></h3>
          <button type="button" className="button text-button" disabled={!models.length} onClick={clearModels}>{t('clear')}</button>
        </div>
        <div className="model-toolbar">
          <input className="field model-id-input" value={modelDraft} onChange={(event) => setModelDraft(event.target.value)} onKeyDown={(event) => { if (event.key === 'Enter') { event.preventDefault(); addModel() } }} placeholder={t('modelIdPlaceholder')} aria-label={t('modelIdPlaceholder')} />
          <button type="button" className="button secondary" disabled={!modelDraft.trim() || busy} onClick={addModel}><Plus size={13} />{t('addModel')}</button>
          <button type="button" className="button secondary" disabled={busy || !canDiscover} onClick={openFetch}><RefreshCw className={fetching ? 'spin' : ''} size={13} />{t('fetchModels')}</button>
          <button type="button" className="button secondary" title={t('keyModelsTitle')} onClick={() => setExpandedScopes([])}><Settings2 size={13} />{t('keyModelScope')}</button>
        </div>
        <div className={`model-chip-list ${models.length ? '' : 'is-empty'}`}>
          {models.map((model) => <span className="model-chip" key={model}><code title={model}>{model}</code><button type="button" onClick={() => setModels((current) => current.filter((item) => item !== model))} aria-label={t('removeModel', { name: model })}><X size={12} /></button></span>)}
          {!models.length && <span>{t('noModelsConfigured')}</span>}
        </div>
        {fetchFailed && models.length > 0 && <small className="setting-note"><AlertCircle size={13} />{t('savedModelsNote')}</small>}
      </section>
      <section className={`provider-advanced-options ${advancedOpen ? 'expanded' : ''}`}>
        <button type="button" className="key-section-toggle" aria-expanded={advancedOpen} onClick={() => setAdvancedOpen(!advancedOpen)}>
          <span>{t('advancedOptions')}</span>
          <ChevronDown size={15} />
        </button>
        {advancedOpen && <div className="provider-advanced-options-content">
          {provider && <section className={`provider-advanced-option ${autoSyncOpen ? 'expanded' : ''}`}>
            <button type="button" className="key-section-toggle" aria-expanded={autoSyncOpen} onClick={() => setAutoSyncOpen(!autoSyncOpen)}>
              <span>{t('providerModelAutoSync')} <InfoTip text={t('providerModelAutoSyncHint')} /></span>
              <ChevronDown size={15} />
            </button>
            {autoSyncOpen && <div className="provider-advanced-option-body">
              <div className="provider-model-sync-copy">
                {/* While a job runs its per-key lines say more than the stored status of the sync before it. */}
                {interrupted && <small className="key-scope-error">{t('providerModelSyncInterrupted')}</small>}
                {syncStatusText && !syncRunning && !interrupted && <small className="key-scope-error">{syncStatusText}</small>}
                {/* Each key reports on its own while the slower ones are still being probed. */}
                {syncRunning && (
                  <ul className="provider-model-sync-progress">
                    {(modelSyncJob?.keys ?? []).map((key) => (
                      <li key={key.index} className={key.state === 'failed' ? 'key-scope-error' : undefined}>
                        {key.state === 'answered'
                          ? t('providerModelSyncKeyAnswered', { number: key.index, count: key.models })
                          : key.state === 'running'
                            ? t('providerModelSyncKeyProbing', { number: key.index })
                            : key.state === 'failed'
                              ? t('providerModelSyncKeyError', { number: key.index, message: key.error })
                              : key.state === 'cancelled'
                                ? t('providerModelSyncKeyCancelled', { number: key.index })
                                : t('providerModelSyncKeyPending', { number: key.index })}
                      </li>
                    ))}
                  </ul>
                )}
              </div>
              <Toggle label={t('providerModelAutoSync')} checked={autoSyncModels} onChange={() => { void toggleAutoSyncModels(!autoSyncModels) }} disabled={locked} />
              {interrupted && (
                <button type="button" className="button secondary" onClick={() => { if (active.current === operation) transition('polling') }}>
                  <RefreshCw size={13} />{t('retry')}
                </button>
              )}
              <button type="button" className="button secondary" disabled={locked} onClick={() => { void requestModelSync('POST') }}>
                <RefreshCw className={syncRunning || operation.kind === 'starting' || operation.kind === 'merging' ? 'spin' : ''} size={13} />{t('providerModelSyncNow')}
              </button>
              {syncRunning && (
                <button type="button" className="button secondary" disabled={operation.kind === 'cancelling'} onClick={() => { void requestModelSync('DELETE') }}>
                  {t('providerModelSyncCancel')}
                </button>
              )}
            </div>}
          </section>}
          <section className={`provider-advanced-option ${monitorOpen ? 'expanded' : ''}`}>
            <button type="button" className="key-section-toggle" aria-expanded={monitorOpen} onClick={() => setMonitorOpen(!monitorOpen)}>
              <span>{t('providerHealthMonitor')} <InfoTip text={t('providerHealthMonitorHint')} /></span>
              <ChevronDown size={15} />
            </button>
            {monitorOpen && <div className="provider-advanced-option-body provider-health-monitor">
              <div className="provider-model-sync-copy">
                {provider?.monitor?.enabled && provider.monitor.status === 'offline' && (
                  <small className="key-scope-error">{provider.monitor.lastError || t('providerHealthOffline')}</small>
                )}
                {provider?.monitor?.enabled && provider.monitor.lastCheckedAt && <small className="field-hint">{t('providerHealthLastCheck', { time: new Date(provider.monitor.lastCheckedAt).toLocaleString() })}</small>}
              </div>
              <Toggle label={t('providerHealthMonitor')} checked={monitorEnabled} onChange={() => setMonitorEnabled(!monitorEnabled)} disabled={busy} />
            </div>}
          </section>
          <section className={`provider-advanced-option provider-rewrite-option ${rewriteOpen ? 'expanded' : ''}`}>
            <RewriteEditor value={rewrite} onChange={setRewrite} open={rewriteOpen} onOpenChange={setRewriteOpen} />
            {!rewriteOpen && rewriteCount(rewrite) > 0 && <small className="rewrite-count tabular provider-rewrite-count">{rewriteCount(rewrite)}</small>}
          </section>
        </div>}
      </section>
      </div>
      <DialogActions
        onClose={closeDialog}
        label={provider ? t('saveProvider') : t('connectProvider')}
        disabled={!canSubmit()}
        leading={provider && onDelete && (
          <button type="button" className="icon-button danger-icon" onClick={onDelete} aria-label={t('removeProvider')} title={t('removeProvider')}>
            <Trash2 size={16} />
          </button>
        )}
      />
    </form>
  </Modal>}
  <Modal open={fetchOpen} onClose={closeFetch} title={t('fetchModels')} description={t('fetchModelsHint')} size="nested-dialog fetch-models-dialog">
    <div className="fetch-models-body">
      <label className="form-field fetch-models-search"><span className="field-label">{t('searchModels')}</span><span className="fetch-search-input"><Search size={14} /><input className="field" value={fetchQuery} onChange={(event) => setFetchQuery(event.target.value)} placeholder={t('searchModels')} aria-label={t('searchModels')} /></span></label>
      {fetching && <div className="fetch-models-loading"><RefreshCw className="spin" size={14} />{t('fetchingModels')}</div>}
      {/* Catalogs appear as their keys answer; picking stays closed until every key did. */}
      {showUnion && <section className="fetch-models-section">
        <div className="fetch-models-section-head"><strong>{t('allModels')}</strong><small>{t('modelsCount', { count: fetchUnion.length })}</small>{!!visibleUnion.length && <button type="button" className="button text-button" disabled={fetching} onClick={() => setSelectedModels(visibleUnion.every((model) => selectedModels.includes(model)) ? selectedModels.filter((model) => !visibleUnion.includes(model)) : [...new Set([...selectedModels, ...visibleUnion])])}>{visibleUnion.every((model) => selectedModels.includes(model)) ? t('clearSelection') : t('selectAll')}</button>}</div>
        <div className="fetch-models-list">
          {visibleUnion.map((model) => <label className={`fetch-model-item ${selectedModels.includes(model) ? 'selected' : ''}`} key={model}><input type="checkbox" checked={selectedModels.includes(model)} disabled={fetching} onChange={() => toggleSelected(model)} /><code>{model}</code>{models.includes(model) && <small>{t('alreadyConfigured')}</small>}</label>)}
          {showEmptyUnion && <span className="fetch-models-empty">{fetchUnion.length ? t('noMatchingModels') : t('noModelsDetected')}</span>}
        </div>
        {fetchFailed && models.length > 0 && <p className="setting-note fetch-saved-note"><AlertCircle size={13} />{t('savedModelsNote')}</p>}
      </section>}
      {firstKeys.map((key, index) => {
        const result = fetchResults.find((item) => item.keyId === key.id)
        if (!result && !fetching) return null
        const { visible, showEmpty } = searchCatalog(result?.models || [], fetchQuery, fetching)
        return <section className="fetch-models-section" key={key.id}>
          <div className="fetch-models-section-head"><strong>{t('apiKeyNumber', { number: index + 1 })}</strong><small>{key.value.trim() ? maskKey(key.value.trim()) : t('notStored')}</small></div>
          {result?.error && <p className="key-scope-error">{result.error}</p>}
          <div className="fetch-models-list">
            {visible.map((model) => <label className={`fetch-model-item ${selectedModels.includes(model) ? 'selected' : ''}`} key={model}><input type="checkbox" checked={selectedModels.includes(model)} disabled={fetching} onChange={() => toggleSelected(model)} /><code>{model}</code></label>)}
            {!result && <span className="fetch-models-empty">{t('fetchingModels')}</span>}
            {showEmpty && result && !result.error && <span className="fetch-models-empty">{result.models?.length ? t('noMatchingModels') : t('keyTestNoModels')}</span>}
          </div>
        </section>
      })}
    </div>
    <div className="dialog-actions"><button type="button" className="button secondary" onClick={closeFetch}>{t('cancel')}</button><button type="button" className="button primary" disabled={!selectedModels.length || fetching} onClick={applyFetch}>{t('addSelected', { count: selectedModels.length })}</button></div>
  </Modal>
  <Modal open={modelSettingsOpen} onClose={closeModelSettings} title={t('keyModelsTitle')} description={t('keyModelsSubtitle')} size="nested-dialog model-settings-dialog">
    <div className="model-settings-body">
      <div className="key-scope-sections">{visibleKeys.map((key) => {
        const addressIndex = endpointDrafts.findIndex((entry) => entry.id === key.endpointId)
        const index = keyDrafts.filter((item) => item.endpointId === key.endpointId).findIndex((item) => item.id === key.id)
        const detecting = runs.some((run) => run.kind === key.id)
        return <section className="key-scope-section" key={key.id}>
        <div className="key-scope-section-head"><strong>{mode === 'unified' ? `${t('endpointNumber', { number: addressIndex + 1 })} · ${t('apiKeyNumber', { number: index + 1 })}` : t('apiKeyNumber', { number: index + 1 })}</strong></div>
        {key.scopeError && <small className="key-scope-error">{key.scopeError}</small>}
        {key.models === null && !expandedScopes?.includes(key.id)
          ? <div className="key-scope-all-row">
            <small className="field-hint">{key.configured && !key.value.trim() ? t('keyScopeStored') : t('keyScopeAll')}</small>
            {!!models.length && <button type="button" className="button text-button" disabled={detecting} onClick={() => limitKeyModels(key)}>{t('keyScopeLimit')}</button>}
          </div>
          : <>
            <div className="key-scope-chips">
              {models.map((model) => <label className={`key-scope-chip ${key.models?.includes(model) ? 'selected' : ''}`} key={model}><input type="checkbox" checked={key.models?.includes(model) || false} onChange={() => toggleKeyModel(key.id, model)} /><code>{model}</code></label>)}
              <button type="button" className="button text-button" onClick={() => clearKeyScope(key.id)}>{t('keyScopeAll')}</button>
              <button type="button" className="button text-button" disabled={!canDiscover || detecting} onClick={() => detectKeyScope(key)}><RefreshCw className={detecting ? 'spin' : ''} size={12} />{t('detectKeyModels')}</button>
            </div>
            {detecting && <small className="field-hint">{t('keyScopeDetecting')}</small>}
            {!models.length && <small className="field-hint">{t('noModelsConfigured')}</small>}
          </>}
      </section>})}</div>
    </div>
    <div className="dialog-actions"><button type="button" className="button primary" onClick={closeModelSettings}>{t('done')}</button></div>
  </Modal>
  {groupOpen && <ChannelGroupsDialog
    onClose={() => setGroupOpen(false)}
    onCreated={(id) => { setGroup(id); setGroupOpen(false) }}
    onDeleted={(id) => { if (group === id) setGroup('official') }}
  />}
  </>
}

export function CopyButton({ value, onCopy }: { value: string; onCopy: () => void }) {
  const t = useTranslation()
  const [copied, setCopied] = useState(false)
  const copy = async () => {
    await copyText(value)
    setCopied(true); onCopy(); setTimeout(() => setCopied(false), 1800)
  }
  return <button className="icon-button" onClick={copy} aria-label={t('copyClipboard')}>{copied ? <Check size={15} /> : <Copy size={15} />}</button>
}
