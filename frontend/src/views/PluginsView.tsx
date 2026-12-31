import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import {
  Blocks,
  Download,
  PackagePlus,
  Search,
  Settings2,
  Trash2,
  Upload,
  X,
} from 'lucide-react'
import { useWorkspace, useTranslation, type Plugin } from '../workspace'
import type { TranslationKey } from '../i18n'
import { ApiError, api, mapPluginPreview, type ApiPluginPreview } from '../api'
import { pluginConfigRequest, type ConfigSchema } from '../plugin-config'
import { installFailureKind, nextInstallPoll, type InstallJob } from '../plugin-install'
import { createTaskStatusReader } from '../task-status'
import { pluginRpcPath } from '../plugin-rpc'
import { createPluginEditors, type PluginEditor } from '../plugin-editor'
import { DialogActions, Field, Modal, SectionHeading, StatusText, Toggle } from '../components/UI'

// How long to wait before reading the install job again.
const INSTALL_POLL_MS = 1500

const installPhaseKeys: Record<string, TranslationKey> = {
  validating: 'pluginInstallPhaseValidating',
  migrating: 'pluginInstallPhaseMigrating',
  storing: 'pluginInstallPhaseStoring',
  reloading: 'pluginInstallPhaseReloading',
}

/**
 * Reads an install job from the gateway's answer. An older gateway installs
 * synchronously and answers `{id, version}` without a phase: that is `null`,
 * and the plugin is already installed.
 */
function parseInstallJob(raw: unknown): InstallJob | null {
  if (raw === null || typeof raw !== 'object') return null
  const job = raw as Record<string, unknown>
  if (typeof job.phase !== 'string' || !job.phase) return null
  return {
    pluginId: typeof job.plugin_id === 'string' ? job.plugin_id : '',
    startedAt: typeof job.started_at === 'string' ? job.started_at : '',
    phase: job.phase,
    version: typeof job.version === 'string' ? job.version : '',
    fromVersion: typeof job.from_version === 'string' ? job.from_version : '',
    committed: typeof job.committed === 'boolean' ? job.committed : undefined,
    failedPhase: typeof job.failed_phase === 'string' ? job.failed_phase : '',
    error: typeof job.error === 'string' ? job.error : '',
  }
}

async function followInstall(first: InstallJob, signal: AbortSignal, showPhase: (phase: TranslationKey) => void) {
  // Keep polling the original plugin even when another installation starts.
  const path = first.pluginId
    ? `/api/v1/plugins/install?plugin_id=${encodeURIComponent(first.pluginId)}`
    : '/api/v1/plugins/install'
  const read = createTaskStatusReader(signal, INSTALL_POLL_MS, request =>
    api<unknown>(path, { cache: 'no-store', signal: request }),
  )
  let job = first
  let emptyPolls = 0
  while (job.phase !== 'done' && job.phase !== 'failed') {
    showPhase(installPhaseKeys[job.phase] ?? 'installing')
    const snapshot = await read()
    if (!snapshot || signal.aborted) return null
    const poll = nextInstallPoll(job, parseInstallJob(snapshot.value), emptyPolls)
    if (!poll) return null
    job = poll.job
    emptyPolls = poll.emptyPolls
  }
  return job
}

function ConfigEditor({ editor, onClose }: { editor: PluginEditor; onClose: () => void }) {
  const { plugin } = editor
  const { notify, run } = useWorkspace()
  const t = useTranslation()
  const schema = plugin.configSchema as ConfigSchema
  const properties = schema.properties || {}
  const [draft, setDraft] = useState<Record<string, string>>(() => {
    const initial: Record<string, string> = {}
    for (const key of Object.keys(properties)) {
      const value = plugin.config[key]
      initial[key] =
        value === undefined || value === null
          ? ''
          : typeof value === 'object'
            ? JSON.stringify(value)
            : String(value)
    }
    return initial
  })
  const [saving, setSaving] = useState(false)

  const save = async () => {
    const outcome = pluginConfigRequest(plugin.config, properties, draft)
    if (!outcome) return
    if ('issue' in outcome) {
      notify(outcome.issue === 'pluginConfigIntegerInvalid' ? t(outcome.issue, { field: outcome.field }) : t(outcome.issue))
      return
    }
    setSaving(true)
    try {
      await run(() =>
        api(`/api/v1/plugins/${plugin.id}/config`, {
          method: 'PUT',
          body: JSON.stringify(outcome.request),
        }), ['plugins'], editor.isCurrent,
      )
      if (!editor.isCurrent()) return
      notify(t('pluginConfigSaved'))
      onClose()
    } catch (cause) {
      if (!editor.isCurrent()) return
      notify(cause instanceof Error ? cause.message : String(cause))
      setSaving(false)
    }
  }

  const keys = Object.keys(properties)
  return (
    <form
      onSubmit={(event) => {
        event.preventDefault()
        void save()
      }}
    >
      {keys.length === 0 && <p className="plugin-config-empty">{t('pluginNoConfig')}</p>}
      {keys.map((key) => (
        <Field
          key={key}
          label={key}
          value={draft[key] || ''}
          onChange={(value) => setDraft((current) => ({ ...current, [key]: value }))}
          placeholder={properties[key].default === undefined ? '' : String(properties[key].default)}
          hint={properties[key].description}
        />
      ))}
      <DialogActions onClose={onClose} label={t('saveChanges')} disabled={saving || keys.length === 0} />
    </form>
  )
}

function PluginUi({ plugin, onClose }: { plugin: Plugin; onClose: () => void }) {
  const { notify } = useWorkspace()
  const t = useTranslation()
  const frame = useRef<HTMLIFrameElement>(null)
  const [document_, setDocument] = useState('')
  const session = useRef('')

  useEffect(() => {
    let cancelled = false
    api<{ session: string; document: string }>(`/api/v1/plugins/${plugin.id}/ui-bundle`)
      .then((response) => {
        if (!cancelled) {
          session.current = response.session
          setDocument(response.document)
        }
      })
      .catch((cause) => {
        if (!cancelled) notify(cause instanceof Error ? cause.message : String(cause))
      })
    return () => {
      cancelled = true
    }
  }, [plugin.id, notify])

  useEffect(() => {
    const handler = async (event: MessageEvent) => {
      const source = event.source
      if (!frame.current || source !== frame.current.contentWindow) return
      if (event.origin !== 'null') return
      const data = event.data as {
        session?: string
        id?: string
        method?: string
        params?: unknown
      }
      if (
        !data ||
        data.session !== session.current ||
        typeof data.id !== 'string' ||
        typeof data.method !== 'string'
      ) {
        return
      }
      const reply = (result: unknown, error?: string) => {
        frame.current?.contentWindow?.postMessage(
          { session: session.current, id: data.id, result, error },
          '*',
        )
      }
      try {
        const result = await api(
          pluginRpcPath(plugin.id, data.method),
          { method: 'POST', body: JSON.stringify(data.params ?? {}) },
        )
        reply(result)
      } catch (cause) {
        reply(null, cause instanceof Error ? cause.message : String(cause))
      }
    }
    window.addEventListener('message', handler)
    return () => window.removeEventListener('message', handler)
  }, [plugin.id])

  return (
    <div className="plugin-ui-frame">
      {document_ ? (
        <iframe
          ref={frame}
          title={plugin.uiTitle || plugin.name}
          sandbox="allow-scripts"
          srcDoc={document_}
          className="plugin-iframe"
        />
      ) : (
        <p className="plugin-config-empty">{t('pluginUiLoading')}</p>
      )}
      <DialogActions onClose={onClose} label={t('closeDialog')} />
    </div>
  )
}

type Preview = ReturnType<typeof mapPluginPreview>
type Review =
  | { action: 'install'; file: File; preview?: Preview & { current?: Plugin } }
  | { action: 'enable'; plugin: Plugin }

function reviewQuery(plugin: Pick<Plugin, 'version' | 'sha256'>, current?: Plugin) {
  const query = new URLSearchParams({ reviewed_version: plugin.version, reviewed_sha256: plugin.sha256 })
  if (current) {
    query.set('reviewed_installed_sha256', current.sha256)
    query.set('reviewed_installed_enabled', String(current.enabled))
  }
  return query.toString()
}

export function PluginsView() {
  const { plugins, notify, refresh, run, session } = useWorkspace()
  const canManage = session?.role === 'admin' && session.can_edit
  const t = useTranslation()
  const [query, setQuery] = useState('')
  const [installOpen, setInstallOpen] = useState(false)
  const [review, setReview] = useState<Review | null>(null)
  const activeReview = useRef<Review | null>(null)
  const changeReview = useCallback((next: Review | null) => {
    activeReview.current = next
    setReview(next)
  }, [])
  const selection = review?.action === 'install' ? review : null
  const preview = selection?.preview
  const current = preview?.current
  const enableTarget = review?.action === 'enable' ? review.plugin : null
  const enableChanged = enableTarget && !plugins.some(plugin => plugin.id === enableTarget.id &&
    !plugin.enabled && plugin.version === enableTarget.version && plugin.sha256 === enableTarget.sha256)
  const canEnable = !!enableTarget?.httpOrigins && !!enableTarget.sha256 && !enableChanged
  const toggling = useRef(false)
  const [installing, setInstalling] = useState(false)
  // The running install's phase, shown as the button's label and status line.
  const [installPhase, setInstallPhase] = useState<TranslationKey | ''>('')
  const [installFailure, setInstallFailure] = useState('')
  const [configEditors] = useState(createPluginEditors)
  const [configTarget, setConfigTarget] = useState<PluginEditor | null>(null)
  const closeConfig = () => {
    configEditors.close()
    setConfigTarget(null)
  }
  const [uiTarget, setUiTarget] = useState<Plugin | null>(null)
  const [uninstallTarget, setUninstallTarget] = useState<Plugin | null>(null)
  const [busyId, setBusyId] = useState('')
  const fileInput = useRef<HTMLInputElement>(null)
  const installation = useRef<AbortController | null>(null)
  useEffect(() => () => configEditors.close(), [configEditors])
  useLayoutEffect(() => {
    if (!canManage) setInstalling(false)
    return () => {
      installation.current?.abort()
      installation.current = null
    }
  }, [canManage])

  useEffect(() => {
    if (canManage) return
    changeReview(null)
    setInstallOpen(false)
    setInstallFailure('')
  }, [canManage, changeReview])

  // A list refresh must not silently change what the open dialog authorizes.
  useEffect(() => {
    if (!selection || !preview || installing || activeReview.current !== selection) return
    const latest = plugins.find(plugin => plugin.id === preview.id)
    if (latest?.sha256 === current?.sha256 && latest?.enabled === current?.enabled) return
    changeReview({ action: 'install', file: selection.file })
    setInstallFailure(t('pluginReviewChanged'))
  }, [selection, preview, current, installing, plugins, changeReview, t])

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase()
    return plugins.filter(
      (plugin) =>
        !needle ||
        plugin.name.toLowerCase().includes(needle) ||
        plugin.id.toLowerCase().includes(needle) ||
        plugin.description.toLowerCase().includes(needle),
    )
  }, [plugins, query])

  const closeInstall = () => {
    changeReview(null)
    setInstallFailure('')
    setInstallOpen(false)
  }
  const install = useCallback(async () => {
    if (!canManage || !installOpen || activeReview.current !== selection) return
    if (!selection) {
      notify(t('pluginChoosePackage'))
      return
    }
    if (!canManage || installation.current) return
    const request = new AbortController()
    installation.current = request
    setInstalling(true)
    setInstallPhase('')
    setInstallFailure('')
    const requireNewPreview = async (message: string) => {
      if (activeReview.current !== selection) return
      changeReview({ action: 'install', file: selection.file })
      setInstallFailure(message)
      await refresh(undefined, ['plugins'], { background: true }).catch(cause =>
        notify(cause instanceof Error ? cause.message : String(cause)))
    }
    try {
      const form = new FormData()
      form.append('package', selection.file)
      if (!preview) {
        // A distinct read-only endpoint prevents an older gateway from installing on preview.
        const raw = await api<ApiPluginPreview>('/api/v1/plugins/install/preview', { method: 'POST', body: form })
        if (request.signal.aborted || activeReview.current !== selection) return
        const next = mapPluginPreview(raw)
        const installed = plugins.find(plugin => plugin.id === next.id)
        if (![next.id, next.name, next.version, next.sha256].every(value => typeof value === 'string' && value) ||
            (installed && (!installed.sha256 || typeof installed.enabled !== 'boolean')) ||
            !next.httpOrigins || !Array.isArray(next.permissions) || !next.permissions.every(value => typeof value === 'string')) {
          setInstallFailure(t('pluginPreviewFailed'))
          return
        }
        changeReview({ ...selection, preview: { ...next, current: installed } })
        return
      }
      const first = parseInstallJob(await api<unknown>(`/api/v1/plugins/install?${reviewQuery(preview, current)}`, { method: 'POST', body: form }))
      if (request.signal.aborted) return
      // The gateway validates, migrates, stores and reloads the plugin as a
      // job; follow it to its end, resuming the same job after an interrupted status read.
      const job = first ? await followInstall(first, request.signal, setInstallPhase) : null
      if (request.signal.aborted) return
      if (first && !job) {
        // Losing the job says nothing about whether installation succeeded.
        notify(t('pluginInstallStatusUnknown'))
        void refresh(undefined, ['plugins'], { background: true }).catch(() => {})
        return
      }
      if (job?.phase === 'failed') {
        const kind = installFailureKind(job)
        const failed = t('pluginInstallFailed', { message: job.error })
        if (kind === 'reload') {
          setInstallFailure(t('pluginInstallReloadFailed', { version: job.version ?? '', message: job.error }))
        } else if (kind === 'unknown') {
          setInstallFailure(`${failed} ${t('pluginInstallStatusUnknown')}`)
        } else if (kind === 'unchanged' && current) {
          await requireNewPreview(`${failed} ${t('pluginInstallPreviousKept')}`)
        } else {
          setInstallFailure(kind === 'unchanged' ? `${failed} ${t('pluginInstallPreviousKept')}` : failed)
        }
        if (kind === 'reload' || kind === 'unknown') await refresh(undefined, ['plugins'])
        return
      }
      let message: TranslationKey = current ? 'pluginUpgraded' : 'pluginInstalled'
      try {
        await refresh(undefined, ['plugins'], { background: true })
      } catch {
        message = 'pluginInstalledRefreshFailed'
      }
      if (request.signal.aborted) return
      notify(t(message))
      setInstallOpen(false)
      changeReview(null)
    } catch (cause) {
      if (request.signal.aborted) return
      if (!preview) {
        if (activeReview.current === selection) setInstallFailure(t('pluginPreviewFailed'))
        return
      }
      if (cause instanceof ApiError && cause.code === 'plugin_review_changed') {
        await requireNewPreview(t('pluginReviewChanged'))
        return
      }
      // The gateway installs one version of a plugin at a time and refuses
      // a second package of it while the first is still running.
      notify(
        cause instanceof ApiError && cause.code === 'plugin_install_busy'
          ? t('pluginInstallBusy')
          : cause instanceof Error
            ? cause.message
            : String(cause),
      )
    } finally {
      if (installation.current === request) {
        installation.current = null
        setInstalling(false)
      }
    }
  }, [canManage, installOpen, selection, preview, current, plugins, changeReview, notify, refresh, t])

  const toggle = useCallback(
    async (plugin: Plugin) => {
      if (!canManage || toggling.current) return
      if (!plugin.enabled && (activeReview.current !== review || plugin !== enableTarget || !canEnable)) return
      toggling.current = true
      setBusyId(plugin.id)
      try {
        const query = plugin.enabled ? '' : `?${reviewQuery(plugin)}`
        await run(() =>
          api(`/api/v1/plugins/${plugin.id}/enabled${query}`, {
            method: 'POST',
            body: JSON.stringify({ enabled: !plugin.enabled }),
          }), ['plugins'],
        )
        changeReview(null)
        notify(plugin.enabled ? t('pluginDisabled') : t('pluginEnabled'))
      } catch (cause) {
        if (cause instanceof ApiError && cause.code === 'plugin_review_changed') {
          changeReview(null)
          notify(t('pluginReviewChanged'))
        } else notify(cause instanceof Error ? cause.message : String(cause))
      } finally {
        toggling.current = false
        setBusyId('')
      }
    },
    [canManage, review, enableTarget, canEnable, changeReview, notify, run, t],
  )

  const uninstall = useCallback(async () => {
    if (!uninstallTarget) return
    setBusyId(uninstallTarget.id)
    try {
      await run(() => api(`/api/v1/plugins/${uninstallTarget.id}`, { method: 'DELETE' }), ['plugins'])
      notify(t('pluginUninstalled'))
      setUninstallTarget(null)
    } catch (cause) {
      notify(cause instanceof Error ? cause.message : String(cause))
    } finally {
      setBusyId('')
    }
  }, [uninstallTarget, notify, run, t])

  const closeEnable = () => { if (!toggling.current) changeReview(null) }
  const origins = ({ permissions, httpOrigins, httpOriginsInvalid }: Plugin | Preview) => (
    <div className="plugin-permissions">
      <strong>{t('pluginHttpOrigins')}</strong>
      {httpOrigins?.map(origin => <div key={origin} className="mono">{origin}</div>)}
      {!httpOrigins && <div>{t('pluginOriginsUnknown')}</div>}
      {httpOrigins?.length === 0 && !httpOriginsInvalid && <div>{t('pluginOriginsEmpty')}</div>}
      {httpOriginsInvalid && <div className="plugin-danger">{t('pluginOriginsInvalid')}</div>}
      {!permissions.includes('http') && <div>{t('pluginOriginsInactive')}</div>}
    </div>
  )
  const reviewDetails = (plugin: Plugin | Preview) => (
    <div className="plugin-package-hint">
      <strong>{plugin.name} · {plugin.id} · v{plugin.version}</strong>
      {plugin.permissions.length > 0 && <div>{t('permissions')} · {plugin.permissions.join(' · ')}</div>}
      {origins(plugin)}
    </div>
  )
  const installLabel = preview ? t(current ? 'pluginConfirmUpgrade' : 'installLocally') : t('pluginPreview')

  return (
    <>
      <SectionHeading
        eyebrow={t('plugins')}
        title={t('plugins')}
        description={t('pluginsSubtitle')}
        action={
          <button
            type="button"
            className="button primary"
            disabled={!canManage || installing || !!busyId}
            onClick={() => setInstallOpen(true)}
          >
            <PackagePlus size={16} />
            {t('installPlugin')}
          </button>
        }
      />

      {plugins.length > 0 && (
        <div className="plugin-toolbar glass-panel">
          <label className="search-field">
            <Search size={15} />
            <input
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder={t('findPlugin')}
              aria-label={t('findPlugin')}
            />
          </label>
          <span className="plugin-count tabular">
            {t('pluginCount').replace('{count}', String(plugins.length))}
          </span>
        </div>
      )}

      {visible.length === 0 ? (
        <div className="plugin-banner glass-panel">
          <div className="plugin-banner-icon">
            <Blocks size={24} />
          </div>
          <div>
            <h3>{plugins.length === 0 ? t('pluginEmptyTitle') : t('nothingHere')}</h3>
            <p>{plugins.length === 0 ? t('pluginEmptySubtitle') : t('pluginNoMatch')}</p>
          </div>
        </div>
      ) : (
        <div className="plugin-grid">
          {visible.map((plugin) => (
            <article
              key={plugin.id}
              className={`plugin-card glass-panel ${plugin.enabled ? '' : 'plugin-card-disabled'}`}
            >
              <header className="plugin-card-head">
                <div className="plugin-card-icon">
                  <Blocks size={19} />
                </div>
                <div className="plugin-card-title">
                  <h3>{plugin.name}</h3>
                  <span className="plugin-version mono">v{plugin.version}</span>
                </div>
                <StatusText tone={plugin.enabled ? 'positive' : 'neutral'}>
                  {plugin.enabled ? t('enabled') : t('disabled')}
                </StatusText>
              </header>

              <p className="plugin-card-desc">
                {plugin.description || t('pluginNoDescription')}
              </p>

              {plugin.permissions.length > 0 && (
                <div className="plugin-permissions mono">
                  {plugin.permissions.join(' · ')}
                </div>
              )}

              {session?.role === 'admin' && origins(plugin)}

              <footer className="plugin-card-actions">
                <Toggle
                  disabled={!canManage || !!busyId || installing}
                  checked={plugin.enabled}
                  onChange={() => {
                    if (!canManage || busyId || installing) return
                    if (plugin.enabled) void toggle(plugin)
                    else changeReview({ action: 'enable', plugin })
                  }}
                  label={plugin.enabled ? t('disablePlugin') : t('enablePlugin')}
                />
                <div className="plugin-card-buttons">
                  <button
                    type="button"
                    className="button text-button"
                    title={t('pluginConfigure')}
                    disabled={!canManage}
                    onClick={() => setConfigTarget(configEditors.open(plugin))}
                  >
                    <Settings2 size={15} />
                    <span>{t('pluginConfigure')}</span>
                  </button>
                  {plugin.hasUi && (
                    <button
                      type="button"
                      className="button text-button"
                      title={t('pluginOpenUi')}
                      disabled={!canManage}
                      onClick={() => setUiTarget(plugin)}
                    >
                      <Upload size={15} />
                      <span>{t('pluginOpenUi')}</span>
                    </button>
                  )}
                  <button
                    type="button"
                    className="button text-button plugin-danger"
                    title={t('uninstall')}
                    disabled={!canManage || busyId === plugin.id}
                    onClick={() => setUninstallTarget(plugin)}
                  >
                    <Trash2 size={15} />
                    <span>{t('uninstall')}</span>
                  </button>
                </div>
              </footer>
            </article>
          ))}
        </div>
      )}

      <Modal
        open={canManage && !!enableTarget}
        onClose={closeEnable}
        title={t('enablePlugin')}
        description={t('pluginReviewEnable')}
      >
        {enableTarget && (
          <form onSubmit={(event) => { event.preventDefault(); void toggle(enableTarget) }}>
            {reviewDetails(enableTarget)}
            {enableChanged && <p role="alert" className="setting-note database-error">{t('pluginReviewChanged')}</p>}
            <DialogActions
              onClose={closeEnable}
              label={busyId ? t('loading') : t('enablePlugin')}
              disabled={!!busyId || !canEnable}
            />
          </form>
        )}
      </Modal>

      <Modal
        open={canManage && installOpen}
        onClose={closeInstall}
        title={t('installPlugin')}
        description={t('installDescription')}
      >
        <form
          onSubmit={(event) => {
            event.preventDefault()
            void install()
          }}
        >
          <input
            ref={fileInput}
            type="file"
            accept=".zip"
            className="plugin-file-input"
            disabled={installing}
            onChange={(event) => {
              const file = event.target.files?.[0]
              changeReview(file ? { action: 'install', file } : null)
              setInstallFailure('')
            }}
          />
          <button
            type="button"
            className="button secondary plugin-choose"
            disabled={installing}
            onClick={() => fileInput.current?.click()}
          >
            <Download size={15} />
            {selection ? selection.file.name : t('choosePackage')}
          </button>
          {!preview && <p className="plugin-package-hint">{t('pluginPackageHint')}</p>}
          {current && <><strong>{t('pluginCurrentVersion')}</strong>{reviewDetails(current)}</>}
          {preview && <><strong>{t('pluginPackage')}</strong>{reviewDetails(preview)}</>}
          {current?.enabled && <p className="setting-note plugin-danger">{t('pluginUpgradeEnabled')}</p>}
          {installing && installPhase && (
            <p className="plugin-package-hint" role="status" aria-live="polite">
              {t(installPhase)}
            </p>
          )}
          {installFailure && <p className="setting-note database-error" role="alert">{installFailure}</p>}
          <DialogActions
            onClose={closeInstall}
            label={installing ? t(installPhase || (preview ? 'installing' : 'loading')) : installLabel}
            disabled={installing || !selection}
          />
        </form>
      </Modal>

      <Modal
        open={canManage && configTarget !== null}
        onClose={closeConfig}
        title={configTarget ? `${t('pluginConfigure')} · ${configTarget.plugin.name}` : ''}
        description={t('pluginConfigDescription')}
      >
        {configTarget && (
          <ConfigEditor key={configTarget.id} editor={configTarget} onClose={closeConfig} />
        )}
      </Modal>

      <Modal
        open={canManage && uiTarget !== null}
        onClose={() => setUiTarget(null)}
        title={uiTarget ? uiTarget.uiTitle || uiTarget.name : ''}
        size="route-dialog"
      >
        {uiTarget && <PluginUi plugin={uiTarget} onClose={() => setUiTarget(null)} />}
      </Modal>

      <Modal
        open={canManage && uninstallTarget !== null}
        onClose={() => setUninstallTarget(null)}
        title={t('uninstallPlugin')}
        description={
          uninstallTarget ? `${uninstallTarget.name} · ${t('uninstallDescription')}` : ''
        }
      >
        <form
          onSubmit={(event) => {
            event.preventDefault()
            void uninstall()
          }}
        >
          <DialogActions
            onClose={() => setUninstallTarget(null)}
            label={t('uninstall')}
            disabled={busyId !== ''}
            leading={<X size={15} />}
            danger
          />
        </form>
      </Modal>
    </>
  )
}
