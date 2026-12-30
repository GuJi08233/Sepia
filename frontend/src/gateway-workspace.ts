import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { ApiError, api, type ApiSharedTheme } from './api'
import { readCache } from './read-cache.ts'
import { LiveRefreshCoalescer, parseLiveEvent, type LiveRefreshDomains } from './live-refresh'
import { KEY_PANEL_PATH, clearStoredKey, handleKeyRestoreError, keyPanelRequest, readStoredKey, storeKey, type KeyPanelData, type KeyRestoreNotice } from './key-login'
import { defaultSettings, pickInterfacePreferences, readBrowserSettings, showingSharedTheme, type SharedTheme } from './settings'
import type { SiteRole } from './site'
import { applyTheme } from './theme'
import { syncDisplayPrefs } from './display-format.ts'
import { localeOf } from './translation'
import type { Settings } from './workspace'
import type { RouteRule } from './workspace'
import { routeInput } from './api'
import { RouteUpdateQueue } from './route-persist'
import { useWorkspaceToast } from './components/WorkspaceToast'
import {
  emptyAnalytics,
  readGatewayResource,
  readWorkspaceBatch,
  workspaceFailure,
  workspaceDomains,
  completeWorkspaceMutation,
  WorkspaceRefreshQueue,
  type WorkspaceData,
  type WorkspaceDomain,
} from './workspace-data'

export type ConnectionState = 'loading' | 'ready' | 'login' | 'error'
export type GatewayStatus = { session: boolean; initialized: boolean }
export type UserRole = 'admin' | 'editor' | 'viewer'
/** `site_role` is the gateway's primary/replica role (`replication.rs`). */
export type ConsoleSession = { username: string; role: UserRole; can_edit: boolean; site_role: SiteRole }

export function readSettings(): Settings {
  try {
    return readBrowserSettings(localStorage.getItem('sepia.workspace.v1'))
  } catch {
    return defaultSettings
  }
}

function initialWorkspace(): WorkspaceData {
  return {
    providers: [],
    routes: [],
    requests: [],
    analytics: emptyAnalytics,
    analyticsPeriod: '',
    clientKeys: [],
    channelGroups: [],
    modelGroups: [],
    plugins: [],
    version: '',
    settings: readSettings(),
  }
}

export function useGatewayWorkspace(): GatewayWorkspace {
  const { notify } = useWorkspaceToast()
  const [status, setStatus] = useState<ConnectionState>('loading')
  const [initialization, setInitialization] = useState<boolean | null>(null)
  const [error, setError] = useState('')
  // Retire old role callbacks synchronously, even when React batches a logout
  // and a same-name login. Keep the captured epoch paired with its session.
  const sequence = useRef(0)
  const unverifiedCheck = useRef<AbortController | null>(null)
  const authEpoch = useRef(0)
  const mounted = useRef(false)
  const activeRead = useRef<AbortController | null>(null)
  const liveRef = useRef<LiveRefreshCoalescer | null>(null)
  const retireReads = useCallback((options: { liveError?: unknown; recheck?: boolean } = {}) => {
    const current = ++sequence.current
    unverifiedCheck.current?.abort()
    unverifiedCheck.current = null
    if (options.recheck) liveRef.current?.pauseForRecheck()
    else liveRef.current?.cancel(options.liveError)
    activeRead.current?.abort()
    activeRead.current = null
    return current
  }, [])
  useLayoutEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false
      retireReads()
    }
  }, [retireReads])
  const authUsername = useRef<string>()
  const [{ session, epoch: capturedEpoch }, setAuth] = useState<{ session: ConsoleSession | null; epoch: number }>({
    session: null, epoch: 0,
  })
  const committedStatus = useRef<GatewayStatus>({ session: false, initialized: false })
  useLayoutEffect(() => {
    committedStatus.current = { session: session !== null, initialized: initialization === true }
  }, [session, initialization])
  const loginScope = useMemo(() => ({ active: false }), [capturedEpoch])
  useLayoutEffect(() => {
    loginScope.active = true
    return () => { loginScope.active = false }
  }, [loginScope])
  const [keySession, setKeySession] = useState<KeyPanelData | null>(null)
  const [keyRestoreNotice, setKeyRestoreNotice] = useState<KeyRestoreNotice | null>(null)
  const [data, setData] = useState<WorkspaceData>(initialWorkspace)
  const dataRef = useRef(data)
  const publish = useCallback((next: WorkspaceData) => {
    dataRef.current = next
    setData(next)
  }, [])
  const refreshQueue = useRef(new WorkspaceRefreshQueue())
  const routeQueueRef = useRef<RouteUpdateQueue | null>(null)
  // Bumped only when a refresh touches the providers domain, so panels that
  // load their own provider-adjacent admin endpoints (e.g. proxy pools) reload
  // on relevant SSE pushes — NOT on every requests/analytics commit, which
  // would refetch them after every single inference request under load.
  const [providersRevision, setProvidersRevision] = useState(0)
  const periodRef = useRef('30 days')
  const periodRevision = useRef(0)
  const hasSnapshot = useRef(false)
  const captureSession = useCallback((next: ConsoleSession | null, request = sequence.current, checkFailed = false) => {
    if (request === sequence.current) {
      if (!next || next.username !== authUsername.current) {
        ++authEpoch.current
        liveRef.current?.cancel()
        activeRead.current?.abort()
        // Public status may fail before or after this invalidation.
        if (authUsername.current !== undefined) setAuth({ session: null, epoch: authEpoch.current })
        if (hasSnapshot.current) {
          publish(initialWorkspace())
          if (!checkFailed) setStatus('loading')
        }
        hasSnapshot.current = false
        periodRef.current = '30 days'
      }
      authUsername.current = next?.username
    }
    return { session: next, epoch: authEpoch.current }
  }, [publish])

  const refreshInternal = useCallback((
    period: string | undefined,
    domains: readonly WorkspaceDomain[],
    background: boolean,
    source: 'direct' | 'live' | 'recheck',
    routeReadGeneration?: number,
  ) => {
    const fromLive = source === 'live'
    const current = sequence.current
    const epoch = authEpoch.current
    const issuedPeriod = periodRevision.current
    if (!fromLive) liveRef.current?.supersede(domains)
    const valid = () => mounted.current && current === sequence.current && epoch === authEpoch.current
    return refreshQueue.current.run(async () => {
      if (!valid() || authUsername.current === undefined) return
      const batch = new AbortController()
      activeRead.current = batch
      const full = workspaceDomains.every(domain => domains.includes(domain))
      const includeVersion = full && !dataRef.current.version
      // Live reads can wait behind direct reads in the FIFO. Choose their period at execution.
      const revision = fromLive ? periodRevision.current : issuedPeriod
      try {
        // A write that finishes while this batch is in flight must keep its overlay.
        const generation = routeReadGeneration ?? routeQueueRef.current?.readGeneration()
        const report = await readWorkspaceBatch(
          fetch, () => dataRef.current, domains, period ?? periodRef.current, includeVersion,
          batch, () => revision === periodRevision.current,
        )
        if (!valid()) return
        const failure = workspaceFailure(report.failed)
        const complete = full && !failure && workspaceDomains.every(domain => report.applied.has(domain))
        if (hasSnapshot.current || complete) {
          hasSnapshot.current = true
          if (report.applied.has('routes')) routeQueueRef.current?.sync(report.next.routes, generation)
          if (report.applied.size) publish(report.next)
          if (report.applied.has('providers')) setProvidersRevision(value => value + 1)
          if (!fromLive) liveRef.current?.supersede(report.applied, true)
          // A successful workspace read cannot verify the session or public
          // status. Keep the retry gate if either failed during this check.
          if (!failure && !unverifiedCheck.current) {
            setStatus('ready')
            setError('')
          }
        }
        // Settle each write against its own domains before throwing the overall failure.
        if (source === 'recheck') liveRef.current?.finishRecheck(report)
        if (failure && !fromLive) throw failure.cause
        return hasSnapshot.current ? report : { ...report, retry: [] }
      } catch (cause) {
        if (!valid()) return
        if (cause instanceof ApiError && cause.status === 401) {
          retireReads({ liveError: fromLive ? cause : undefined })
          setAuth(captureSession(null))
          setStatus('login')
          void readCache.clear()
          throw cause
        }
        if (!background) {
          setError(cause instanceof Error ? cause.message : 'Gateway unavailable')
          setStatus('error')
        }
        throw cause
      } finally {
        if (activeRead.current === batch) activeRead.current = null
      }
    })
  }, [captureSession, publish, retireReads])
  const refresh = useCallback(async (
    period = periodRef.current,
    domains: readonly WorkspaceDomain[] = workspaceDomains,
    options: { background?: boolean; routeReadGeneration?: number } = {},
  ) => {
    if (period !== periodRef.current) {
      periodRef.current = period
      ++periodRevision.current
      liveRef.current?.supersede(['analytics'], true)
    }
    return (await refreshInternal(period, domains, options.background === true, 'direct', options.routeReadGeneration)) !== undefined
  }, [refreshInternal])
  const providersRef = useRef(data.providers)
  providersRef.current = data.providers
  const refreshRef = useRef(refresh)
  refreshRef.current = refresh
  const notifyRef = useRef(notify)
  notifyRef.current = notify
  const [routeOverlays, setRouteOverlays] = useState<ReadonlyMap<number, RouteRule>>(() => new Map())
  const routeQueue = routeQueueRef.current ?? (routeQueueRef.current = new RouteUpdateQueue({
    save: async (route, changes) => {
      if (Object.keys(changes).length === 1 && 'active' in changes) {
        await api(`/api/v1/routes/${route.id}/enabled`, {
          method: 'POST',
          body: JSON.stringify({ enabled: route.active }),
        })
        return
      }
      await api(`/api/v1/routes/${route.id}`, {
        method: 'PUT',
        body: JSON.stringify(routeInput(route, providersRef.current)),
      })
    },
    // Reconciliation is deliberately background-only. A lost route read must
    // leave the app ready and let the queue report the failed save path.
    reload: (readGeneration) => refreshRef.current(undefined, ['routes'], { background: true, routeReadGeneration: readGeneration }),
    onChange: (overlays) => setRouteOverlays(overlays),
    onError: (cause, routeName) => {
      const message = cause instanceof Error ? cause.message : String(cause)
      notifyRef.current(routeName ? `${routeName} · ${message}` : message)
    },
  }))
  // Live event pushes and mutation-driven `run` refreshes share one debounce
  // pipeline, so a burst of pushes (or a push racing its own mutation) costs a
  // single workspace read.
  const live = liveRef.current ?? (liveRef.current = new LiveRefreshCoalescer(
    (domains, background) => refreshInternal(
      undefined, domains === 'all' ? workspaceDomains : domains, background, 'live',
    ),
  ))
  const checkGateway = useCallback(async (): Promise<GatewayStatus> => {
    const current = retireReads({ recheck: true })
    const check = new AbortController()
    unverifiedCheck.current = check
    let failed = false
    setError('')
    setKeyRestoreNotice(null)
    try {
      const [auth, gatewayStatus] = await Promise.all([
        // A slower public status read must not delay session invalidation.
        readGatewayResource<ConsoleSession>(fetch, '/api/v1/auth/session', check.signal).then(
          next => captureSession(next, current, failed),
          (cause) => {
            if (cause instanceof ApiError && cause.status === 401) return captureSession(null, current, failed)
            throw cause
          },
        ),
        readGatewayResource<{ initialized: boolean; theme: ApiSharedTheme | null }>(
          fetch, '/api/v1/auth/status', check.signal,
        ),
      ])
      const result = { session: auth.session !== null, initialized: gatewayStatus.initialized }
      if (current !== sequence.current || auth.epoch !== authEpoch.current) return result
      unverifiedCheck.current = null
      setAuth(auth)
      setInitialization(result.initialized)
      if (result.session) await refreshInternal(periodRef.current, workspaceDomains, false, 'recheck')
      else {
        // Without a session the public status is the only gateway state there
        // is. It carries the theme the gateway shares, which the sign-in page
        // shows; with none this browser shows its own theme.
        const theme = gatewayStatus.theme
        const currentSettings = dataRef.current.settings
        const shared: SharedTheme | null = theme
          ? {
              skin: theme.skin,
              mode: theme.mode,
              accent: theme.accent,
              logStyle: theme.log_style,
              navLayout: theme.nav_layout,
              sidebarWidth: theme.sidebar_width,
            }
          : null
        const settings = showingSharedTheme(currentSettings, shared)
        if (settings !== currentSettings) publish({ ...dataRef.current, settings })
        // A key this tab signed in with outlives a reload: its panel is what
        // the tab shows.
        const key = result.initialized ? readStoredKey() : ''
        if (key) {
          try {
            const panel = await api<KeyPanelData>(KEY_PANEL_PATH, keyPanelRequest(key))
            if (current !== sequence.current) return result
            setKeySession(panel)
            setStatus('ready')
            void readCache.clear()
            return result
          } catch (cause) {
            if (current !== sequence.current) return result
            setKeyRestoreNotice(handleKeyRestoreError(cause))
          }
        }
        setKeySession(null)
        setStatus('login')
        // No session: nothing from a previous session may be shown to the next one.
        void readCache.clear()
      }
      return result
    } catch (cause) {
      // A retired check has no new status and must leave inherited waiters
      // to the newer check. A read timeout aborts only the child request.
      if (check.signal.aborted) return committedStatus.current
      failed = true
      if (current === sequence.current) {
        live.finishRecheck()
        setError(cause instanceof Error ? cause.message : 'Gateway unavailable')
        setStatus('error')
      }
      throw cause
    }
  }, [captureSession, live, publish, refreshInternal, retireReads])
  const run = useCallback(async <Value,>(
    operation: () => Promise<Value>,
    domains?: readonly WorkspaceDomain[],
    shouldNotifyRefreshError?: () => boolean,
  ) => {
    const current = () => mounted.current && loginScope.active && authEpoch.current === capturedEpoch
    return completeWorkspaceMutation(
      operation,
      () => current() ? live.schedule(domains ?? 'all', true) : Promise.resolve(),
      (cause) => notify(cause instanceof Error ? cause.message : String(cause)),
      () => current() && (shouldNotifyRefreshError?.() ?? true),
    )
  }, [capturedEpoch, live, loginScope, notify])
  const finishLogin = useCallback(async (request: number) => {
    if (request !== sequence.current) return
    // Invalidate the previous login before waiting for the new session read.
    const epoch = ++authEpoch.current
    authUsername.current = undefined
    void readCache.clear()
    const next = await api<ConsoleSession>('/api/v1/auth/session')
    if (request !== sequence.current || epoch !== authEpoch.current) return
    setAuth(captureSession(next))
    setKeyRestoreNotice(null)
    setInitialization(true)
    await refresh()
  }, [captureSession, refresh])
  const login = useCallback(async (username: string, password: string) => {
    const request = retireReads()
    await api('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
    })
    await finishLogin(request)
  }, [finishLogin, retireReads])
  const loginWithPasskey = useCallback(async (credential: Record<string, unknown>, challenge: string) => {
    const request = retireReads()
    await api('/api/v1/auth/passkey/login/finish', {
      method: 'POST',
      body: JSON.stringify({ challenge, credential }),
    })
    await finishLogin(request)
  }, [finishLogin, retireReads])
  const logout = useCallback(async () => {
    const epoch = authEpoch.current
    retireReads()
    await api('/api/v1/auth/logout', { method: 'POST' })
    if (!mounted.current || epoch !== authEpoch.current) return
    retireReads()
    setKeyRestoreNotice(null)
    setAuth(captureSession(null))
    setStatus('login')
    // Cached answers belong to the session that read them.
    void readCache.clear()
  }, [captureSession, retireReads])
  // A client key signs in with the key itself: no console session is made.
  // `keySessionEpoch` invalidates a panel read that was still on its way when
  // the key session changed: a refresh that lands after a sign-out must not
  // bring the panel back.
  const keySessionEpoch = useRef(0)
  const signInWithKey = useCallback(async (key: string) => {
    const panel = await api<KeyPanelData>(KEY_PANEL_PATH, keyPanelRequest(key))
    // The console session is a cookie every tab of this browser sends. One
    // signed in from another tab since this tab last looked is ended here:
    // no request from this browser carries console authority while the key
    // panel is what it shows.
    await api('/api/v1/auth/logout', { method: 'POST' })
    retireReads()
    ++keySessionEpoch.current
    storeKey(key)
    setKeyRestoreNotice(null)
    setAuth(captureSession(null))
    setInitialization(true)
    setKeySession(panel)
    setStatus('ready')
    setError('')
    // Nothing read for a console session may be shown in this one.
    void readCache.clear()
  }, [captureSession, retireReads])
  const signOutKey = useCallback(async () => {
    ++keySessionEpoch.current
    clearStoredKey()
    setKeySession(null)
    await checkGateway()
  }, [checkGateway])
  const refreshKeySession = useCallback(async () => {
    const key = readStoredKey()
    if (!key) return
    const epoch = keySessionEpoch.current
    const panel = await api<KeyPanelData>(KEY_PANEL_PATH, keyPanelRequest(key))
    if (epoch !== keySessionEpoch.current) return
    setKeySession(panel)
  }, [])

  // Subscribe to gateway change hints once a session exists. A stream the
  // browser gave up on is reopened with backoff; every open, including the
  // first, asks for one full refresh because events may have been missed.
  // Missed hints are kept across reconnects, but never across login epochs.
  const liveSession = session !== null && status !== 'login'
  useEffect(() => {
    if (!liveSession) return
    live.setHidden(document.hidden)
    let closed = false
    const dirty = new Set<WorkspaceDomain>()
    let dirtyAll = false
    const request = (domains: LiveRefreshDomains) => {
      if (closed || capturedEpoch !== authEpoch.current) return
      if (document.hidden) {
        if (domains === 'all') dirtyAll = true
        else for (const domain of domains) dirty.add(domain)
        return
      }
      live.hint(domains)
    }
    let source: EventSource | undefined
    let retry: ReturnType<typeof setTimeout> | undefined
    let retryDelay = 1_000
    let probe: AbortController | undefined
    const disconnect = () => {
      if (!source) return
      source.onopen = source.onmessage = source.onerror = null
      source.close()
      source = undefined
    }
    const connect = () => {
      probe?.abort()
      if (closed || source || capturedEpoch !== authEpoch.current) return
      const current = new EventSource('/api/v1/events')
      source = current
      current.onopen = () => {
        // Events may have been missed before any open, including the first.
        if (current !== source) return
        retryDelay = 1_000
        request('all')
      }
      current.onmessage = (message) => {
        if (current !== source) return
        const domains = parseLiveEvent(message.data)
        if (domains !== null) request(domains)
      }
      current.onerror = () => {
        // CONNECTING means the browser is already retrying. A terminal HTTP
        // error (e.g. 502) instead leaves this EventSource permanently CLOSED.
        if (current !== source || current.readyState !== EventSource.CLOSED) return
        disconnect()
        retry = setTimeout(connect, retryDelay)
        retryDelay = Math.min(30_000, retryDelay * 2)

        // SSE exposes no HTTP status. Check for expiry during the backoff
        // without letting a slow probe block recovery or a 5xx close the gate.
        probe = new AbortController()
        const { signal } = probe
        // A newer gateway check owns the session verdict.
        const check = sequence.current
        void api('/api/v1/auth/session', { signal }).catch((cause) => {
          if (signal.aborted || closed || check !== sequence.current) return
          if (cause instanceof ApiError && cause.status === 401) {
            clearTimeout(retry)
            retireReads()
            setKeyRestoreNotice(null)
            setAuth(captureSession(null))
            setStatus('login')
            // The session is gone: the answers cached for it must not outlive it.
            void readCache.clear()
          }
        })
      }
    }
    connect()
    const onVisibility = () => {
      if (closed || capturedEpoch !== authEpoch.current) return
      if (!document.hidden && (dirtyAll || dirty.size)) {
        request(dirtyAll ? 'all' : [...dirty])
        dirty.clear()
        dirtyAll = false
      }
      live.setHidden(document.hidden)
    }
    document.addEventListener('visibilitychange', onVisibility)
    return () => {
      closed = true
      probe?.abort()
      document.removeEventListener('visibilitychange', onVisibility)
      clearTimeout(retry)
      disconnect()
    }
  }, [capturedEpoch, captureSession, live, liveSession, retireReads])

  const setSettings = useCallback((update: React.SetStateAction<Settings>) => {
    const current = dataRef.current
    const settings = typeof update === 'function' ? update(current.settings) : update
    if (settings !== current.settings) publish({ ...current, settings })
  }, [publish])

  const setChannelGroups = useCallback((update: React.SetStateAction<WorkspaceData['channelGroups']>) => {
    const current = dataRef.current
    const channelGroups = typeof update === 'function' ? update(current.channelGroups) : update
    if (channelGroups !== current.channelGroups) publish({ ...current, channelGroups })
  }, [publish])

  useEffect(() => {
    void checkGateway().catch(() => {})
  }, [checkGateway])

  useEffect(() => {
    try {
      // Only interface preferences belong to this browser; gateway settings are
      // persisted by the gateway and must never be restored across databases.
      // A shared theme's parts are kept from what this browser already stored.
      const key = 'sepia.workspace.v1'
      localStorage.setItem(
        key,
        JSON.stringify({
          settings: pickInterfacePreferences(data.settings, readBrowserSettings(localStorage.getItem(key))),
        }),
      )
    } catch {}
  }, [data.settings])

  useEffect(() => {
    applyTheme(document.documentElement, data.settings, window.matchMedia('(prefers-color-scheme: light)').matches)
  }, [data.settings])

  // Keep the China-mode display preference in step with settings before every
  // render, so amount/count formatters read the current mode on first paint.
  syncDisplayPrefs({
    chinaMode: data.settings.chinaMode,
    exchangeRate: data.settings.exchangeRate,
    locale: localeOf(data.settings.language),
  })

  return {
    status,
    initialization,
    error,
    session,
    keySession,
    keyRestoreNotice,
    ...data,
    providersRevision,
    routeQueue,
    routeOverlays,
    setSettings,
    setChannelGroups,
    refresh,
    checkGateway,
    recheckSession: async () => {
      if (session && loginScope.active && authEpoch.current === capturedEpoch) await checkGateway()
    },
    run,
    login,
    loginWithPasskey,
    logout,
    signInWithKey,
    signOutKey,
    refreshKeySession,
  }
}

export interface GatewayWorkspace extends WorkspaceData {
  status: ConnectionState
  initialization: boolean | null
  error: string
  session: ConsoleSession | null
  /** The panel of the client key this tab signed in with; null in a console session and when signed out. */
  keySession: KeyPanelData | null
  keyRestoreNotice: KeyRestoreNotice | null
  providersRevision: number
  routeQueue: RouteUpdateQueue
  routeOverlays: ReadonlyMap<number, RouteRule>
  setSettings: React.Dispatch<React.SetStateAction<Settings>>
  setChannelGroups: React.Dispatch<React.SetStateAction<WorkspaceData['channelGroups']>>
  /** True when the snapshot committed, false when a newer session check superseded the read. */
  refresh: (period?: string, domains?: readonly WorkspaceDomain[], options?: { background?: boolean; routeReadGeneration?: number }) => Promise<boolean>
  checkGateway: () => Promise<GatewayStatus>
  recheckSession: () => Promise<void>
  run: <Value>(
    operation: () => Promise<Value>,
    domains?: readonly WorkspaceDomain[],
    shouldNotifyRefreshError?: () => boolean,
  ) => Promise<Value>
  login: (username: string, password: string) => Promise<void>
  loginWithPasskey: (credential: Record<string, unknown>, challenge: string) => Promise<void>
  logout: () => Promise<void>
  signInWithKey: (key: string) => Promise<void>
  signOutKey: () => Promise<void>
  /** Reads the signed-in key's panel again; rejects when it cannot be read. */
  refreshKeySession: () => Promise<void>
}
