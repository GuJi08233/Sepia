import { RouteUpdateQueue } from './route-persist.ts'
import { ApiError } from './api.ts'
import * as live from './live-refresh.ts'
import * as workspace from './workspace-data.ts'
import * as settings from './settings.ts'
import { loadModule } from './react-probe.js'

export function createGateway() {
  const sources = []
  class EventSource {
    static CLOSED = 2
    readyState = 0
    constructor() { sources.push(this) }
    close() { this.closed = true }
    fail(state = EventSource.CLOSED) {
      this.readyState = state
      this.onerror?.()
    }
  }
  const listeners = new Set()
  const document = {
    hidden: false,
    addEventListener: (_, fn) => listeners.add(fn),
    removeEventListener: (_, fn) => listeners.delete(fn),
  }
  const reads = []
  const gateway = { expired: false, responses: {}, authReads: [] }
  const api = async (path, options) => {
    gateway.authReads.push(path)
    if (path.endsWith('/session')) {
      if (gateway.probe && options?.signal) return gateway.probe(options.signal)
      if (gateway.expired) throw new ApiError('expired', 401)
      return gateway.session ?? { username: 'operator', can_edit: true }
    }
    return gateway.status ?? { initialized: true }
  }
  // The gateway check reads the session and public status through `fetch`;
  // only workspace parts count as list reads.
  const reply = async value => {
    const awaited = await value
    return awaited instanceof Response ? awaited : Response.json(awaited)
  }
  const fetch = async url => {
    if (url.endsWith('/auth/session')) {
      if (gateway.expired) return Response.json({}, { status: 401 })
      return reply(gateway.session ?? { username: 'operator', role: 'admin', can_edit: true })
    }
    if (url.endsWith('/auth/status')) return reply(gateway.status ?? { initialized: true, theme: null })
    const part = url.split('/').pop().split('?')[0]
    reads.push(part)
    if (gateway.responses[part]) return gateway.responses[part]
    return Response.json(({
      version: { version: '1' }, 'model-groups': { groups: [] }, settings: {}, analytics: { requests: 0, by_provider: [] },
      providers: [{ id: 1, name: 'Alpha', models: [] }],
    })[part] ?? [])
  }
  const { useGatewayWorkspace } = loadModule('./gateway-workspace.ts', {
    './api': { api, ApiError }, './settings': settings, './live-refresh': live, './workspace-data': workspace,
    './route-persist': { RouteUpdateQueue },
    './translation': { localeOf: () => 'en' }, './theme': { applyTheme() {} },
    './key-login': { readStoredKey: () => null },
    './display-format.ts': { syncDisplayPrefs() {} }, './read-cache.ts': { readCache: { clear() {} } },
    './components/WorkspaceToast': { useWorkspaceToast: () => ({}) },
  }, { document, EventSource, fetch, window: { matchMedia: () => ({ matches: false }) } })
  return { useGatewayWorkspace, sources, document, listeners, reads, gateway }
}
