import { RouteUpdateQueue } from './route-persist.ts'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { runInNewContext } from 'node:vm'
import * as React from 'react'
import { createRoot } from 'react-dom/client'
import ts from 'typescript'
import { parseLiveEvent } from './live-refresh.ts'

const source = readFileSync(new URL('./gateway-workspace.ts', import.meta.url), 'utf8')
const { outputText } = ts.transpileModule(source, {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
})

async function mount(t, browser) {
  const username = crypto.randomUUID()
  class ApiError extends Error {
    get status() {
      gateway.on401?.()
      return 401
    }
  }
  const gateway = { expired: false, status: { initialized: true } }
  let reads = 0
  const modules = {
    // Only run passive effects when a simulated browser is provided.
    react: browser ? React : { ...React, useEffect() {} },
    './api': {
      ApiError,
      api: async url => {
        if (url.endsWith('/session')) {
          reads++
          if (gateway.expired) throw new ApiError()
          return { username }
        }
        return gateway.status
      },
    },
    './key-login': { readStoredKey: () => null },
    // The route overlay queue is created on mount; its saves are not exercised here.
    './route-persist': { RouteUpdateQueue },
    './settings': { defaultSettings: {}, readBrowserSettings: () => ({}), showingSharedTheme: settings => settings },
    './translation': { localeOf: () => 'en' },
    './display-format.ts': { syncDisplayPrefs() {} },
    './read-cache.ts': { readCache: { clear() {} } },
    './components/WorkspaceToast': { useWorkspaceToast: () => ({}) },
    './theme': { applyTheme() {} },
    './live-refresh': {
      parseLiveEvent,
      // Hints are what the stream hands to the coalescer; refreshes are not run here.
      LiveRefreshCoalescer: class {
        hint(domains) { browser?.refreshes.push(domains) }
        setHidden() {}
        cancel() {}
        pauseForRecheck() {}
        finishRecheck() {}
        supersede() {}
      },
    },
    './workspace-data': {
      readGatewayResource: (_, url) => modules['./api'].api(url),
      WorkspaceRefreshQueue: class { run(task) { return task() } },
      workspaceDomains: [],
      readWorkspaceBatch: async (_, current) => ({ next: current(), applied: new Set(), failed: new Map(), retry: [] }),
      workspaceFailure: () => undefined,
    },
  }
  const exports = {}
  runInNewContext(outputText, { exports, AbortController, require: id => modules[id] ?? {}, fetch() {}, ...browser })
  let workspace
  function Probe() {
    const value = exports.useGatewayWorkspace()
    React.useLayoutEffect(() => { workspace = value })
    return null
  }

  globalThis.IS_REACT_ACT_ENVIRONMENT = true
  globalThis.window = { HTMLIFrameElement: class {} }
  const root = createRoot({ nodeType: 1, tagName: 'DIV', addEventListener() {}, ownerDocument: { addEventListener() {} } })
  t.after(async () => {
    await React.act(async () => root.unmount())
    delete globalThis.window
    delete globalThis.IS_REACT_ACT_ENVIRONMENT
  })
  await React.act(async () => root.render(React.createElement(React.StrictMode, null, React.createElement(Probe))))
  await React.act(async () => { await workspace.checkGateway() })
  return { current: () => workspace, reads: () => reads, gateway }
}

function eventBrowser() {
  const sources = []
  const timers = new Map()
  class EventSource {
    static CLOSED = 2
    readyState = 0
    constructor(url) {
      assert.equal(url, '/api/v1/events')
      sources.push(this)
    }
    close() { this.closed = true }
    fail() { this.readyState = EventSource.CLOSED; this.onerror?.() }
  }
  return {
    sources, timers, EventSource, refreshes: [],
    document: new EventTarget(), window: { matchMedia: () => ({ matches: false }) },
    setTimeout(fn, delay) { timers.set(fn, delay); return fn },
    clearTimeout(fn) { timers.delete(fn) },
    retry() {
      assert.equal(timers.size, 1)
      const [[fn, delay]] = timers
      timers.delete(fn)
      fn()
      return delay
    },
  }
}

test('a terminal SSE failure retries once without competing with native reconnect or surviving logout', async t => {
  const browser = eventBrowser()
  const { current } = await mount(t, browser)
  const { sources, timers, refreshes, document } = browser
  assert.equal(sources.length, 1)
  const [initial] = sources
  const { onopen, onmessage, onerror } = initial
  initial.fail() // e.g. HTTP 502 before the first open
  onerror?.()
  assert.equal(sources.length, 1)
  assert.ok(browser.retry() > 0)
  assert.equal(initial.closed, true)
  assert.equal(sources.length, 2)
  onopen()
  onmessage({ data: '{"domains":["keys"]}' })
  onerror?.()
  const next = sources[1]
  next.onerror() // CONNECTING: the browser is retrying
  assert.equal(timers.size, 0)
  document.hidden = true
  next.onopen()
  assert.deepEqual(refreshes, [])
  document.hidden = false
  document.dispatchEvent(new Event('visibilitychange'))
  next.onmessage({ data: '{"domains":["keys"]}' })
  assert.deepEqual(refreshes, ['all', ['keys']])
  next.fail()
  assert.equal(timers.size, 1)
  await React.act(async () => current().logout())
  assert.equal(next.closed, true)
  assert.equal(timers.size, 0)
})

test('repeated CLOSED errors back off to a cap and an open resets the delay', async t => {
  const browser = eventBrowser()
  await mount(t, browser)
  const retryDelays = []
  for (let i = 0; i < 8; i++) {
    browser.sources.at(-1).fail()
    retryDelays.push(browser.retry())
  }
  assert.deepEqual(retryDelays, [1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000])
  browser.sources.at(-1).onopen()
  browser.sources.at(-1).fail()
  assert.equal(browser.retry(), retryDelays[0])
})

test('a new login retires the old SSE retry even when logout and login commit together', async t => {
  const browser = eventBrowser()
  const { current } = await mount(t, browser)
  browser.sources[0].fail()
  const [staleRetry] = browser.timers.keys()
  const signedIn = current()
  await React.act(async () => {
    await signedIn.logout()
    await signedIn.login(signedIn.session.username)
  })
  assert.equal(browser.timers.size, 0)
  assert.equal(browser.sources.length, 2)
  staleRetry()
  assert.equal(browser.sources.length, 2)
  await React.act(async () => current().logout())
  assert.equal(browser.sources[1].closed, true)
})

test('a role callback survives a same-session read but retires before logout commits', async t => {
  const { current, reads } = await mount(t)
  const { recheckSession } = current()
  await React.act(async () => { await current().checkGateway() })
  const before = reads()
  await React.act(recheckSession)
  assert.equal(reads() - before, 1)

  const signedIn = current()
  await React.act(async () => {
    await signedIn.logout()
    assert.equal(current(), signedIn)
    const afterLogout = reads()
    await recheckSession()
    assert.equal(reads() - afterLogout, 0)
  })
})

test('batched logout and same-name login only allow the new role callback', async t => {
  const { current, reads } = await mount(t)
  const signedIn = current()
  await React.act(async () => {
    await signedIn.logout()
    await signedIn.login(signedIn.session.username)
    assert.equal(current(), signedIn)
  })
  assert.equal(current().session.username, signedIn.session.username)
  const before = reads()
  await React.act(signedIn.recheckSession)
  assert.equal(reads() - before, 0)
  await React.act(current().recheckSession)
  assert.equal(reads() - before, 1)
})

test('a session 401 retires old callbacks while public status is still pending', async t => {
  const { current, reads, gateway } = await mount(t)
  const { recheckSession, checkGateway } = current()
  const status = Promise.withResolvers()
  gateway.expired = true
  gateway.status = status.promise
  await React.act(async () => {
    const checking = checkGateway()
    await new Promise(resolve => setImmediate(resolve))
    const before = reads()
    const stale = recheckSession()
    status.resolve({ initialized: true })
    await Promise.all([checking, stale])
    assert.equal(reads() - before, 0)
  })
})

test('an old callback cannot read the session in the first microtask after a 401 is recognized', async t => {
  const { current, reads, gateway } = await mount(t)
  const { recheckSession, checkGateway } = current()
  const recognized = Promise.withResolvers()
  gateway.expired = true
  gateway.on401 = recognized.resolve
  await React.act(async () => {
    const checking = checkGateway()
    await recognized.promise
    const before = reads()
    await Promise.all([checking, recheckSession()])
    assert.equal(reads() - before, 0)
  })
})
