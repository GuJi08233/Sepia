import assert from 'node:assert/strict'
import test from 'node:test'
import { act, component } from './component-test.js'
import { act as reactAct } from 'react'
import { loadDialog } from './dialog-test.js'
import { RouteUpdateQueue } from './route-persist.ts'

const mount = component('./views/RoutingView.tsx', 'RoutingView')
const routes = ['A', 'B'].map((name, id) => ({
  id: id + 1, name, slug: name, active: true, patterns: [name], candidates: [],
}))
const result = model => ({ candidates: [{ provider_id: 1, model, result: { ok: true, latency_ms: 1 } }] })

async function setup(t, themeSkin = 'octopus') {
  const requests = []
  const workspace = {
    routes, settings: { themeSkin }, session: { can_edit: true }, requests: [],
    routeOverlays: new Map(), routeQueue: new RouteUpdateQueue({ save: async () => {}, reload: async () => {} }),
  }
  const view = await mount(t, {
    workspace,
    modules: { '../theme': { resolveThemeMode: () => 'dark', systemPrefersLight: () => false } },
    api: (path, { signal }) => {
      // Deliberately allow a response after abort.
      const request = Promise.withResolvers()
      requests.push({ ...request, signal, path })
      return request.promise
    },
  })
  const button = label => view.all('button').find(b => [b.children].flat().includes(label))
  const dialog = () => view.all('Modal').find(modal => modal.title === 'routeTestTitle')
  return {
    ...view, workspace, requests, dialog,
    run: index => act(() => view.first('RouteCards').onTest(routes[index])),
    close: () => act(dialog().onClose),
    startSelected: () => act(button('testRoute').onClick),
    retry: () => button('routeTestRerun'),
    error: () => view.all('p').find(p => p.className === 'route-test-error')?.children,
    running: () => view.all('p').some(p => p.className === 'route-test-running'),
    model: () => view.all('strong').find(s => s.className === 'mono')?.children.at(-1),
  }
}

for (const late of ['success', 'error']) {
  test('A ' + late + ' after B finishes cannot replace B or show an old error', async t => {
    const view = await setup(t)
    await view.run(0)
    await view.close()
    await view.run(1)
    const [a, b] = view.requests
    assert.equal(b.path, '/api/v1/routes/2/test')
    await act(() => b.resolve(result('current')))
    await act(() => late === 'success' ? a.resolve(result('old')) : a.reject(new Error('old')))
    assert.equal(view.model(), 'current')
    assert.equal(view.error(), undefined)
    assert.equal(view.retry().disabled, false)
    assert.ok(a.signal.aborted)
  })
}

test('a stale completion cannot end the spinner or enable rerun during another probe', async t => {
  const view = await setup(t)
  await view.run(0)
  await view.close()
  await view.run(1)
  const [a, b] = view.requests
  await act(() => a.resolve(result('old')))
  assert.ok(view.running())
  assert.ok(view.retry().disabled)
  assert.equal(view.model(), undefined)
  await act(() => b.reject(new Error('current')))
  assert.equal(view.error(), 'current')
  assert.equal(view.retry().disabled, false)
  await act(view.retry().onClick)
  assert.equal(view.error(), undefined)
  assert.ok(view.running())
  assert.equal(view.requests[2].path, b.path)
  await act(() => view.requests[2].resolve(result('retry')))
  assert.equal(view.model(), 'retry')
})

test('reopening the same route from the detail layout isolates both attempts', async t => {
  const view = await setup(t, 'sepia')
  await view.startSelected()
  await view.close()
  assert.equal(view.dialog(), undefined)
  await view.startSelected()
  const [first, second] = view.requests
  assert.equal(first.path, second.path)
  await act(() => first.reject(new Error('old')))
  assert.equal(view.error(), undefined)
  assert.ok(view.retry().disabled)
  await act(() => second.resolve(result('current')))
  assert.equal(view.model(), 'current')
})

test('a new probe directly supersedes the last one and unmount aborts the current one', async t => {
  const view = await setup(t)
  await view.run(0)
  await view.run(1)
  const [a, b] = view.requests
  assert.ok(a.signal?.aborted)
  assert.equal(b.signal.aborted, false)
  await view.unmount()
  assert.ok(b.signal.aborted)
  await act(() => b.resolve(result('late')))
})

test('losing edit access retires a test and restoring access leaves the dialog closed', async t => {
  const view = await setup(t)
  await view.run(0)
  view.workspace.session.can_edit = false
  await view.render()
  await act(() => view.requests[0].resolve(result('old')))
  view.workspace.session.can_edit = true
  await view.render()
  assert.equal(Boolean(view.dialog()), false)
  assert.ok(view.requests[0].signal.aborted)
})

const mountQueueView = loadDialog('./views/RoutingView.tsx', 'RoutingView')
const route = {
  id: 7, name: 'Smart', slug: 'smart', active: true, patterns: ['old'],
  candidates: [{ id: 'a', provider: 'First', model: 'a', enabled: true }],
}

async function routing(t, options) {
  const calls = []
  const messages = []
  const workspace = {
    routes: [route], routeOverlays: new Map(), requests: [], settings: { themeSkin: options.skin ?? 'octopus' },
    session: { can_edit: true }, notify: key => messages.push(key),
    run: operation => operation(),
    api: async (path, init) => {
      calls.push([path, init.method])
      return options.api?.(path, init)
    },
  }
  const queue = new RouteUpdateQueue({
    save: options.save, reload: options.reload ?? (async () => {}),
    onChange: overlays => { workspace.routeOverlays = overlays },
  })
  workspace.routeQueue = queue
  const dialog = await mountQueueView(t, workspace, {}, {
    '../components/UI': { Modal: 'Modal', DialogActions: 'DialogActions', SectionHeading: 'SectionHeading', StatusText: 'StatusText', Toggle: 'Toggle', InfoTip: 'InfoTip' },
    '../components/RouteCards': { RouteCards: 'RouteCards' },
    '../components/RouteChain': { RouteChain: 'RouteChain' },
    '../components/AiRouteDialog': { AiRouteDialog: 'AiRouteDialog' },
    '../components/ModelGroupsDialog': { default: 'ModelGroupsDialog' },
    '../components/Dropdown': { Dropdown: 'Dropdown' },
    '../components/RewriteEditor': { RewriteEditor: 'RewriteEditor' },
    '../theme': { systemPrefersLight: () => false, resolveThemeMode: () => 'light' },
  })
  return { ...dialog, queue, calls, messages, workspace }
}

test('route confirmation waits for a pending save and hides the removed route despite stale list data', async t => {
  const saving = Promise.withResolvers()
  const { first, all, calls, messages } = await routing(t, { save: () => saving.promise })
  await reactAct(() => first('RouteCards').onToggle(route, false))
  await reactAct(() => first('RouteCards').onDelete(route))
  const submit = () => first('form').onSubmit({ preventDefault() {} })
  await reactAct(async () => { void submit(); void submit() })
  assert.equal(first('DialogActions').disabled, true)
  assert.deepEqual(calls, [])
  await reactAct(async () => saving.resolve())
  assert.deepEqual(calls, [['/api/v1/routes/7', 'DELETE']])
  assert.deepEqual(messages, ['routeRemoved'])
  assert.equal(all('RouteCards').length, 0)
})

test('card tests wait for candidate and enabled writes and show the latest saved patterns', async t => {
  const put = Promise.withResolvers()
  const toggle = Promise.withResolvers()
  const saved = []
  const { first, all, queue, calls } = await routing(t, {
    save: async (next, changes) => {
      saved.push(next)
      await ('active' in changes ? toggle.promise : put.promise)
    },
    reload: async () => queue.sync([{ ...saved.at(-1), patterns: ['normalized'] }]),
  })
  const cards = first('RouteCards')
  const candidates = [{ ...route.candidates[0], model: 'new' }]
  await reactAct(() => cards.onPersist(route, { candidates }))
  await reactAct(() => cards.onToggle(route, false))
  await reactAct(() => cards.onTest(route))
  assert.deepEqual(calls, [])
  await reactAct(async () => put.resolve())
  assert.equal(saved.length, 2)
  assert.equal(saved[1].active, false)
  assert.deepEqual(saved[1].candidates, candidates)
  assert.deepEqual(calls, [])
  await reactAct(async () => toggle.resolve())
  assert.deepEqual(calls, [['/api/v1/routes/7/test', 'POST']])
  assert.ok(all('code').some(node => node.props.children === 'normalized'))
})

test('a failed save cannot dispatch a queued route probe', async t => {
  const put = Promise.withResolvers()
  const { first, all, calls } = await routing(t, { save: () => put.promise })
  const cards = first('RouteCards')
  await reactAct(() => cards.onToggle(route, false))
  await reactAct(() => cards.onTest(route))
  await reactAct(async () => put.reject(new Error('rejected')))
  assert.deepEqual(calls, [])
  assert.ok(all('p').some(node => node.props.className === 'route-test-error'))
})

test('closing a test while saving cancels its wait and never dispatches the probe', async t => {
  const put = Promise.withResolvers()
  const { first, all, calls } = await routing(t, { save: () => put.promise })
  const cards = first('RouteCards')
  await reactAct(() => cards.onToggle(route, false))
  await reactAct(() => cards.onTest(route))
  await reactAct(all('Modal').find(node => node.props.title === 'routeTestTitle').props.onClose)
  await reactAct(async () => put.resolve())
  assert.deepEqual(calls, [])
})

test('detail and rerun use fresh saved routes and discard a previous dialog’s late result', async t => {
  const firstTest = Promise.withResolvers()
  const saving = Promise.withResolvers()
  let oldSignal
  const { all, first, calls, queue } = await routing(t, {
    skin: 'sepia', save: () => saving.promise,
    api: (path, { signal }) => {
      if (oldSignal) return { candidates: [] }
      oldSignal = signal
      return firstTest.promise
    },
  })
  const button = label => all('button').find(node => [node.props.children].flat().includes(label)).props
  await reactAct(async () => button('testRoute').onClick())
  assert.equal(calls.length, 1)
  await reactAct(all('Modal').find(node => node.props.title === 'routeTestTitle').props.onClose)
  assert.equal(oldSignal.aborted, true)
  await reactAct(() => first('Toggle').onChange())
  await reactAct(async () => button('testRoute').onClick())
  assert.equal(calls.length, 1)
  await reactAct(async () => saving.resolve())
  assert.equal(calls.length, 2)
  await reactAct(async () => firstTest.reject(new Error('old test')))
  assert.ok(!all('p').some(node => node.props.className === 'route-test-error'))
  queue.sync([{ ...route, patterns: ['newest'] }])
  await reactAct(async () => button('routeTestRerun').onClick())
  assert.equal(calls.length, 3)
  assert.ok(all('code').some(node => node.props.children === 'newest'))
})
