import assert from 'node:assert/strict'
import test from 'node:test'
import { act } from 'react'
import { loadDialog } from './dialog-test.js'

const mount = loadDialog('./components/Provider.tsx', 'ProviderDialog')
const provider = {
  id: 7, name: 'First', type: 'openai', endpoint: 'example', modelsList: ['a'],
  endpoints: [{ id: 1, endpoint: 'example', keys: [{ id: 2, models: null }] }],
}

async function editor(t, options = {}) {
  const messages = []
  const workspace = {
    channelGroups: [], plugins: [], notify: message => messages.push(message),
    providers: [provider],
    refresh: async (...args) => { workspace.providers = await options.refresh(...args) },
    api: async (path, init) => path.endsWith('/proxy-pools') ? [] : options.api(path, init),
    run: options.run ?? (operation => operation()),
  }
  const dialog = await mount(t, workspace, { open: true, provider, ...options }, {
    '../workspace': {
      useWorkspace: () => workspace, useTranslation: () => key => key,
      protocolOf: item => item.type, openAIEndpointPolicies: { openai: 'openai' },
    },
    './Dropdown': { Dropdown: 'Dropdown' },
    './ChannelGroupsDialog': { ChannelGroupsDialog: 'ChannelGroupsDialog' },
    './RewriteEditor': { RewriteEditor: 'RewriteEditor' },
  })
  const button = text => dialog.all('button').find(({ props }) => [props.children].flat().includes(text))?.props
  const click = async text => act(async () => { void button(text).onClick() })
  return { ...dialog, messages, button, click }
}

test('closing and reopening the same provider preserves only the new fetch selection', async t => {
  const old = Promise.withResolvers()
  let signal
  const { render, click, all, messages, button } = await editor(t, {
    onTest: (...args) => {
      if (signal) return Promise.resolve(['a', 'b'])
      signal = args.at(-1)
      return old.promise
    },
  })
  await click('fetchModels')
  await render({ open: false })
  assert.equal(signal.aborted, true)
  await render({ open: true })
  await click('fetchModels')
  await click('selectAll')
  await act(async () => old.resolve(['stale']))
  const choices = all('input').filter(input => input.props.type === 'checkbox')
  assert.equal(choices.length, 4)
  assert.ok(choices.every(input => input.props.checked))
  assert.equal(button('addSelected').disabled, false)
  assert.ok(!all('code').some(node => node.props.children === 'stale'))
  assert.deepEqual(messages, [])
})

for (const action of ['testKeys', 'probeKeys', 'keyScopeLimit']) {
  test(`switching providers aborts ${action} and suppresses late failures and summaries`, async t => {
    const pending = Promise.withResolvers()
    let signal
    const { click, render, messages, all, first } = await editor(t, {
      onTest: (...args) => { signal = args.at(-1); return pending.promise },
      api: (path, init) => { signal = init.signal; return pending.promise },
    })
    if (action === 'keyScopeLimit') await click('keyModelScope')
    await click(action)
    await render({ provider: { ...provider, id: 8, name: 'Second' } })
    assert.equal(signal.aborted, true)
    await act(async () => pending.reject(new Error('late')))
    assert.equal(first('DialogActions').disabled, false)
    assert.equal(all('div').some(node => node.props.className === 'key-test-panel'), false)
    assert.equal(all('small').some(node => node.props.children === 'late'), false)
    assert.deepEqual(messages, [])
  })
}

const running = { provider_id: 7, phase: 'running', keys: [{ key_index: 1, state: 'running' }] }
const done = models => ({ provider_id: 7, phase: 'done', result: { models } })

async function syncEditor(t, options) {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const saves = []
  const dialog = await editor(t, { onSave: async saved => { saves.push(saved.modelsList) }, ...options })
  const expand = () => act(dialog.all('button').find(node => node.props.className === 'key-section-toggle').props.onClick)
  await expand()
  const submit = () => dialog.first('form').onSubmit({ preventDefault() {} })
  const tick = () => act(async () => t.mock.timers.tick(1500))
  const locked = async () => {
    assert.equal(dialog.first('DialogActions').disabled, true)
    assert.equal(dialog.button('providerModelSyncNow').disabled, true)
    await act(submit)
    assert.deepEqual(saves, [])
  }
  return { ...dialog, expand, submit, tick, saves, locked }
}

test('provider save is locked from sync initiation through polling and the final refresh and merge', async t => {
  const start = Promise.withResolvers()
  const status = Promise.withResolvers()
  const refresh = Promise.withResolvers()
  const { click, submit, locked, tick, saves, first } = await syncEditor(t, {
    api: (path, init) => init?.method === 'POST' ? start.promise : status.promise,
    run: () => refresh.promise,
  })
  const stale = first('form').onSubmit
  await click('providerModelSyncNow')
  await locked()
  await act(async () => start.resolve(running))
  await tick()
  await locked()
  await act(async () => status.resolve(done(['a', 'b'])))
  await locked()
  await act(async () => refresh.resolve())
  assert.equal(first('DialogActions').disabled, false)
  await act(() => stale({ preventDefault() {} }))
  await act(submit)
  assert.deepEqual(saves, [['a', 'b']])
})

test('sync and duplicate submit cannot start during a save, even in the initiating event', async t => {
  const pending = Promise.withResolvers()
  const calls = []
  const { submit, button, first } = await syncEditor(t, {
    api: () => calls.push('sync'),
    onSave: () => { calls.push('save'); return pending.promise },
  })
  await act(async () => {
    void submit()
    button('providerModelSyncNow').onClick()
    void submit()
  })
  assert.equal(button('providerModelSyncNow').disabled, true)
  assert.equal(first('DialogActions').disabled, true)
  assert.deepEqual(calls, ['save'])
  await act(async () => pending.resolve())
  assert.equal(button('providerModelSyncNow').disabled, false)
})

test('cancellation holds the save lock and ignores a pending poll until DELETE settles', async t => {
  const cancel = Promise.withResolvers()
  const read = Promise.withResolvers()
  const { click, tick, locked, submit, saves, messages } = await syncEditor(t, {
    api: (path, init) => ({ POST: running, DELETE: cancel.promise })[init?.method] ?? read.promise,
  })
  await click('providerModelSyncNow')
  await tick()
  await click('providerModelSyncCancel')
  await act(async () => read.resolve(done(['stale'])))
  await locked()
  await act(async () => cancel.resolve({ provider_id: 7, phase: 'cancelled' }))
  await act(submit)
  assert.deepEqual(saves, [['a']])
  assert.deepEqual(messages, ['providerModelSyncCancelled'])
})

test('consecutive syncs keep manual additions without resurrecting a previously synced model', async t => {
  const jobs = [done(['a', 'b']), done(['a'])]
  const { click, all, submit, saves } = await syncEditor(t, { api: () => jobs.shift() })
  await click('providerModelSyncNow')
  assert.ok(all('code').some(node => node.props.title === 'b'))
  const input = all('input').find(node => node.props.className === 'field model-id-input')
  await act(() => input.props.onChange({ target: { value: 'manual' } }))
  await click('addModel')
  await click('providerModelSyncNow')
  await act(submit)
  assert.deepEqual(saves, [['a', 'manual']])
})

test('a sync refresh finishing after reopen resumes the same provider job', async t => {
  const refresh = Promise.withResolvers()
  const { click, render, submit, saves, messages } = await syncEditor(t, {
    api: () => done(['stale']), run: () => refresh.promise,
  })
  await click('providerModelSyncNow')
  await render({ open: false })
  await render({ open: true })
  await act(async () => refresh.resolve())
  await act(submit)
  assert.deepEqual(saves, [['stale']])
  assert.deepEqual(messages, ['providerModelSyncComplete'])
})

test('a failed cancellation resumes polling before allowing a save', async t => {
  const { click, locked, tick, submit, saves } = await syncEditor(t, {
    api: (path, init) => {
      if (init?.method === 'DELETE') throw new Error('already applied')
      return init?.method === 'POST' ? running : done(['b'])
    },
  })
  await click('providerModelSyncNow')
  await click('providerModelSyncCancel')
  await locked()
  await tick()
  await act(submit)
  assert.deepEqual(saves, [['b']])
})

test('a transient sync read failure resumes tracking and applies the terminal catalog once', async t => {
  let reads = 0
  const refreshed = []
  const { click, tick, locked, submit, saves, messages } = await syncEditor(t, {
    api: (path, init) => {
      if (init.method === 'POST') return running
      if (++reads === 1) throw new Error('503')
      return reads === 2 ? running : done(['recovered'])
    },
    run: async (operation, domains) => { refreshed.push(domains) },
  })
  await click('providerModelSyncNow')
  await tick()
  await locked()
  await tick()
  await locked()
  await tick()
  await tick()
  await act(submit)
  assert.equal(reads, 3)
  assert.deepEqual(refreshed, [['providers', 'routes']])
  assert.deepEqual(saves, [['recovered']])
  assert.deepEqual(messages, ['providerModelSyncComplete'])
})

test('interrupted tracking refreshes and offers a status retry without another POST or stale save', async t => {
  const calls = []
  const pending = Promise.withResolvers()
  let signal
  const { click, tick, locked, submit, saves, messages, button } = await syncEditor(t, {
    api(path, init) {
      calls.push(init.method ?? 'GET')
      if (init.method === 'POST') return running
      if (signal) return done(['final'])
      signal = init.signal
      return pending.promise
    },
    refresh: async (period, domains) => { calls.push(domains); return [provider] },
  })
  await click('providerModelSyncNow')
  await tick()
  await act(async () => t.mock.timers.tick(5 * 60_000))
  assert.equal(signal.aborted, true)
  assert.equal(button('providerModelSyncCancel'), undefined)
  assert.deepEqual(messages, ['providerModelSyncInterrupted'])
  await locked()
  await click('retry')
  await act(async () => pending.resolve(done(['stale'])))
  await locked()
  await tick()
  await act(submit)
  assert.deepEqual(calls, ['POST', 'GET', ['providers', 'routes'], 'GET'])
  assert.deepEqual(saves, [['final']])
})

test('a missing sync snapshot needs an authoritative provider reload before saving', async t => {
  let reloads = 0
  const { click, tick, locked, submit, saves } = await syncEditor(t, {
    api: (path, init) => init.method === 'POST' ? running : null,
    refresh: async () => {
      if (++reloads === 1) throw new Error('offline')
      return [{ ...provider, modelsList: ['server'] }]
    },
  })
  await click('providerModelSyncNow')
  await tick()
  await locked()
  await click('retry')
  await tick()
  await act(submit)
  assert.deepEqual(saves, [['server']])
})

test('a done sync without a result rereads the provider before unlocking a save', async t => {
  const refresh = Promise.withResolvers()
  const { click, locked, submit, saves } = await syncEditor(t, {
    api: (path, init) => init.method === 'POST'
      ? { provider_id: 7, phase: 'done', result: null, error: 'runtime refresh failed' }
      : null,
    refresh: async () => refresh.promise,
  })
  await click('providerModelSyncNow')
  await locked()
  await act(async () => refresh.resolve([{ ...provider, modelsList: ['server'] }]))
  await act(submit)
  assert.deepEqual(saves, [['server']])
})

test('an ambiguous sync reread failure keeps the save lock and exposes a retry', async t => {
  const firstRefresh = Promise.withResolvers()
  const { click, locked, button } = await syncEditor(t, {
    api: (path, init) => init.method === 'POST'
      ? { provider_id: 7, phase: 'done', result: null, error: 'runtime refresh failed' }
      : null,
    refresh: async () => firstRefresh.promise,
  })
  await click('providerModelSyncNow')
  await locked()
  await act(async () => {
    firstRefresh.reject(new Error('offline'))
    await Promise.resolve()
    await Promise.resolve()
  })
  assert.notEqual(button('retry').disabled, true)
  assert.equal(button('providerModelSyncNow').disabled, true)
})

test('a hanging post-sync workspace reread returns to a recoverable retry state', async t => {
  const refresh = Promise.withResolvers()
  const isolatedProvider = { ...provider, id: 405 }
  const { click, button, locked } = await syncEditor(t, {
    provider: isolatedProvider,
    api: (path, init) => init.method === 'POST'
      ? { ...done(['server']), provider_id: isolatedProvider.id }
      : null,
    run: () => refresh.promise,
  })
  await click('providerModelSyncNow')
  await locked()
  await act(async () => t.mock.timers.tick(15_000))
  assert.notEqual(button('retry').disabled, true)
  assert.equal(button('providerModelSyncNow').disabled, true)
})

test('reopening a provider while its sync is polling resumes the lock and latest job', async t => {
  const { click, render, submit, saves, first } = await syncEditor(t, {
    api: (path, init) => {
      if (init.method === 'POST') return running
      return done(['a', 'b'])
    },
  })
  await click('providerModelSyncNow')
  await render({ open: false })
  await render({ open: true })
  assert.equal(first('DialogActions').disabled, true)
  await act(async () => t.mock.timers.tick(1500))
  await act(submit)
  assert.deepEqual(saves, [['a', 'b']])
})

test('reopening after an ambiguous sync start polls and reconciles the provider baseline', async t => {
  const isolatedProvider = { ...provider, id: 107 }
  const { click, render, tick, submit, saves } = await syncEditor(t, {
    provider: isolatedProvider,
    api: (path, init) => {
      if (init.method === 'POST') throw new Error('response lost')
      return null
    },
    refresh: async () => [{ ...isolatedProvider, modelsList: ['server'] }],
  })
  await click('providerModelSyncNow')
  await render({ open: false })
  await render({ open: true })
  await tick()
  await act(submit)
  assert.deepEqual(saves, [['server']])
})
