import assert from 'node:assert/strict'
import test from 'node:test'
import { ApiError } from './api.ts'
import { act, component, tick } from './component-test.js'

const mount = component('./views/PluginsView.tsx', 'PluginsView')
const job = { plugin_id: 'example/a', started_at: 'first', phase: 'validating' }
const done = { ...job, phase: 'done' }
const offline = new TypeError('offline')
const unavailable = new ApiError('unavailable', 503)

async function install(t, reads, { accepted = job, reload = async () => {} } = {}) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'] })
  const calls = { uploads: 0, reads: [], lists: [], notices: [] }
  const workspace = {
    plugins: [], session: { role: 'admin', can_edit: true },
    notify: message => calls.notices.push(message),
    refresh: async (...args) => { calls.lists.push(args); await reload() },
  }
  const view = await mount(t, {
    workspace,
    api: async (path, options) => {
      if (options.method === 'POST') {
        if (path.endsWith('/install/preview')) return preview
        calls.uploads++
        if (accepted instanceof Error) throw accepted
        return accepted
      }
      calls.reads.push({ path, signal: options.signal, cache: options.cache })
      const next = reads.shift()
      if (next instanceof Error) throw next
      return next
    },
  })
  await act(view.first('SectionHeading').action.props.onClick)
  await act(() => view.first('input').onChange({ target: { files: [new File([], 'example.zip')] } }))
  const submit = () => view.first('form').onSubmit({ preventDefault() {} })
  await act(submit)
  await act(submit)
  return { ...view, calls, workspace, submit, alert: () => view.all('p').find(p => p.role === 'alert')?.children }
}

const background = [undefined, ['plugins'], { background: true }]
// The console previews a package before installing it, so the form is
// submitted twice and only the preview endpoint answers the first one.
const preview = { id: 'example/a', name: 'Example', version: '1.0.0', enabled: false, permissions: [], http_origins: [], sha256: 'abc' }

test('retry only the per-plugin GET while the same installation stays locked', async t => {
  const { first, calls, submit } = await install(t, [offline, { ...job, phase: 'storing' }, unavailable, done])
  await tick(t, 1500)
  assert.ok(first('DialogActions').disabled)
  assert.deepEqual(calls.notices, [])
  await act(submit)
  await tick(t, 1500)
  assert.equal(first('DialogActions').label, 'pluginInstallPhaseStoring')
  await tick(t, 1500)
  await tick(t, 1500)
  assert.equal(calls.uploads, 1)
  assert.equal(calls.reads.length, 4)
  for (const read of calls.reads) {
    assert.equal(read.path, '/api/v1/plugins/install?plugin_id=example%2Fa')
    assert.equal(read.cache, 'no-store')
  }
  assert.deepEqual(calls.lists, [background])
  assert.deepEqual(calls.notices, ['pluginInstalled'])
  assert.equal(first('Modal'), undefined)
})

for (const [reason, sequence] of [
  ['replaced', [{ ...done, started_at: 'second' }]],
  ['other plugin', [{ ...done, plugin_id: 'other' }]],
  ['empty and interrupted', [null, offline, null, unavailable, null]],
  ['offline', Array(4).fill(offline)],
  ['forbidden', [new ApiError('forbidden', 403)]],
]) {
  test(reason + ' stays unknown even when background refresh fails', async t => {
    const { calls, alert } = await install(t, [...sequence, done], { reload: async () => { throw offline } })
    for (let i = 0; i <= sequence.length; ++i) await tick(t, 1500)
    assert.equal(calls.reads.length, sequence.length)
    assert.equal(calls.uploads, 1)
    assert.deepEqual(calls.notices, ['pluginInstallStatusUnknown'])
    assert.deepEqual(calls.lists, [background])
    assert.equal(alert(), undefined)
  })
}

test('an upgrade that failed before commit shows the previous-version explanation', async t => {
  const { calls, alert, first } = await install(t, [{ ...job, phase: 'failed', committed: false, from_version: '0.9.0' }])
  await tick(t, 1500)
  assert.equal(alert(), 'pluginInstallFailed pluginInstallPreviousKept')
  assert.equal(first('DialogActions').disabled, false)
  assert.deepEqual(calls.notices, [])
  assert.deepEqual(calls.lists, [])
})

test('a committed install with a failed reload shows the reload error and refreshes the list', async t => {
  const { calls, alert } = await install(t, [
    { ...job, phase: 'failed', committed: true, failed_phase: 'reloading', version: '1.0.0' },
  ])
  await tick(t, 1500)
  assert.equal(alert(), 'pluginInstallReloadFailed')
  assert.deepEqual(calls.lists, [[undefined, ['plugins']]])
  assert.deepEqual(calls.notices, [])
})

test('a confirmed install with stale list still closes the upload form', async t => {
  const { calls, first } = await install(t, [done], { reload: async () => { throw offline } })
  await tick(t, 1500)
  assert.deepEqual(calls.notices, ['pluginInstalledRefreshFailed'])
  assert.deepEqual(calls.lists, [background])
  assert.equal(first('Modal'), undefined)
})

test('older gateways can finish synchronously without a status request', async t => {
  const { calls } = await install(t, [], { accepted: { id: 'example', version: '1' } })
  assert.deepEqual(calls.notices, ['pluginInstalled'])
  assert.equal(calls.reads.length, 0)
})

test('busy remains a specific refusal and does not start a poll', async t => {
  const { calls, first } = await install(t, [], { accepted: new ApiError('busy', 409, 'plugin_install_busy') })
  assert.deepEqual(calls.notices, ['pluginInstallBusy'])
  assert.equal(first('DialogActions').disabled, false)
  assert.equal(calls.reads.length, 0)
})

test('unmount aborts an active GET and retires late responses', async t => {
  const read = Promise.withResolvers()
  const { calls, unmount } = await install(t, [read.promise])
  await tick(t, 1500)
  await unmount()
  await act(() => read.resolve(done))
  assert.ok(calls.reads[0].signal?.aborted)
  assert.deepEqual(calls.notices, [])
  assert.deepEqual(calls.lists, [])
})

test('a late list response after unmount stays silent', async t => {
  const list = Promise.withResolvers()
  const { calls, unmount } = await install(t, [done], { reload: () => list.promise })
  await tick(t, 1500)
  assert.equal(calls.lists.length, 1)
  await unmount()
  await act(() => list.resolve())
  assert.deepEqual(calls.notices, [])
})

test('a late synchronous acceptance after unmount cannot trigger a refresh', async t => {
  const post = Promise.withResolvers()
  const { calls, unmount } = await install(t, [], { accepted: post.promise })
  await unmount()
  await act(() => post.resolve({ id: 'example', version: '1' }))
  assert.deepEqual(calls.lists, [])
  assert.deepEqual(calls.notices, [])
})

test('the legacy unscoped job endpoint still works without a plugin ID', async t => {
  const { calls } = await install(t, [{ ...done, plugin_id: undefined }], { accepted: { ...job, plugin_id: undefined } })
  await tick(t, 1500)
  assert.equal(calls.reads[0].path, '/api/v1/plugins/install')
  assert.deepEqual(calls.notices, ['pluginInstalled'])
})

test('tracking expires even when the last snapshot showed progress', async t => {
  const { calls, first } = await install(t, [job, done])
  await tick(t, 1500)
  await tick(t, 178_500)
  assert.equal(calls.reads.length, 1)
  assert.deepEqual(calls.notices, ['pluginInstallStatusUnknown'])
  assert.equal(first('DialogActions').disabled, false)
})

test('losing management access retires the poll across a later permission grant', async t => {
  const { calls, render, workspace, first } = await install(t, [done])
  workspace.session.can_edit = false
  await render()
  workspace.session.can_edit = true
  await render()
  await tick(t, 1500)
  assert.equal(first('Modal'), undefined)
  assert.equal(calls.reads.length, 0)
  assert.deepEqual(calls.notices, [])
})
