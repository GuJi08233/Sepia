import assert from 'node:assert/strict'
import test from 'node:test'
import { ApiError } from './api.ts'
import { translations } from './i18n.ts'
import { nextInstallPoll, reportInstallReloadFailure } from './plugin-install.ts'
import { translate } from './translation.ts'

const job = { startedAt: '2026-01-01T00:00:00Z', phase: 'validating', error: '' }

test('a replacement install stops tracking immediately regardless of its phase', () => {
  for (const phase of ['validating', 'done', 'failed']) {
    const other = { ...job, startedAt: '2026-01-01T00:00:01Z', phase }
    assert.equal(nextInstallPoll(job, other, 0), null)
  }
})

test('three consecutive empty polls stop tracking', () => {
  assert.deepEqual(nextInstallPoll(job, null, 0), { job, emptyPolls: 1 })
  assert.deepEqual(nextInstallPoll(job, null, 1), { job, emptyPolls: 2 })
  assert.equal(nextInstallPoll(job, null, 2), null)
})

test('a matching install after empty polls resets the count and keeps its result', () => {
  for (const phase of ['migrating', 'done', 'failed']) {
    const next = { ...job, phase, error: phase === 'failed' ? 'migration failed' : '' }
    assert.deepEqual(nextInstallPoll(job, next, 2), { job: next, emptyPolls: 0 })
  }
})

const t = (key, values) => translate(translations, 'English', key, values)
const reloadError = 'plugin stored, reload failed: invalid bundle'
const saved = t('pluginInstallReloadFailed', { message: 'invalid bundle' })

test('closing the install dialog during polling still shows the saved toast before refresh', async () => {
  const events = []
  const pending = Promise.withResolvers()
  const result = reportInstallReloadFailure(reloadError, {
    t,
    setInstallFailure() {}, // The dialog was closed while polling.
    notify: message => events.push(message),
    refresh: (...args) => {
      events.push(args)
      return pending.promise
    },
  })
  assert.deepEqual(events, [saved, [undefined, ['plugins'], { background: true }]])
  pending.resolve()
  await result
  assert.equal(events.length, 2)
})

test('a plugin list 500 preserves the saved result in both the latest toast and the dialog', async () => {
  let dialog
  const toasts = []
  await reportInstallReloadFailure(reloadError, {
    t,
    setInstallFailure: message => { dialog = message },
    notify: message => toasts.push(message),
    refresh: async () => { throw new ApiError('list unavailable', 500) },
  })
  assert.equal(dialog, saved)
  assert.deepEqual(toasts, [saved, `${saved} ${t('pluginListRefreshFailed', { message: 'list unavailable' })}`])
})
