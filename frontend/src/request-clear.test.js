import assert from 'node:assert/strict'
import { test } from 'node:test'
import { isClearJob, isSynchronousClear } from './request-clear.ts'

const started = { id: 'first', started_at: '2026-01-01T00:00:00Z', phase: 'deleting', deleted_rows: 0 }

test('only an empty DELETE response represents the legacy synchronous clear', () => {
  assert.equal(isSynchronousClear({}), true)
  for (const value of [null, [], started, { phase: 'unknown' }]) assert.equal(isSynchronousClear(value), false)
})

test('only the original job can report a terminal result', () => {
  const done = { ...started, phase: 'done', deleted_rows: 250 }
  assert.ok(isClearJob(done, started))
  assert.ok(isClearJob({ ...started, phase: 'failed', deleted_rows: 100 }, started))
  for (const value of [null, {}, { ...done, id: 'other' }, { ...done, phase: 'unknown' }]) {
    assert.equal(isClearJob(value, started), false)
  }
  const old = { ...started, id: undefined }
  assert.ok(isClearJob({ ...old, phase: 'done' }, old))
  assert.equal(isClearJob({ ...old, started_at: 'later' }, old), false)
})
