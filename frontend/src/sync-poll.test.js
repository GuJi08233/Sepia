import assert from 'node:assert/strict'
import test from 'node:test'
import { pollSyncJob } from './sync-poll.ts'

function follow(t, answers) {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const events = []
  let reads = 0
  const stop = pollSyncJob(async () => {
    const answer = answers[reads++]
    if (answer instanceof Error) throw answer
    return answer
  }, (job) => {
    events.push(job)
    return job === 'running'
  }, () => events.push('unknown'))
  const tick = async () => {
    t.mock.timers.tick(1500)
    await new Promise((resolve) => setImmediate(resolve))
  }
  return { events, reads: () => reads, stop, tick }
}

test('a missing sync snapshot unlocks the UI without settling a successful job', async (t) => {
  const poll = follow(t, [null])
  await poll.tick()
  await poll.tick()
  assert.deepEqual(poll.events, ['unknown'])
  assert.equal(poll.reads(), 1)
})

test('sync polling retries temporary failures and resets the limit on progress', async (t) => {
  const failure = new Error('503')
  const poll = follow(t, [failure, failure, 'running', failure, 'done'])
  for (let i = 0; i < 6; i++) await poll.tick()
  assert.deepEqual(poll.events, ['running', 'done'])
  assert.equal(poll.reads(), 5)
})

test('three consecutive sync read errors release the job and stop polling', async (t) => {
  const poll = follow(t, Array(3).fill(new Error('503')))
  for (let i = 0; i < 4; i++) await poll.tick()
  assert.deepEqual(poll.events, ['unknown'])
  assert.equal(poll.reads(), 3)
})

test('stopping polling during cancellation discards an in-flight read', async (t) => {
  const pending = Promise.withResolvers()
  const poll = follow(t, [pending.promise])
  await poll.tick()
  poll.stop()
  pending.resolve('running')
  await poll.tick()
  assert.deepEqual(poll.events, [])
  assert.equal(poll.reads(), 1)
})

test('a bounded poll backs off after repeated failures and clears the deadline on recovery', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  let reads = 0
  const events = []
  pollSyncJob(async () => {
    if (++reads <= 3) throw new Error('offline')
    return 'done'
  }, job => { events.push(job); return false }, reason => events.push(reason), 60_000)
  for (const delay of [1500, 1500, 1500, 1500]) {
    t.mock.timers.tick(delay)
    await new Promise(resolve => setImmediate(resolve))
  }
  assert.equal(reads, 3)
  t.mock.timers.tick(10_000)
  await new Promise(resolve => setImmediate(resolve))
  t.mock.timers.tick(60_000)
  assert.deepEqual(events, ['done'])
})
