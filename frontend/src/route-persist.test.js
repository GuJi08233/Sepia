import assert from 'node:assert/strict'
import test from 'node:test'
import { ApiError } from './api.ts'
import { RouteUpdateQueue } from './route-persist.ts'

const route = {
  id: 7,
  slug: 'smart',
  name: 'Smart',
  description: '',
  strategy: 'weighted',
  active: true,
  maxAttempts: null,
  requests: '12',
  patterns: ['*'],
  listMembers: false,
  isDefault: false,
  headers: [],
  paramReplace: [],
  promptReplace: [],
  paramDefaults: [],
  candidates: [
    { id: '7-0', provider: 'Alpha', model: 'model-a', enabled: true, weight: 1 },
    { id: '7-1', provider: 'Beta', model: 'model-b', enabled: true, weight: 2 },
  ],
}

function deferred() {
  let resolve
  let reject
  const promise = new Promise((settle, fail) => {
    resolve = settle
    reject = fail
  })
  return { promise, resolve, reject }
}

const silentError = () => {}

test('consecutive form saves commit in order and only the latest submit closes the form', async () => {
  const first = deferred()
  const second = deferred()
  const reloading = deferred()
  const started = []
  const committed = []
  const completed = []
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      started.push(next.name)
      if (next.name === 'V1') await first.promise
      committed.push(next.name)
      if (next.name === 'V2') second.resolve()
    },
    reload: () => reloading.promise,
  })

  queue.enqueue(route, { ...route, name: 'V1' }, () => completed.push('V1'))
  queue.enqueue(route, { ...route, name: 'V2' }, () => completed.push('V2'))
  assert.deepEqual(started, ['V1'])
  assert.deepEqual(committed, [])
  assert.deepEqual(completed, [])

  first.resolve()
  await second.promise
  assert.deepEqual(started, ['V1', 'V2'])
  assert.deepEqual(committed, ['V1', 'V2'])
  assert.deepEqual(completed, [])
  reloading.resolve()
  await queue.whenIdle()
  assert.deepEqual(completed, ['V2'])
})

for (const status of [400, 503, 'offline', 401, 403]) {
  test(`a later page's complete submission survives PUT ${status} unless access is denied`, async () => {
    const first = deferred()
    const reading = deferred()
    const readback = deferred()
    const calls = []
    const errors = []
    const closed = []
    let stored = route
    let active = 0
    let peak = 0
    const queue = new RouteUpdateQueue({
      save: async (next) => {
        calls.push(`PUT ${next.name}`)
        peak = Math.max(peak, ++active)
        try {
          if (next.name === 'Earlier') await first.promise
          stored = next
        } finally {
          active--
        }
      },
      reload: async () => {
        calls.push(`GET ${stored.name}`)
        reading.resolve()
        await readback.promise
        queue.sync([stored])
      },
      onError: (cause, name) => errors.push([cause, name]),
    })
    queue.enqueue(route, { ...route, name: 'Earlier' }, () => closed.push('Earlier'))
    const reopened = queue.peek(route)
    queue.enqueue(reopened, { ...reopened, name: 'Later' }, (failed) => closed.push(['Later', failed]))
    assert.deepEqual(calls, ['PUT Earlier'])
    const cause = status === 'offline' ? new TypeError('Failed to fetch') : new ApiError('Earlier rejected', status)
    first.reject(cause)
    await reading.promise
    const denied = status === 401 || status === 403
    assert.deepEqual(calls, ['PUT Earlier', 'GET Smart'])
    assert.equal(queue.peek(route).name, denied ? 'Smart' : 'Later')
    assert.deepEqual(closed, [])
    readback.resolve()
    await queue.whenIdle()
    assert.deepEqual(calls, denied ? ['PUT Earlier', 'GET Smart'] : ['PUT Earlier', 'GET Smart', 'PUT Later', 'GET Later'])
    assert.equal(peak, 1)
    assert.deepEqual(errors, [[cause, 'Earlier']])
    assert.equal(queue.overlays().size, 0)
    assert.equal(stored.name, denied ? 'Smart' : 'Later')
    assert.deepEqual(closed, denied ? [] : [['Later', true]])
  })
}

for (const status of [503, 401, 403]) {
  test(`after a failed write, recovery GET ${status} preserves FIFO only while authorized`, async () => {
    const first = deferred()
    const saved = []
    const errors = []
    const closed = []
    const queue = new RouteUpdateQueue({
      save: async (next) => {
        saved.push(next.name)
        if (saved.length === 1) await first.promise
      },
      reload: async () => {
        if (saved.length === 1) throw new ApiError('read failed', status)
      },
      onError: (cause) => errors.push(cause.message),
    })
    for (const name of ['Earlier', 'Middle', 'Later']) {
      queue.enqueue(route, { ...route, name }, () => closed.push(name))
    }
    first.reject(new ApiError('Earlier rejected', 400))
    await queue.whenIdle()
    assert.deepEqual(saved, status === 503 ? ['Earlier', 'Middle', 'Later'] : ['Earlier'])
    assert.deepEqual(closed, status === 503 ? ['Later'] : [])
    assert.deepEqual(errors, ['Earlier rejected', 'read failed'])
    assert.equal(queue.overlays().size, 0)
  })
}

test('a card patch alone cannot replay a failed form', async () => {
  const first = deferred()
  const saved = []
  let closed = false
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saved.push(next.name)
      if (saved.length === 1) await first.promise
    },
    reload: async () => {},
  })
  queue.enqueue(route, { ...route, name: 'Earlier' }, () => { closed = true })
  queue.enqueue(route, { maxAttempts: 3 })
  first.reject(new ApiError('Earlier rejected', 400))
  await queue.whenIdle()
  assert.deepEqual(saved, ['Earlier'])
  assert.equal(queue.peek(route), route)
  assert.equal(closed, false)
})

for (const failed of [true, false]) {
  test(`a new page's Later submission survives the earlier successful PUT's ${failed ? 'failed' : 'successful'} readback`, async () => {
    const reading = deferred()
    const earlierRead = deferred()
    const laterRead = deferred()
    const reconciling = deferred()
    const calls = []
    const errors = []
    const closed = []
    let stored = route
    const queue = new RouteUpdateQueue({
      save: async (next) => {
        calls.push(`PUT ${next.name}`)
        stored = next
      },
      reload: async () => {
        calls.push(`GET ${stored.name}`)
        if (stored.name === 'Earlier') {
          reading.resolve()
          await earlierRead.promise
        } else {
          reconciling.resolve()
          await laterRead.promise
        }
        queue.sync([stored])
      },
      onError: (cause) => errors.push(cause.message),
    })
    queue.enqueue(route, { ...route, name: 'Earlier' }, () => closed.push('Earlier'))
    await reading.promise
    const reopened = queue.peek(route)
    queue.enqueue(reopened, { ...reopened, name: 'Later' }, () => closed.push('Later'))
    assert.deepEqual(calls, ['PUT Earlier', 'GET Earlier'])
    if (failed) earlierRead.reject(new Error('read offline'))
    else earlierRead.resolve()
    await reconciling.promise
    assert.deepEqual(calls, ['PUT Earlier', 'GET Earlier', 'PUT Later', 'GET Later'])
    assert.equal(queue.peek(route).name, 'Later')
    assert.deepEqual(closed, [])
    laterRead.resolve()
    await queue.whenIdle()
    assert.equal(stored.name, 'Later')
    assert.deepEqual(closed, ['Later'])
    assert.deepEqual(errors, failed ? ['read offline'] : [])
    assert.equal(queue.overlays().size, 0)
  })
}

for (const status of [401, 403, 503]) {
  test(`readback HTTP ${status} only stops queued form writes when access is denied`, async () => {
    const reading = deferred()
    const read = deferred()
    const saved = []
    const closed = []
    const queue = new RouteUpdateQueue({
      save: async (next) => { saved.push(next.name) },
      reload: async () => {
        if (saved.length === 1) {
          reading.resolve()
          await read.promise
        }
      },
    })
    queue.enqueue(route, { name: 'First' }, () => closed.push('First'))
    await reading.promise
    queue.enqueue(route, { name: 'Second' }, () => closed.push('Second'))
    queue.enqueue(route, { name: 'Third' }, () => closed.push('Third'))
    read.reject(new ApiError('read failed', status))
    await queue.whenIdle()
    assert.deepEqual(saved, status === 503 ? ['First', 'Second', 'Third'] : ['First'])
    assert.deepEqual(closed, status === 503 ? ['Third'] : [])
    assert.equal(queue.overlays().size, 0)
  })
}

test('form submissions behind a card reorder retain its order and are sent FIFO', async () => {
  const card = deferred()
  const saves = []
  let closed = false
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saves.push([next.name, next.candidates.map((item) => item.id)])
      if (saves.length === 1) await card.promise
    },
    reload: async () => {},
  })
  queue.enqueue(route, { candidates: [...route.candidates].reverse() })
  const editing = queue.peek(route)
  queue.enqueue(editing, { ...editing, name: 'V1' }, () => { closed = true })
  queue.enqueue(editing, { ...editing, name: 'V2' }, () => { closed = true })
  assert.equal(saves.length, 1)
  assert.equal(closed, false)
  card.resolve()
  await queue.whenIdle()
  assert.deepEqual(saves, ['Smart', 'V1', 'V2'].map((name) => [name, ['7-1', '7-0']]))
  assert.equal(closed, true)
})

test('a failed follow-up save reports the error without closing the form for the earlier success', async () => {
  const errors = []
  let stored = route
  let closed = false
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      if (next.name === 'V2') throw new Error('rejected')
      stored = next
    },
    reload: async () => {},
    onError: (cause) => errors.push(cause.message),
  })
  const close = () => { closed = true }
  queue.enqueue(route, { ...route, name: 'V1' }, close)
  queue.enqueue(route, { ...route, name: 'V2' }, close)
  await queue.whenIdle()
  assert.deepEqual(errors, ['rejected'])
  assert.equal(closed, false)
  assert.equal(queue.overlays().size, 0)
  assert.equal(stored.name, 'V1')

  // A retry can match the original form values even though V1 was committed.
  queue.enqueue(route, route, close)
  assert.equal(closed, false)
  await queue.whenIdle()
  assert.equal(stored.name, route.name)
  assert.equal(closed, true)
})

test('serializes and coalesces same-route edits from the latest pending state', async () => {
  const firstSave = deferred()
  let firstStarted
  const started = new Promise((resolve) => { firstStarted = resolve })
  const saves = []
  const reloads = []
  const overlays = []
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saves.push(next)
      if (saves.length === 1) {
        firstStarted()
        await firstSave.promise
      }
    },
    reload: async () => { reloads.push(true) },
    onChange: (next) => { overlays.push(next) },
    onError: silentError,
  })

  // Blur on the weight input.
  queue.enqueue(route, (latest) => ({
    candidates: latest.candidates.map((candidate) =>
      candidate.id === '7-0' ? { ...candidate, weight: 5 } : candidate,
    ),
  }))
  await started
  assert.equal(saves.length, 1)
  assert.equal(saves[0].candidates[0].weight, 5)

  // Move candidate while the first PUT is still pending; the move builds from
  // the pending weight edit, not the old route object from render.
  queue.enqueue(route, (latest) => {
    const list = latest.candidates
    assert.equal(list[0].weight, 5)
    const next = [...list]
    const [moved] = next.splice(1, 1)
    next.unshift(moved)
    return { candidates: next }
  })
  // A third edit while pending coalesces into the same follow-up save.
  queue.enqueue(route, { maxAttempts: 2 })
  assert.equal(saves.length, 1)

  const pending = queue.peek(route)
  assert.equal(pending.candidates[0].id, '7-1')
  assert.equal(pending.candidates[1].weight, 5)
  assert.equal(pending.maxAttempts, 2)

  firstSave.resolve()
  await queue.whenIdle()

  assert.equal(saves.length, 2)
  assert.equal(saves[0].candidates[0].id, '7-0')
  assert.equal(saves[0].candidates[0].weight, 5)
  assert.equal(saves[1].candidates[0].id, '7-1')
  assert.equal(saves[1].candidates[1].weight, 5)
  assert.equal(saves[1].maxAttempts, 2)
  assert.equal(reloads.length, 1)
  assert.equal(queue.overlays().size, 0)
  assert.equal(overlays.at(-1).size, 0)
})

test('reverting an edit while its first save refreshes keeps the final choice', async () => {
  const first = deferred()
  const saved = []
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saved.push(next.active)
      if (saved.length === 1) await first.promise
    },
    reload: async () => {},
  })
  queue.enqueue(route, { active: false })
  queue.enqueue(route, { active: true })
  queue.sync([{ ...route, active: false }])
  first.resolve()
  await queue.whenIdle()
  assert.deepEqual(saved, [false, true])
})
test('server refresh rebases pending edits without losing them or newer server fields', async () => {
  const firstSave = deferred()
  const saves = []
  let reloads = 0
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saves.push(next)
      if (saves.length === 1) await firstSave.promise
    },
    reload: async () => { reloads++ },
    onError: silentError,
  })

  queue.enqueue(route, {
    candidates: route.candidates.map((candidate) =>
      candidate.id === '7-0' ? { ...candidate, weight: 6 } : candidate,
    ),
  })
  assert.equal(saves.length, 1)

  // An unrelated server refresh (rename/description) lands while the first PUT
  // is pending. Pending candidate edits must survive the rebase.
  const synced = queue.sync([{ ...route, name: 'Renamed remotely', description: 'server note' }])
  assert.equal(synced.get(7).name, 'Renamed remotely')
  assert.equal(synced.get(7).description, 'server note')
  assert.equal(synced.get(7).candidates[0].weight, 6)

  // A later edit applies on top of the rebased pending state.
  queue.enqueue(route, (latest) => {
    assert.equal(latest.name, 'Renamed remotely')
    return { candidates: [...latest.candidates].reverse() }
  })

  firstSave.resolve()
  await queue.whenIdle()
  assert.equal(saves.length, 2)
  assert.equal(saves[1].name, 'Renamed remotely')
  assert.equal(saves[1].description, 'server note')
  assert.equal(saves[1].candidates[0].id, '7-1')
  assert.equal(saves[1].candidates[1].weight, 6)
  assert.equal(reloads, 1)
  assert.equal(queue.overlays().size, 0)
})

test('a failed route save drops optimistic edits and re-reads the authoritative route', async () => {
  let error
  let overlays = new Map()
  let reloads = 0
  const saves = []
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saves.push(next)
      if (saves.length === 1) throw new Error('route rejected')
    },
    reload: async () => { reloads++ },
    onChange: (next) => { overlays = next },
    onError: (cause) => { error = cause },
  })

  queue.enqueue(route, {
    candidates: route.candidates.map((candidate) =>
      candidate.id === '7-0' ? { ...candidate, weight: 9 } : candidate,
    ),
  })
  assert.equal(overlays.get(7).candidates[0].weight, 9)
  await queue.whenIdle()

  assert.equal(error.message, 'route rejected')
  assert.equal(reloads, 1)
  assert.equal(overlays.size, 0)
  assert.equal(queue.peek(route).candidates[0].weight, 1)

  // After the reload, the next edit starts from the authoritative route rather
  // than resurrecting the failed optimistic weight.
  const reloaded = { ...route, name: 'Reloaded' }
  queue.enqueue(reloaded, (latest) => {
    assert.equal(latest.name, 'Reloaded')
    return {
      candidates: latest.candidates.map((candidate) =>
        candidate.id === '7-1' ? { ...candidate, weight: 4 } : candidate,
      ),
    }
  })
  await queue.whenIdle()
  assert.equal(saves.length, 2)
  assert.equal(saves[1].name, 'Reloaded')
  assert.equal(saves[1].candidates[0].weight, 1)
  assert.equal(saves[1].candidates[1].weight, 4)
  assert.equal(reloads, 2)
  assert.equal(overlays.size, 0)
})

test('a failed reconciliation is reported as a failed path instead of being swallowed', async () => {
  const errors = []
  const queue = new RouteUpdateQueue({
    save: async () => { throw new Error('put offline') },
    reload: async () => { throw new Error('read offline') },
    onError: (cause) => errors.push(cause.message),
  })
  queue.enqueue(route, { name: 'Draft' })
  await queue.whenIdle()
  assert.deepEqual(errors, ['put offline', 'read offline'])
  assert.equal(queue.overlays().size, 0)
  assert.equal(queue.peek(route).name, 'Smart')
})

test('one route queue keeps FIFO ordering when a page subscriber is replaced', async () => {
  const oldPut = deferred()
  const saves = []
  const queue = new RouteUpdateQueue({
    save: async (next) => {
      saves.push(next.name)
      if (saves.length === 1) await oldPut.promise
    },
    reload: async () => {},
  })
  queue.enqueue(route, { name: 'Old page' })
  // A new RoutingView instance subscribes to the same workspace queue and
  // submits before the old PUT has answered.
  queue.enqueue({ ...route, name: 'Old page' }, { name: 'New page' })
  assert.deepEqual(saves, ['Old page'])
  oldPut.resolve()
  await queue.whenIdle()
  assert.deepEqual(saves, ['Old page', 'New page'])
})

test('no-op edits do not schedule a route save or leave an overlay behind', async () => {
  let saves = 0
  const queue = new RouteUpdateQueue({
    save: async () => { saves++ },
    reload: async () => {},
    onError: silentError,
  })
  queue.enqueue(route, { name: route.name })
  queue.enqueue(route, (latest) => ({
    candidates: latest.candidates.map((candidate) => ({ ...candidate })),
  }))
  await queue.whenIdle()
  assert.equal(saves, 0)
  assert.equal(queue.overlays().size, 0)
  assert.equal(queue.peek(route), route)
})

for (const status of ['offline', 503, 200, 401, 403]) {
  test(`a second card reorder waits for the first readback (${status}) and stops only on access denial`, async () => {
    const started = deferred()
    const read = deferred()
    const [a, b] = route.candidates
    const c = { ...b, id: '7-2', model: 'model-c' }
    let server = { ...route, candidates: [a, b, c] }
    let page = server
    const calls = []
    const errors = []
    const order = (value) => value.candidates.map(({ model }) => model.at(-1)).join()
    const queue = new RouteUpdateQueue({
      save: async (next) => {
        calls.push(`PUT ${order(next)}`)
        server = next
      },
      reload: async () => {
        calls.push(`GET ${order(server)}`)
        if (calls.length === 2) {
          started.resolve()
          await read.promise
        }
        page = server
        queue.sync([page])
      },
      onError: (cause) => errors.push(cause.status ?? cause.message),
    })
    queue.enqueue(page, { candidates: [b, a, c] })
    await started.promise
    queue.enqueue(page, { candidates: [b, c, a] })
    assert.equal(order(queue.peek(page)), 'b,c,a')
    assert.deepEqual(calls, ['PUT b,a,c', 'GET b,a,c'])
    if (status === 200) read.resolve()
    else read.reject(status === 'offline' ? new Error(status) : new ApiError('read failed', status))
    await queue.whenIdle()
    assert.deepEqual(errors, status === 200 ? [] : [status])
    assert.equal(queue.overlays().size, 0)
    if (status === 401 || status === 403) {
      assert.deepEqual(calls, ['PUT b,a,c', 'GET b,a,c'])
      assert.equal(order(server), 'b,a,c')
    } else {
      assert.deepEqual(calls, ['PUT b,a,c', 'GET b,a,c', 'PUT b,c,a', 'GET b,c,a'])
      assert.equal(order(server), 'b,c,a')
      assert.equal(order(queue.peek(page)), 'b,c,a')
    }
  })
}

test('a committed route survives a failed refresh until the next authoritative snapshot', async () => {
  const errors = []
  let visible
  let closed = false
  const queue = new RouteUpdateQueue({
    save: async () => {},
    reload: async () => { throw new Error('read offline') },
    onChange: overlays => { visible = overlays },
    onError: cause => errors.push(cause.message),
  })
  queue.enqueue(route, { ...route, name: 'Saved' }, () => { closed = true })
  await queue.whenIdle()
  assert.deepEqual(errors, ['read offline'])
  assert.equal(closed, false)
  assert.equal(visible.get(route.id).name, 'Saved')
  assert.equal(queue.peek(route).name, 'Saved')
  const authoritative = { ...route, name: 'Normalized' }
  queue.sync([authoritative])
  assert.equal(visible.size, 0)
  assert.equal(queue.peek(authoritative), authoritative)
})

test('a later edit uses the last successful write even after read and subsequent write failures', async () => {
  const names = []
  const queue = new RouteUpdateQueue({
    save: async next => {
      names.push(next.name)
      if (names.length === 2) throw new Error('rejected')
    },
    reload: async () => { if (names.length < 3) throw new Error('offline') },
  })
  queue.enqueue(route, { name: 'Saved' })
  await queue.whenIdle()
  queue.enqueue(route, { name: 'Rejected' })
  await queue.whenIdle()
  assert.equal(queue.peek(route).name, 'Saved')
  queue.enqueue(route, { active: false })
  await queue.whenIdle()
  assert.deepEqual(names, ['Saved', 'Rejected', 'Saved'])
  assert.equal(queue.overlays().size, 0)
})

test('lost access during readback drops saved overlays', async () => {
  const queue = new RouteUpdateQueue({
    save: async () => {},
    reload: async () => { throw new ApiError('denied', 403) },
  })
  queue.enqueue(route, { active: false })
  await queue.whenIdle()
  assert.equal(queue.overlays().size, 0)
})

test('delete drains only its route, including queued form and toggle writes, and rejects late edits', async () => {
  const put = deferred()
  const other = deferred()
  const deleting = deferred()
  const finish = deferred()
  const calls = []
  const queue = new RouteUpdateQueue({
    save: async (next, changes) => {
      if (next.id !== route.id) return other.promise
      calls.push(Object.keys(changes).length === 1 && 'active' in changes ? 'enabled' : next.name)
      if (calls.length === 1) await put.promise
    },
    reload: async () => { calls.push('reload') },
  })
  queue.enqueue({ ...route, id: 99 }, { active: false })
  queue.enqueue(route, { name: 'First' })
  queue.enqueue(route, { name: 'Form' }, () => {})
  queue.enqueue(route, { active: false })
  const removed = queue.remove(route.id, async () => {
    calls.push('DELETE')
    deleting.resolve()
    await finish.promise
  })
  queue.enqueue(route, { name: 'Too late' })
  assert.equal(await queue.remove(route.id, assert.fail), false)
  assert.deepEqual(calls, ['First'])
  put.resolve()
  await deleting.promise
  queue.enqueue(route, { active: true })
  assert.deepEqual(calls, ['First', 'Form', 'enabled', 'reload', 'DELETE'])
  finish.resolve()
  assert.equal(await removed, true)
  queue.enqueue(route, { name: 'Stale handler' })
  await queue.whenIdle(route.id)
  assert.equal(queue.overlays().has(route.id), false)
  assert.equal(queue.isDeleted(route.id), true)
  assert.equal(calls.at(-1), 'DELETE')
  other.resolve()
  await queue.whenIdle()
})

test('failed deletion permits another edit while successful deletion retires unrefreshed saves', async () => {
  const saved = []
  const queue = new RouteUpdateQueue({
    save: async next => { saved.push(next.name) },
    reload: async () => { throw new Error('read offline') },
  })
  queue.enqueue(route, { name: 'Committed' })
  await assert.rejects(queue.remove(route.id, async () => { throw new Error('in use') }), /in use/)
  assert.equal(queue.isDeleting(route.id), false)
  assert.equal(queue.peek(route).name, 'Committed')
  queue.enqueue(route, { active: false })
  await queue.remove(route.id, async () => {})
  assert.deepEqual(saved, ['Committed', 'Committed'])
  assert.equal(queue.overlays().size, 0)
  assert.equal(queue.isDeleted(route.id), true)
  queue.sync([])
  assert.equal(queue.isDeleted(route.id), false)
  queue.enqueue(route, { active: true })
  assert.equal(await queue.routeForTest(route), null)
  assert.deepEqual(saved, ['Committed', 'Committed'])
})

test('a waiting test skips a deleting route without waiting for another route to finish', async () => {
  const first = deferred()
  const second = deferred()
  const queue = new RouteUpdateQueue({
    save: next => next.id === route.id ? first.promise : second.promise,
    reload: async () => {},
  })
  const other = { ...route, id: 8 }
  queue.enqueue(other, { active: false })
  queue.enqueue(route, { active: false })
  const testRoute = queue.routeForTest(route)
  const deleting = queue.remove(route.id, async () => {})
  first.resolve()
  assert.equal(await testRoute, null)
  await deleting
  assert.equal(await queue.routeForTest(route), null)
  second.resolve()
  await queue.whenIdle()
})

test('a GET that started before a committed write cannot clear its saved overlay after a failed follow-up', async () => {
  const names = []
  const readGenerations = []
  const queue = new RouteUpdateQueue({
    save: async next => {
      names.push(next.name)
      if (next.name === 'C') throw new Error('write C failed')
    },
    reload: async generation => { readGenerations.push(generation); throw new Error('read offline') },
  })
  queue.sync([route], 0)
  queue.enqueue(route, { name: 'B' })
  queue.enqueue(route, { name: 'C' })
  await queue.whenIdle()

  // This represents the older workspace GET finishing after B and failed C.
  queue.sync([{ ...route, name: 'A' }], 0)
  assert.deepEqual(names, ['B', 'C'])
  assert.deepEqual(readGenerations, [1])
  assert.equal(queue.peek(route).name, 'B')
  assert.equal(queue.overlays().get(route.id).name, 'B')
})

test('a toggle-only write merges active onto a newer server candidate snapshot', async () => {
  const put = deferred()
  const server = { ...route, name: 'Candidate B', candidates: [{ ...route.candidates[0], model: 'model-b2' }] }
  let submitted
  const queue = new RouteUpdateQueue({
    save: async (next, changes) => {
      submitted = { next, changes }
      await put.promise
    },
    reload: async () => { throw new Error('read offline') },
  })
  queue.sync([route], 0)
  queue.enqueue(route, { active: false })
  queue.sync([server], 0)
  put.resolve()
  await queue.whenIdle()
  assert.equal(submitted.changes.active, false)
  assert.equal(queue.peek(route).name, 'Candidate B')
  assert.equal(queue.peek(route).candidates[0].model, 'model-b2')
  assert.equal(queue.peek(route).active, false)
})

test('an ambiguous DELETE verifies existence before retiring the route', async () => {
  let verified = 0
  const queue = new RouteUpdateQueue({ save: async () => {}, reload: async () => {} })
  const removed = await queue.remove(
    route.id,
    async () => { throw new ApiError('refresh failed after delete', 500) },
    async () => { verified++; return false },
  )
  assert.equal(verified, 1)
  assert.equal(removed, true)
  assert.equal(queue.isDeleted(route.id), true)
  assert.equal(queue.isDeleting(route.id), false)
})

test('an explicit DELETE rejection unlocks edits without an existence probe', async () => {
  let verified = false
  const saved = []
  const queue = new RouteUpdateQueue({
    save: async next => { saved.push(next.name) },
    reload: async () => {},
  })
  await assert.rejects(queue.remove(
    route.id,
    async () => { throw new ApiError('route is in use', 409) },
    async () => { verified = true; return true },
  ), /route is in use/)
  queue.enqueue(route, { name: 'Editable after rejection' })
  await queue.whenIdle()
  assert.equal(verified, false)
  assert.deepEqual(saved, ['Editable after rejection'])
})

test('a superseded route read keeps the committed overlay until a fresh snapshot arrives', async () => {
  const queue = new RouteUpdateQueue({ save: async () => {}, reload: async () => false })
  queue.sync([route])
  const beforeWrite = queue.readGeneration()
  queue.enqueue(route, { active: false })
  assert.equal(await queue.whenIdle(route.id), false)
  assert.equal(queue.overlays().get(route.id).active, false)
  queue.sync([route], beforeWrite)
  assert.equal(queue.overlays().get(route.id).active, false)
  queue.sync([{ ...route, active: false }], queue.readGeneration())
  assert.equal(queue.overlays().size, 0)
})
