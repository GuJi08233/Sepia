import assert from 'node:assert/strict'
import { test } from 'node:test'

const { ApiError } = await import('./api.ts')
const {
  BOOTSTRAP_TOKEN_HEADER,
  IMPORT_POLL_MS,
  MIN_UPLOAD_CHUNK_BYTES,
  importPercent,
  importPhaseKey,
  importStatusPath,
  parseImportJob,
  parseRestoreState,
  restorePhaseKey,
  restorePollDelay,
  uploadArchive,
  UPLOAD_CHUNK_BYTES,
  withBootstrapToken,
} = await import('./backup-restore.ts')

test('an import job is read from the finish answer or the status endpoint; a synchronous answer is not a job', () => {
  const job = parseImportJob({
    import_id: 'a'.repeat(32),
    started_at: '2026-12-30T00:00:00Z',
    phase: 'importing',
    bytes_done: 400,
    bytes_total: 1000,
    backup: null,
    restore_id: null,
    error: null,
  })
  assert.deepEqual(job, {
    import_id: 'a'.repeat(32),
    started_at: '2026-12-30T00:00:00Z',
    phase: 'importing',
    bytes_done: 400,
    bytes_total: 1000,
    backup: null,
    restore_id: null,
    error: null,
  })
  // A finished job carries the registered backup, and a recovery import the restore it started.
  assert.deepEqual(parseImportJob({ import_id: 'a'.repeat(32), phase: 'done', backup: { id: 'b' } })?.backup, { id: 'b' })
  assert.equal(parseImportJob({ import_id: 'a'.repeat(32), phase: 'restoring', restore_id: 'c' })?.restore_id, 'c')
  assert.equal(parseImportJob({ import_id: 'a'.repeat(32), phase: 'failed', error: 'wrong recovery password' })?.error, 'wrong recovery password')
  // An older gateway answers the import itself: no import job, even when its
  // recovery answer carries a phase of its own.
  assert.equal(parseImportJob({ backup: { id: 'b' } }), null)
  assert.equal(parseImportJob({ restore_id: 'c', phase: 'draining', backup: { id: 'b' } }), null)
  assert.equal(parseImportJob({ import_id: 'short', phase: 'importing' }), null)
  assert.equal(parseImportJob(null), null)
  assert.equal(parseImportJob('importing'), null)
  assert.equal(importStatusPath('a'.repeat(32)), `/api/v1/backups/import/${'a'.repeat(32)}`)
  assert.equal(importStatusPath('a/b'), '/api/v1/backups/import/a%2Fb')
})

test('the decrypt progress is a whole percent, or unknown without a size', () => {
  assert.equal(importPercent({ bytes_done: 0, bytes_total: 1000 }), 0)
  assert.equal(importPercent({ bytes_done: 501, bytes_total: 1000 }), 50)
  assert.equal(importPercent({ bytes_done: 1000, bytes_total: 1000 }), 100)
  // More bytes than announced never shows above 100%.
  assert.equal(importPercent({ bytes_done: 1200, bytes_total: 1000 }), 100)
  assert.equal(importPercent({ bytes_done: 120, bytes_total: 0 }), null)
})

test('every import phase has a status line', () => {
  assert.equal(importPhaseKey({ phase: 'importing', bytes_total: 1000 }), 'backupImportDecrypting')
  // Without a size the line shows no percent.
  assert.equal(importPhaseKey({ phase: 'importing', bytes_total: 0 }), 'backupImportDecryptingUnknown')
  assert.equal(importPhaseKey({ phase: 'restoring', bytes_total: 1000 }), 'backupImportRestoring')
  assert.equal(IMPORT_POLL_MS, 1000)
})

test('restore state parsing accepts the gateway record and rejects anything else', () => {
  const id = 'a'.repeat(32)
  const state = parseRestoreState({ id, phase: 'importing', message: 'copying', backup_id: 'b', started_at: 1, updated_at: 2, tables_done: 3, tables_total: 40 })
  assert.deepEqual(state, { id, phase: 'importing', message: 'copying', backup_id: 'b', started_at: 1, updated_at: 2, tables_done: 3, tables_total: 40 })
  assert.equal(parseRestoreState({ id, phase: 'draining' })?.tables_total, 0)
  assert.equal(parseRestoreState({ id: 'short', phase: 'draining' }), null)
  assert.equal(parseRestoreState({ id }), null)
  assert.equal(parseRestoreState('draining'), null)
  assert.equal(parseRestoreState(null), null)
})

test('every restore phase has a label and a poll delay', () => {
  assert.equal(restorePhaseKey('decrypting'), 'backupRestoreDecrypting')
  assert.equal(restorePhaseKey('checking'), 'backupRestoreChecking')
  assert.equal(restorePhaseKey('draining'), 'backupRestoreDraining')
  assert.equal(restorePhaseKey('importing'), 'backupRestoreImporting')
  assert.equal(restorePhaseKey('starting'), 'backupRestoreStarting')
  assert.equal(restorePhaseKey('pending'), 'backupRestorePending')
  assert.equal(restorePhaseKey('complete'), 'backupRestoreComplete')
  assert.equal(restorePhaseKey('failed'), 'backupRestoreFailedPhase')
  assert.equal(restorePhaseKey('unknown-phase'), 'backupRestoreWaiting')
  assert.equal(restorePollDelay('decrypting'), 1000)
  assert.equal(restorePollDelay('importing'), 1000)
  assert.equal(restorePollDelay('starting'), 1500)
})

test('an archive is uploaded in order, in gateway-sized chunks, at the running offset', async () => {
  const total = UPLOAD_CHUNK_BYTES * 2 + 1024
  const file = new Blob([new Uint8Array(total)])
  const calls = []
  const send = async (path, init) => {
    if (path.endsWith('/import/begin')) {
      calls.push({ path, offset: -1, bytes: JSON.parse(String(init.body)).total_bytes, type: undefined })
      return { upload_id: 'u'.repeat(32) }
    }
    const offset = Number(new URL(path, 'http://gateway').searchParams.get('offset'))
    const body = init.body
    calls.push({ path, offset, bytes: body.size, type: init.headers['content-type'] })
    return { bytes: offset + body.size }
  }
  const progress = []
  const uploadId = await uploadArchive(file, send, (done, size) => progress.push([done, size]))
  assert.equal(uploadId, 'u'.repeat(32))
  assert.deepEqual(
    calls.map((call) => [call.offset, call.bytes, call.type]),
    [
      [-1, total, undefined],
      [0, UPLOAD_CHUNK_BYTES, 'application/octet-stream'],
      [UPLOAD_CHUNK_BYTES, UPLOAD_CHUNK_BYTES, 'application/octet-stream'],
      [UPLOAD_CHUNK_BYTES * 2, 1024, 'application/octet-stream'],
    ],
  )
  assert.deepEqual(progress, [
    [UPLOAD_CHUNK_BYTES, total],
    [UPLOAD_CHUNK_BYTES * 2, total],
    [total, total],
  ])
})

test('a failed chunk aborts once at the confirmed offset and preserves the upload error', async () => {
  const file = new Blob([new Uint8Array(UPLOAD_CHUNK_BYTES + 1)])
  const id = 'a'.repeat(32)
  const failure = new ApiError('backup upload write failed', 500)
  const aborts = []
  const send = async (path, init) => {
    if (path.endsWith('/begin')) return { upload_id: id }
    if (init.method === 'DELETE') {
      aborts.push([path, init.body])
      throw new ApiError('cleanup failed', 503)
    }
    if (path.endsWith('&offset=0')) return { bytes: UPLOAD_CHUNK_BYTES }
    throw failure
  }
  await assert.rejects(uploadArchive(file, send), (error) => error === failure)
  assert.deepEqual(aborts, [[`/api/v1/backups/import/abort?upload_id=${id}&offset=${UPLOAD_CHUNK_BYTES}`, undefined]])
})

test('a recovery abort sends credentials in the header without adding a request body', () => {
  const credential = crypto.randomUUID()
  const request = withBootstrapToken({ method: 'DELETE' }, credential)
  assert.equal(request.method, 'DELETE')
  assert.equal(request.body, undefined)
  assert.ok(new Headers(request.headers).get(BOOTSTRAP_TOKEN_HEADER) === credential)
})

test('an upload that loses its offset stops instead of corrupting the archive', async () => {
  const file = new Blob([new Uint8Array(UPLOAD_CHUNK_BYTES + 10)])
  const send = async (path) => (path.endsWith('/import/begin') ? { upload_id: 'u'.repeat(32) } : { bytes: 7 })
  await assert.rejects(() => uploadArchive(file, send), /offset mismatch/)
  const refusing = async () => ({ message: 'administrator role required' })
  await assert.rejects(() => uploadArchive(file, refusing), /did not start/)
})

test('a recovery upload carries the bootstrap token on every import request', () => {
  const chunk = withBootstrapToken(
    { method: 'POST', headers: { 'content-type': 'application/octet-stream' }, body: new Blob([new Uint8Array(3)]) },
    'sepia_bootstrap_token',
  )
  // Raw chunk bytes keep their content type and gain the token as a header.
  // The API client merges headers by spreading, so they must survive that.
  assert.ok(chunk.body instanceof Blob)
  assert.deepEqual({ ...chunk.headers }, {
    'content-type': 'application/octet-stream',
    [BOOTSTRAP_TOKEN_HEADER]: 'sepia_bootstrap_token',
  })
  const tokenFirst = withBootstrapToken(
    { method: 'POST', headers: new Headers({ 'x-other': 'kept' }), body: new Blob([new Uint8Array(1)]) },
    'sepia_bootstrap_token',
  )
  assert.deepEqual({ ...tokenFirst.headers }, { 'x-other': 'kept', [BOOTSTRAP_TOKEN_HEADER]: 'sepia_bootstrap_token' })
  // A JSON request keeps the token beside its other fields.
  const begun = withBootstrapToken({ method: 'POST', body: JSON.stringify({ total_bytes: 3 }) }, 'sepia_bootstrap_token')
  assert.deepEqual(JSON.parse(String(begun.body)), { total_bytes: 3, token: 'sepia_bootstrap_token' })
})

test('a chunk larger than the gateway accepts is resent in smaller pieces', async () => {
  const file = new Blob([new Uint8Array(UPLOAD_CHUNK_BYTES + 1024)])
  const sizes = []
  const aborts = []
  const send = async (path, init) => {
    if (path.endsWith('/import/begin')) return { upload_id: 'u'.repeat(32) }
    if (init.method === 'DELETE') return aborts.push(path)
    const offset = Number(new URL(path, 'http://gateway').searchParams.get('offset'))
    sizes.push(init.body.size)
    if (init.body.size > 1024 * 1024) throw new ApiError('Request failed (413)', 413)
    return { bytes: offset + init.body.size }
  }
  assert.equal(await uploadArchive(file, send), 'u'.repeat(32))
  assert.deepEqual(aborts, [])
  assert.deepEqual(sizes, [
    UPLOAD_CHUNK_BYTES,
    2 * 1024 * 1024,
    1024 * 1024,
    1024 * 1024,
    1024 * 1024,
    1024 * 1024,
    1024,
  ])

  // A gateway that refuses even the smallest piece is reported, not retried forever.
  const attempts = []
  const refusing = async (path, init) => {
    if (path.endsWith('/import/begin')) return { upload_id: 'u'.repeat(32) }
    if (init.method === 'DELETE') return aborts.push(path)
    attempts.push(init.body.size)
    throw new ApiError('Request failed (413)', 413)
  }
  await assert.rejects(() => uploadArchive(file, refusing), /413/)
  assert.equal(Math.min(...attempts), MIN_UPLOAD_CHUNK_BYTES)
  assert.deepEqual(aborts, [`/api/v1/backups/import/abort?upload_id=${'u'.repeat(32)}&offset=0`])
})

test('a late chunk from a closed dialog cannot advance a reopened upload', async () => {
  const controller = new AbortController()
  const started = Promise.withResolvers()
  const pending = Promise.withResolvers()
  const progress = []
  const onProgress = (done, total) => progress.push([done, total])
  const calls = []
  const first = uploadArchive(new Blob([new Uint8Array(UPLOAD_CHUNK_BYTES + 1)]), async (path, init) => {
    calls.push(init.signal)
    if (path.endsWith('/begin')) return { upload_id: 'a'.repeat(32) }
    started.resolve()
    return pending.promise
  }, onProgress, controller.signal)

  await started.promise
  controller.abort()
  const send = async (path) => path.endsWith('/begin') ? { upload_id: 'b'.repeat(32) } : { bytes: 10 }
  await uploadArchive(new Blob([new Uint8Array(10)]), send, onProgress, new AbortController().signal)
  // The original transport can resolve even after abort.
  pending.resolve({ bytes: UPLOAD_CHUNK_BYTES })
  await assert.rejects(first, { name: 'AbortError' })
  assert.equal(calls.length, 2)
  for (const signal of calls) assert.equal(signal, controller.signal)
  assert.deepEqual(progress, [[10, 10]])
})

test('an aborted archive never starts or retries a rejected chunk', async () => {
  const file = new Blob([new Uint8Array(10)])
  const controller = new AbortController()
  let calls = 0
  const send = async (path) => {
    calls++
    if (path.endsWith('/begin')) return { upload_id: 'a'.repeat(32) }
    controller.abort()
    throw new ApiError('Request failed (413)', 413)
  }
  await assert.rejects(uploadArchive(file, send, undefined, controller.signal), { name: 'AbortError' })
  await assert.rejects(uploadArchive(file, send, undefined, controller.signal), { name: 'AbortError' })
  assert.equal(calls, 2)
})

test('cancellation from progress prevents the next chunk', async () => {
  const controller = new AbortController()
  const file = new Blob([new Uint8Array(UPLOAD_CHUNK_BYTES + 1)])
  let chunks = 0
  const send = async (path) => {
    if (path.endsWith('/begin')) return { upload_id: 'a'.repeat(32) }
    chunks++
    return { bytes: UPLOAD_CHUNK_BYTES }
  }
  await assert.rejects(uploadArchive(file, send, () => controller.abort(), controller.signal), { name: 'AbortError' })
  assert.equal(chunks, 1)
})
