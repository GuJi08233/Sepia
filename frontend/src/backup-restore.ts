import type { TranslationKey } from './i18n'

// Restoring a backup from the console. The upload is chunked so an archive of
// any size passes the gateway's request-body cap, and progress is read from a
// record that survives the restart the restore ends with.

export type RestoreState = {
  id: string
  phase: 'decrypting' | 'checking' | 'draining' | 'importing' | 'starting' | 'complete' | 'failed' | string
  message: string
  backup_id: string
  started_at: number
  updated_at: number
  tables_done: number
  tables_total: number
}

export const UPLOAD_CHUNK_BYTES = 4 * 1024 * 1024
// The gateway's request-body cap can be configured below one chunk; the same
// range is then resent in pieces no smaller than this.
export const MIN_UPLOAD_CHUNK_BYTES = 256 * 1024
export const MAX_UPLOAD_BYTES = 64 * 1024 ** 3
export const RESTORE_TIMEOUT_MS = 180_000

// Chunks are raw archive bytes, so a recovery upload (no administrator yet)
// carries its bootstrap token in this header; its JSON requests carry the
// token as a field.
export const BOOTSTRAP_TOKEN_HEADER = 'x-sepia-bootstrap-token'

export const restoreStatusPath = (restoreId: string) => `/api/v1/backups/restore/${encodeURIComponent(restoreId)}`
export const restoreStartPath = (backupId: string) => `/api/v1/backups/${encodeURIComponent(backupId)}/restore`

/** The import job of an uploaded archive (`POST …/import/finish` → `202`). */
export type ImportJob = {
  import_id: string
  started_at: string
  phase: 'importing' | 'restoring' | 'done' | 'failed' | string
  bytes_done: number
  bytes_total: number
  backup: { id: string } | null
  restore_id: string | null
  error: string | null
}

// How long to wait before reading the import job again.
export const IMPORT_POLL_MS = 1000

export const importStatusPath = (importId: string) => `/api/v1/backups/import/${encodeURIComponent(importId)}`

/**
 * Reads an import job from the gateway's answer. An older gateway finishes
 * the import synchronously and answers `{backup, restore_id}` with no phase:
 * that answer reads as `null`, and the console keeps the synchronous flow.
 */
export function parseImportJob(raw: unknown): ImportJob | null {
  if (raw === null || typeof raw !== 'object') return null
  const record = raw as Record<string, unknown>
  const importId = record.import_id
  const phase = record.phase
  if (typeof importId !== 'string' || importId.length !== 32 || typeof phase !== 'string' || !phase) return null
  const backup = record.backup
  const backupId = backup !== null && typeof backup === 'object' && 'id' in backup ? backup.id : undefined
  const restoreId = record.restore_id
  return {
    import_id: importId,
    started_at: typeof record.started_at === 'string' ? record.started_at : '',
    phase,
    bytes_done: number(record, 'bytes_done'),
    bytes_total: number(record, 'bytes_total'),
    backup: typeof backupId === 'string' && backupId ? { id: backupId } : null,
    restore_id: typeof restoreId === 'string' && restoreId ? restoreId : null,
    error: typeof record.error === 'string' ? record.error : null,
  }
}

/** How far the decrypt is as a whole percent, or `null` while the archive's size is unknown. */
export function importPercent(job: Pick<ImportJob, 'bytes_done' | 'bytes_total'>): number | null {
  if (job.bytes_total <= 0) return null
  return Math.min(100, Math.max(0, Math.floor((job.bytes_done / job.bytes_total) * 100)))
}

/** The status line of an import job that has not ended; the decrypt's carries its percent. */
export function importPhaseKey(job: Pick<ImportJob, 'phase' | 'bytes_total'>): TranslationKey {
  if (job.phase === 'restoring') return 'backupImportRestoring'
  return job.bytes_total > 0 ? 'backupImportDecrypting' : 'backupImportDecryptingUnknown'
}

function number(value: unknown, key: string): number {
  const field = value !== null && typeof value === 'object' ? (value as Record<string, unknown>)[key] : undefined
  return typeof field === 'number' && Number.isFinite(field) ? field : 0
}

export function parseRestoreState(raw: unknown): RestoreState | null {
  if (raw === null || typeof raw !== 'object') return null
  const record = raw as Record<string, unknown>
  const id = typeof record.id === 'string' ? record.id : ''
  const phase = typeof record.phase === 'string' ? record.phase : ''
  if (id.length !== 32 || !phase) return null
  return {
    id,
    phase,
    message: typeof record.message === 'string' ? record.message : '',
    backup_id: typeof record.backup_id === 'string' ? record.backup_id : '',
    started_at: number(record, 'started_at'),
    updated_at: number(record, 'updated_at'),
    tables_done: number(record, 'tables_done'),
    tables_total: number(record, 'tables_total'),
  }
}

export const restorePhaseKeys: Record<string, TranslationKey> = {
  decrypting: 'backupRestoreDecrypting',
  checking: 'backupRestoreChecking',
  draining: 'backupRestoreDraining',
  importing: 'backupRestoreImporting',
  starting: 'backupRestoreStarting',
  pending: 'backupRestorePending',
  complete: 'backupRestoreComplete',
  failed: 'backupRestoreFailedPhase',
}

export function restorePhaseKey(phase: string): TranslationKey {
  return restorePhaseKeys[phase] ?? 'backupRestoreWaiting'
}

// How long to wait before reading the restore record again: the phases the
// gateway works through change within a second, the ones it ends in do not.
export function restorePollDelay(phase: string): number {
  return phase === 'starting' || phase === 'complete' || phase === 'failed' ? 1500 : 1000
}

/** Slices `file` into gateway-sized chunks and uploads them in order. */
export async function uploadArchive(
  file: { size: number; slice(start?: number, end?: number): Blob },
  send: (path: string, init: RequestInit) => Promise<unknown>,
  onProgress?: (done: number, total: number) => void,
  signal?: AbortSignal,
): Promise<string> {
  signal?.throwIfAborted()
  const raw = await send('/api/v1/backups/import/begin', {
    method: 'POST', body: JSON.stringify({ total_bytes: file.size }), signal,
  })
  signal?.throwIfAborted()
  const uploadId = (raw as { upload_id?: unknown } | null)?.upload_id
  if (typeof uploadId !== 'string' || uploadId.length !== 32) throw new Error('gateway did not start the upload')
  let offset = 0
  try {
    let chunkBytes = UPLOAD_CHUNK_BYTES
    while (offset < file.size) {
      signal?.throwIfAborted()
      const end = Math.min(file.size, offset + chunkBytes)
      let response: { bytes?: unknown }
      try {
        response = (await send(
          `/api/v1/backups/import/chunk?upload_id=${encodeURIComponent(uploadId)}&offset=${offset}`,
          { method: 'POST', headers: { 'content-type': 'application/octet-stream' }, body: file.slice(offset, end), signal },
        )) as { bytes?: unknown }
      } catch (cause) {
        signal?.throwIfAborted()
        const tooLarge = cause instanceof Error && 'status' in cause && cause.status === 413
        if (tooLarge && chunkBytes > MIN_UPLOAD_CHUNK_BYTES) {
          chunkBytes = Math.max(MIN_UPLOAD_CHUNK_BYTES, chunkBytes / 2)
          continue
        }
        throw cause
      }
      signal?.throwIfAborted()
      if (response.bytes !== end) throw new Error('backup upload offset mismatch')
      offset = end
      onProgress?.(offset, file.size)
    }
    return uploadId
  } catch (cause) {
    // An upload abandoned with its dialog sends nothing more, so it cannot race
    // the next dialog's upload; the gateway sweeps a day-old partial file.
    if (!signal?.aborted) {
      try {
        await send(
          `/api/v1/backups/import/abort?upload_id=${encodeURIComponent(uploadId)}&offset=${offset}`,
          { method: 'DELETE' },
        )
      } catch {
        // Cleanup is best effort. Preserve the original upload failure.
      }
    }
    throw cause
  }
}

/**
 * Adds the caller of a recovery upload to one import request; see `BOOTSTRAP_TOKEN_HEADER`.
 * The headers stay a plain object: the API client merges them by spreading.
 */
export function withBootstrapToken(init: RequestInit, token: string): RequestInit {
  if (init.body == null || init.body instanceof Blob) {
    return {
      ...init,
      headers: { ...Object.fromEntries(new Headers(init.headers)), [BOOTSTRAP_TOKEN_HEADER]: token },
    }
  }
  return { ...init, body: JSON.stringify({ ...JSON.parse(String(init.body)), token }) }
}

