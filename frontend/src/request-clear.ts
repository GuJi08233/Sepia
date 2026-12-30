export type RequestClearJob = {
  id?: string
  started_at: string
  phase: 'deleting' | 'done' | 'failed'
  deleted_rows: number
  error?: string | null
}

// The API client maps a legacy empty DELETE response to an empty object.
// A missing GET result can never establish success.
export function isSynchronousClear(value: unknown) {
  return !!value && typeof value === 'object' && !Array.isArray(value) && Object.keys(value).length === 0
}

export function isClearJob(value: unknown, previous?: RequestClearJob): value is RequestClearJob {
  if (!value || typeof value !== 'object') return false
  const job = value as Partial<RequestClearJob>
  return typeof job.started_at === 'string' && !!job.started_at
    && (job.id === undefined || typeof job.id === 'string')
    && (job.phase === 'deleting' || job.phase === 'done' || job.phase === 'failed')
    && typeof job.deleted_rows === 'number' && Number.isSafeInteger(job.deleted_rows) && job.deleted_rows >= 0
    && (job.error == null || typeof job.error === 'string')
    && (!previous || (previous.id === job.id && previous.started_at === job.started_at))
}
