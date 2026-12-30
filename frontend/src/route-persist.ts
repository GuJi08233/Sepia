import { ApiError } from './api.ts'
import type { RouteRule } from './workspace'

/** A route patch, or a function computing one from the latest committed/pending route. */
export type RouteEdit = Partial<RouteRule> | ((latest: RouteRule) => Partial<RouteRule>)

type Entry = {
  /** Explicitly edited fields stay authoritative through intermediate SSE refreshes. */
  edited: Partial<RouteRule>
  /** Optimistic route: latest committed state plus every pending edit. */
  current: RouteRule
  /** Full form snapshots are FIFO. Later card edits can still coalesce. */
  submissions: RouteRule[]
  pending: Partial<RouteRule> | null
  saving: boolean
  /** Only the latest submission may close the form after reconciliation. */
  onSaved?: (earlierWriteFailed: boolean) => void
}

type RouteUpdateQueueOptions = {
  save: (route: RouteRule, changes: Partial<RouteRule>) => Promise<void>
  reload: (readGeneration?: number) => Promise<void | boolean>
  onChange?: (overlays: ReadonlyMap<number, RouteRule>) => void
  onError?: (cause: unknown, routeName?: string) => void
}

function accessDenied(cause: unknown) {
  return cause instanceof ApiError && (cause.status === 401 || cause.status === 403)
}

function ambiguousDelete(cause: unknown) {
  return !(cause instanceof ApiError) || cause.status >= 500
}

/**
 * Serializes and coalesces full-route PUTs per route. Each save is built from
 * the latest committed or pending route, additional card edits during a save merge
 * into one follow-up save, server refreshes rebase pending edits rather than
 * discarding them, and a failed save is reconciled before the next form.
 */
export class RouteUpdateQueue {
  private entries = new Map<number, Entry>()
  // A successful write can outlive its readback. Keep it separate from
  // pending edits so a rejected follow-up only rolls back the latter.
  private saved = new Map<number, RouteRule>()
  private savedGeneration = new Map<number, number>()
  private writeGeneration = 0
  private tasks = new Map<Promise<boolean>, number>()
  private snapshot?: ReadonlyMap<number, RouteRule>
  private snapshotGeneration = 0
  private deleting = new Set<number>()
  private uncertainDelete = new Set<number>()
  private deleted = new Set<number>()
  private options: RouteUpdateQueueOptions

  constructor(options: RouteUpdateQueueOptions) {
    this.options = options
  }

  /** The latest optimistic or committed view known for a route. */
  peek(route: RouteRule): RouteRule {
    return this.entries.get(route.id)?.current ?? this.saved.get(route.id) ?? route
  }

  /** The write generation a workspace GET should carry when it starts. */
  readGeneration(): number {
    return this.writeGeneration
  }

  /** Current optimistic overlays; empty when every route has settled. */
  overlays(): Map<number, RouteRule> {
    const result = new Map(this.saved)
    for (const [id, entry] of this.entries) result.set(id, entry.current)
    return result
  }

  /**
   * Apply an edit immediately against the latest route state, expose it as an
   * overlay, and queue a save. Explicit form submissions (onSaved) must
   * persist even when they match the values from when the editor opened.
   */
  enqueue(route: RouteRule, edit: RouteEdit, onSaved?: Entry['onSaved']): void {
    const id = route.id
    if (this.deleting.has(id) || this.uncertainDelete.has(id) || this.deleted.has(id) || (this.snapshot && !this.snapshot.has(id))) return
    const existing = this.entries.get(id)
    const current = this.peek(route)
    const patch = typeof edit === 'function' ? edit(current) : edit
    const next = { ...current, ...patch }
    if (!onSaved && JSON.stringify(next) === JSON.stringify(current)) return
    const entry: Entry = existing ?? { edited: {}, current: route, submissions: [], pending: null, saving: false }
    if (!existing) this.entries.set(id, entry)
    entry.current = next
    entry.edited = { ...entry.edited, ...patch }
    if (onSaved) {
      entry.submissions.push(next)
      entry.onSaved = onSaved
      entry.pending = null // The snapshot already includes pending card edits.
    } else {
      entry.pending = { ...entry.pending, ...patch }
    }
    this.publish()
    if (!entry.saving) this.schedule(id)
  }

  /**
   * Rebase pending edits onto refreshed server routes so an unrelated server
   * field change survives while local pending fields remain visible.
   */
  sync(routes: readonly RouteRule[], readGeneration = this.writeGeneration): Map<number, RouteRule> {
    const byId = new Map(routes.map((route) => [route.id, route]))
    this.snapshot = byId
    this.snapshotGeneration = readGeneration
    let changed = false
    for (const id of this.deleted) {
      if (!byId.has(id)) this.deleted.delete(id)
    }
    for (const id of this.saved.keys()) {
      if (this.entries.has(id)) continue
      if ((this.savedGeneration.get(id) ?? 0) > readGeneration) continue
      this.saved.delete(id)
      this.savedGeneration.delete(id)
      changed = true
    }
    for (const [id, entry] of this.entries) {
      const server = byId.get(id)
      if (!server) continue
      const next = { ...server, ...entry.edited }
      if (JSON.stringify(next) !== JSON.stringify(entry.current)) {
        entry.current = next
        changed = true
      }
    }
    if (changed) this.publish()
    return this.overlays()
  }

  /** Wait for the selected route's writes and readbacks, or for all routes.
   * False means a write or its final readback failed. */
  async whenIdle(id?: number): Promise<boolean> {
    let succeeded = true
    while (this.tasks.size) {
      const pending = [...this.tasks].filter(([, routeId]) => id === undefined || id === routeId)
      if (!pending.length) break
      const results = await Promise.all(pending.map(([task]) => task))
      if (results.includes(false)) succeeded = false
    }
    return succeeded
  }

  /** The test endpoint reads the database. Resolve its matching snapshot
   * after the last write, even if React hasn't rendered that readback yet. */
  async routeForTest(route: RouteRule): Promise<RouteRule | null> {
    const id = route.id
    const entry = this.entries.get(id)
    const before = this.snapshot
    const saved = await this.whenIdle(id)
    if (!saved || this.entries.has(id) || this.deleting.has(id) || this.deleted.has(id)) return null
    if (entry && before === this.snapshot) return entry.current
    return this.saved.get(id) ?? (this.snapshot ? this.snapshot.get(id) ?? null : route)
  }

  isDeleted(id: number): boolean {
    return this.deleted.has(id)
  }

  isDeleting(id: number): boolean {
    return this.deleting.has(id)
  }

  /** Block new edits before waiting so nothing can be sent after DELETE. */
  async remove(id: number, remove: () => Promise<unknown>, verify?: () => Promise<boolean>): Promise<boolean> {
    if (this.deleting.has(id) || this.deleted.has(id)) return false
    this.uncertainDelete.delete(id)
    this.deleting.add(id)
    try {
      await this.whenIdle(id)
      await remove()
      this.saved.delete(id)
      this.savedGeneration.delete(id)
      // The follow-up list read can fail even though DELETE succeeded.
      this.deleted.add(id)
      this.publish()
      return true
    } catch (cause) {
      if (!verify || !ambiguousDelete(cause)) throw cause
      let exists: boolean
      try {
        exists = await verify()
      } catch (verificationCause) {
        // Keep writes blocked until the operator can retry the verification.
        this.uncertainDelete.add(id)
        throw verificationCause
      }
      if (exists) throw cause
      // The DELETE may have committed even though its follow-up work failed.
      this.saved.delete(id)
      this.savedGeneration.delete(id)
      this.deleted.add(id)
      this.publish()
      return true
    } finally {
      this.deleting.delete(id)
    }
  }

  private publish() {
    this.options.onChange?.(this.overlays())
  }

  private clearSaved(id: number) {
    const changed = this.saved.delete(id)
    this.savedGeneration.delete(id)
    if (changed && !this.entries.has(id)) this.publish()
  }

  private schedule(id: number) {
    const task = this.flush(id).finally(() => {
      this.tasks.delete(task)
    })
    this.tasks.set(task, id)
  }

  private async flush(id: number): Promise<boolean> {
    const entry = this.entries.get(id)
    if (!entry || entry.saving) return false
    entry.saving = true
    let earlierWriteFailed = false
    const discard = () => {
      if (this.entries.get(id) !== entry) return
      this.entries.delete(id)
      this.publish()
    }
    try {
      while (this.entries.get(id) === entry) {
        const submission = entry.submissions.shift()
        const changes = submission ?? entry.pending
        if (changes) {
          if (!submission) entry.pending = null
          const route = submission ?? entry.current
          try {
            await this.options.save(route, changes)
            const generation = ++this.writeGeneration
            // The enabled endpoint submits only `active`. Merge that field onto
            // the latest known committed route so a server candidate update
            // observed while the POST was pending is not replaced by snapshot A.
            let committed = route
            if (Object.keys(changes).length === 1 && 'active' in changes) {
              const snapshot = this.snapshot?.get(id)
              const saved = this.saved.get(id)
              const savedAt = this.savedGeneration.get(id) ?? -1
              const base = saved && savedAt > this.snapshotGeneration ? saved : snapshot ?? saved ?? route
              committed = { ...base, ...changes }
            }
            this.saved.set(id, committed)
            this.savedGeneration.set(id, generation)
            continue
          } catch (cause) {
            // The failed write was already consumed. Only a later complete
            // form can stand on its own after a failed optimistic edit.
            earlierWriteFailed = true
            if (accessDenied(cause)) this.clearSaved(id)
            if (accessDenied(cause) || !entry.submissions.length) discard()
            this.options.onError?.(cause, route.name)
          }
        }
        // A failed write may have released this entry. Its recovery read
        // must not retire a newer entry's successful write.
        const saved = this.saved.get(id)
        const readGeneration = this.writeGeneration
        try {
          // A superseded workspace read did not confirm the write.
          if (await this.options.reload(readGeneration) === false) {
            if (this.entries.get(id) === entry && (entry.pending || entry.submissions.length)) continue
            discard()
            return false
          }
          if (this.saved.get(id) === saved && (this.savedGeneration.get(id) ?? -1) <= readGeneration) this.clearSaved(id)
        } catch (cause) {
          this.options.onError?.(cause)
          if (accessDenied(cause)) this.clearSaved(id)
          if (accessDenied(cause) || (!entry.pending && !entry.submissions.length)) discard()
          continue
        }
        if (this.entries.get(id) === entry && !entry.pending && !entry.submissions.length) {
          discard()
          entry.onSaved?.(earlierWriteFailed)
          return !earlierWriteFailed
        }
      }
      return false
    } finally {
      if (this.entries.get(id) === entry) entry.saving = false
    }
  }
}
