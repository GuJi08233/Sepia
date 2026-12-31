/** The install job an accepted package starts (`POST /plugins/install` → `202`). */
export type InstallJob = {
  /** The plugin the job installs; the gateway reports a job per plugin. */
  pluginId: string
  startedAt: string
  phase: 'validating' | 'migrating' | 'storing' | 'reloading' | 'done' | 'failed' | string
  stored?: boolean
  error: string
}

const MAX_EMPTY_POLLS = 3

// The gateway reports the job of the plugin being installed. A newer job of
// the same plugin (ours ended between two polls and it was installed again)
// is not ours to report; a missing snapshot can be transient.
export function nextInstallPoll(job: InstallJob, next: InstallJob | null, emptyPolls: number) {
  if (next) {
    if (next.startedAt !== job.startedAt || (job.pluginId && next.pluginId !== job.pluginId)) return null
    return { job: next, emptyPolls: 0 }
  }
  if (emptyPolls + 1 >= MAX_EMPTY_POLLS) return null
  return { job, emptyPolls: emptyPolls + 1 }
}
