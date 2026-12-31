/** The install job an accepted package starts (`POST /plugins/install` → `202`). */
export type InstallJob = {
  /** The plugin the job installs; the gateway reports a job per plugin. */
  pluginId: string
  startedAt: string
  phase: 'validating' | 'migrating' | 'storing' | 'reloading' | 'done' | 'failed' | string
  error: string
  version?: string
  fromVersion?: string
  committed?: boolean
  failedPhase?: string
}

/** Older gateways did not distinguish storage failures from reload failures. */
export function installFailureKind(job: InstallJob) {
  if (job.committed === true && job.failedPhase === 'reloading') return 'reload'
  if (job.committed === false) return job.fromVersion ? 'unchanged' : 'fresh'
  return 'unknown'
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
