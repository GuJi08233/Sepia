const POLL_MS = 1500
const MAX_FAILURES = 3

/** Follow one sync at a time. A missing job is definitive, a failed read may be transient. */
export function pollSyncJob<Job>(
  read: () => Promise<Job | null>,
  track: (job: Job) => boolean,
  unavailable: (reason: 'missing' | 'interrupted') => void,
  timeoutMs?: number,
) {
  let stopped = false
  let failures = 0
  const stop = () => {
    stopped = true
    clearTimeout(timer)
    clearTimeout(deadline)
  }
  const interrupt = () => {
    stop()
    unavailable('interrupted')
  }
  const follow = async () => {
    let job: Job | null
    try {
      job = await read()
    } catch {
      if (stopped) return
      // A caller with an overall deadline can back off through a longer outage.
      if (++failures >= MAX_FAILURES && timeoutMs === undefined) return interrupt()
      timer = setTimeout(follow, failures >= MAX_FAILURES ? 10_000 : POLL_MS)
      return
    }
    if (stopped) return
    if (!job) {
      stop()
      return unavailable('missing')
    }
    failures = 0
    if (track(job)) timer = setTimeout(follow, POLL_MS)
    else stop()
  }
  let timer = setTimeout(follow, POLL_MS)
  const deadline = timeoutMs === undefined ? undefined : setTimeout(interrupt, timeoutMs)
  return stop
}
