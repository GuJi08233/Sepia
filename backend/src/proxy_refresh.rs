//! The console's manual proxy subscription refresh as a background job. The
//! console's `POST …/subscriptions/{id}/refresh` starts the job and answers at
//! once; the console follows the download through the job's snapshot and may
//! cancel before the nodes are merged. (The periodic sweep runs the same
//! refresh directly and waits for it.)

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::sync::watch;

pub const CANCELLED: &str = "proxy subscription refresh cancelled";

/// The proxy subscription refresh job as the console follows it.
#[derive(Debug, Clone, Serialize)]
pub struct ProxyRefreshSnapshot {
    pub subscription_id: i64,
    pub pool_id: i64,
    pub started_at: String,
    /// `downloading`, `parsing`, `merging`, `done`, `failed` or `cancelled`.
    pub phase: &'static str,
    /// Feed bytes read so far.
    pub bytes_done: u64,
    /// The response's `Content-Length` when the feed announced one, else 0.
    pub bytes_total: u64,
    /// The subscription as the refresh left it, when the job ended done.
    pub result: Option<crate::proxy::ProxySubscription>,
    /// Why nothing was merged, when the job ended without a result.
    pub error: Option<String>,
}

#[derive(Default)]
struct Progress {
    phase: &'static str,
    bytes_done: u64,
    bytes_total: u64,
}

pub struct ProxyRefreshJob {
    subscription_id: i64,
    pool_id: i64,
    started_at: String,
    progress: Mutex<Progress>,
    /// Set when the operator cancels; a download still pending ends at once.
    cancel: watch::Sender<bool>,
    /// The job's outcome, once it has ended.
    finished: watch::Sender<Option<Result<crate::proxy::ProxySubscription, String>>>,
}

impl ProxyRefreshJob {
    fn new(subscription_id: i64, pool_id: i64) -> Arc<Self> {
        Arc::new(Self {
            subscription_id,
            pool_id,
            started_at: chrono::Utc::now().to_rfc3339(),
            progress: Progress {
                phase: "downloading",
                ..Default::default()
            }
            .into(),
            cancel: watch::channel(false).0,
            finished: watch::channel(None).0,
        })
    }

    pub fn snapshot(&self) -> ProxyRefreshSnapshot {
        let progress = self.progress.lock().unwrap();
        let (result, error) = match self.finished.borrow().as_ref() {
            Some(Ok(result)) => (Some(result.clone()), None),
            Some(Err(message)) => (None, Some(message.clone())),
            None => (None, None),
        };
        ProxyRefreshSnapshot {
            subscription_id: self.subscription_id,
            pool_id: self.pool_id,
            started_at: self.started_at.clone(),
            phase: progress.phase,
            bytes_done: progress.bytes_done,
            bytes_total: progress.bytes_total,
            result,
            error,
        }
    }

    /// The feed announced its size (0 when it did not).
    pub fn set_bytes_total(&self, total: u64) {
        self.progress.lock().unwrap().bytes_total = total;
    }

    /// Counts a chunk of the feed body as read.
    pub fn add_bytes(&self, count: u64) {
        self.progress.lock().unwrap().bytes_done += count;
    }

    /// The body is in and the nodes are being parsed.
    pub fn set_parsing(&self) {
        self.progress.lock().unwrap().phase = "parsing";
    }

    /// The parsed nodes are about to be merged in one transaction.
    pub fn set_merging(&self) {
        self.progress.lock().unwrap().phase = "merging";
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    pub fn is_running(&self) -> bool {
        self.finished.borrow().is_none()
    }

    pub fn cancel(&self) {
        // `send_replace` records the flag even when no download is waiting.
        self.cancel.send_replace(true);
    }

    /// Resolves once the job has been cancelled.
    pub async fn wait_for_cancel(&self) {
        let mut cancelled = self.cancel.subscribe();
        loop {
            if *cancelled.borrow() {
                return;
            }
            if cancelled.changed().await.is_err() {
                return;
            }
        }
    }

    fn end(&self, phase: &'static str, outcome: Result<crate::proxy::ProxySubscription, String>) {
        self.progress.lock().unwrap().phase = phase;
        // `send_replace` keeps the outcome even when nobody is waiting for it.
        self.finished.send_replace(Some(outcome));
    }
}

/// The proxy subscription refresh jobs of this process: the newest job per
/// subscription, running or finished. Progress lives here only — the durable
/// outcome is the stored subscription and its entries.
#[derive(Clone, Default)]
pub struct ProxyRefreshJobs(Arc<Mutex<HashMap<i64, Arc<ProxyRefreshJob>>>>);

impl ProxyRefreshJobs {
    /// The job still running for the subscription, if any.
    pub fn running(&self, subscription_id: i64) -> Option<Arc<ProxyRefreshJob>> {
        self.get(subscription_id).filter(|job| job.is_running())
    }

    /// The newest job of the subscription in this process, running or finished.
    pub fn get(&self, subscription_id: i64) -> Option<Arc<ProxyRefreshJob>> {
        self.0.lock().unwrap().get(&subscription_id).cloned()
    }

    /// A subscription ID may have been reused while the deletion was in flight.
    pub(crate) fn remove_finished(
        &self,
        pool_id: i64,
        subscription_id: i64,
        expected: &Arc<ProxyRefreshJob>,
    ) {
        let mut jobs = self.0.lock().unwrap();
        if jobs.get(&subscription_id).is_some_and(|job| {
            job.pool_id == pool_id && Arc::ptr_eq(job, expected) && !job.is_running()
        }) {
            jobs.remove(&subscription_id);
        }
    }

    fn insert(&self, job: Arc<ProxyRefreshJob>) -> Arc<ProxyRefreshJob> {
        self.0
            .lock()
            .unwrap()
            .insert(job.subscription_id, job.clone());
        job
    }
}

/// Starts (or joins) the manual refresh of the subscription and returns at
/// once: the feed is fetched and its nodes merged in the background. The job
/// publishes `providers` and `routes` when the merge succeeded — nothing is
/// published when it starts, fails or is cancelled.
pub fn start_refresh(
    state: &crate::server::AppState,
    pool_id: i64,
    subscription_id: i64,
    client: reqwest::Client,
) -> Arc<ProxyRefreshJob> {
    if let Some(job) = state.proxy_refresh_jobs.running(subscription_id) {
        return job;
    }
    let job = state
        .proxy_refresh_jobs
        .insert(ProxyRefreshJob::new(subscription_id, pool_id));
    let task_state = state.clone();
    let task_job = job.clone();
    tokio::spawn(async move {
        let outcome = task_state
            .store
            .refresh_proxy_subscription(subscription_id, &client, &task_state.keys, Some(&task_job))
            .await;
        // The sentinel is the shared function's word for a cancel before the
        // merge; such a job stored nothing and announces nothing.
        let phase = match &outcome {
            Ok(_) => "done",
            Err(message) if message == CANCELLED => "cancelled",
            Err(_) => "failed",
        };
        task_job.end(phase, outcome);
        if phase == "done" {
            task_state.events.publish(&["providers", "routes"]);
        }
    });
    job
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{CANCELLED, ProxyRefreshJob, ProxyRefreshJobs};

    fn fresh_job() -> Arc<ProxyRefreshJob> {
        ProxyRefreshJob::new(7, 3)
    }

    #[test]
    fn a_job_reports_the_download_bytes_and_the_phases() {
        let job = fresh_job();
        let snapshot = job.snapshot();
        assert_eq!((snapshot.subscription_id, snapshot.pool_id), (7, 3));
        assert_eq!(snapshot.phase, "downloading");
        assert!((snapshot.bytes_done, snapshot.bytes_total) == (0, 0));
        assert!(snapshot.result.is_none() && snapshot.error.is_none());
        assert!(job.is_running());
        assert!(ProxyRefreshJobs::default().running(7).is_none());
        assert!(ProxyRefreshJobs::default().get(7).is_none());

        job.set_bytes_total(900);
        job.add_bytes(300);
        job.add_bytes(600);
        let snapshot = job.snapshot();
        assert_eq!(snapshot.phase, "downloading");
        assert_eq!((snapshot.bytes_done, snapshot.bytes_total), (900, 900));

        job.set_parsing();
        assert_eq!(job.snapshot().phase, "parsing");
        job.set_merging();
        assert_eq!(job.snapshot().phase, "merging");

        assert!(!job.is_cancelled());
        assert!(job.is_running());
    }

    #[test]
    fn a_cancelled_or_failed_job_keeps_its_reason_and_no_result() {
        let jobs = ProxyRefreshJobs::default();
        let job = jobs.insert(fresh_job());
        assert!(jobs.running(7).is_some());
        assert!(!job.is_cancelled());
        job.cancel();
        assert!(job.is_cancelled());
        // A cancelled refresh answers with the sentinel and stores nothing.
        job.end("cancelled", Err(CANCELLED.to_string()));
        let snapshot = job.snapshot();
        assert_eq!(snapshot.phase, "cancelled");
        assert_eq!(snapshot.error.as_deref(), Some(CANCELLED));
        assert!(snapshot.result.is_none());
        assert!(!job.is_running());
        // The newest finished job stays readable but is no longer running.
        assert!(jobs.running(7).is_none());
        assert!(jobs.get(7).is_some());
        assert!(jobs.running(8).is_none());

        // A later job replaces the finished one.
        let next = jobs.insert(fresh_job());
        assert!(jobs.running(7).is_some());
        next.end(
            "failed",
            Err("subscription fetch failed: connection failed".into()),
        );
        assert_eq!(jobs.get(7).unwrap().snapshot().phase, "failed");
        assert_eq!(
            jobs.get(7).unwrap().snapshot().error.as_deref(),
            Some("subscription fetch failed: connection failed")
        );
        assert!(jobs.get(7).unwrap().snapshot().result.is_none());
    }

    #[tokio::test]
    async fn cleanup_removes_each_finished_outcome_and_can_be_repeated() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&directory.path().join("cleanup.db"))
            .await
            .unwrap();
        let pool = store.create_proxy_pool("edge", 3, 60).await.unwrap();
        let subscription = store
            .create_proxy_subscription(pool.id, "https://example.com/feed", "auto", 3600, true)
            .await
            .unwrap();
        let id = subscription.id;
        let jobs = ProxyRefreshJobs::default();
        for (phase, outcome) in [
            ("done", Ok(subscription)),
            ("failed", Err("fetch failed".into())),
            ("cancelled", Err(CANCELLED.into())),
        ] {
            let job = jobs.insert(ProxyRefreshJob::new(id, pool.id));
            job.end(phase, outcome);
            jobs.remove_finished(pool.id, id, &job);
            assert!(jobs.get(id).is_none(), "{phase}");
            jobs.remove_finished(pool.id, id, &job);
            assert!(jobs.get(id).is_none());
        }
    }

    #[test]
    fn cleanup_preserves_running_unrelated_and_replacement_jobs() {
        let jobs = ProxyRefreshJobs::default();
        let job = jobs.insert(fresh_job());
        // end() sets the phase just before publishing the outcome.
        job.progress.lock().unwrap().phase = "failed";
        jobs.remove_finished(3, 7, &job);
        assert!(Arc::ptr_eq(&jobs.get(7).unwrap(), &job));

        job.end("failed", Err("fetch failed".into()));
        jobs.remove_finished(4, 7, &job);
        jobs.remove_finished(3, 8, &job);
        assert!(Arc::ptr_eq(&jobs.get(7).unwrap(), &job));

        let replacement = jobs.insert(fresh_job());
        replacement.end("failed", Err("fetch failed".into()));
        jobs.remove_finished(3, 7, &job);
        assert!(Arc::ptr_eq(&jobs.get(7).unwrap(), &replacement));
    }
}
