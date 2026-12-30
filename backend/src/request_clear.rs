//! The console's clear-request-history as a background job. `DELETE
//! /api/v1/requests` waits for the read snapshot, then the console follows
//! the deleted row count while the worker clears that snapshot in batches.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use crate::server::AppState;
use serde::Serialize;
use tokio::sync::watch;

/// The clear job as the console follows it.
#[derive(Debug, Clone, Serialize)]
pub struct RequestClearSnapshot {
    pub started_at: String,
    /// `deleting`, `done` or `failed`.
    pub phase: &'static str,
    /// Request rows deleted so far (attempts and bodies cascade with them).
    pub deleted_rows: u64,
    /// Why the clear stopped, when the job ended failed.
    pub error: Option<String>,
}

struct Progress {
    phase: &'static str,
    deleted_rows: u64,
    error: Option<String>,
}

pub struct RequestClearJob {
    started_at: String,
    progress: Mutex<Progress>,
    ended: AtomicBool,
    // Closing without ever sending true rejects all waiting DELETEs.
    accepted: watch::Receiver<bool>,
}

impl RequestClearJob {
    fn new(accepted: watch::Receiver<bool>) -> Arc<Self> {
        Arc::new(Self {
            started_at: chrono::Utc::now().to_rfc3339(),
            ended: AtomicBool::new(false),
            accepted,
            progress: Progress {
                phase: "deleting",
                deleted_rows: 0,
                error: None,
            }
            .into(),
        })
    }

    pub fn snapshot(&self) -> RequestClearSnapshot {
        let progress = self.progress.lock().unwrap();
        RequestClearSnapshot {
            started_at: self.started_at.clone(),
            phase: progress.phase,
            deleted_rows: progress.deleted_rows,
            error: progress.error.clone(),
        }
    }

    /// Count only committed parent deletions.
    pub(crate) fn add_deleted(&self, rows: u64) {
        self.progress.lock().unwrap().deleted_rows += rows;
    }

    /// Ends the job, with the reason when the clear stopped early.
    fn end(&self, phase: &'static str, error: Option<String>) {
        let mut progress = self.progress.lock().unwrap();
        progress.phase = phase;
        progress.error = error;
        drop(progress);
        self.ended.store(true, Ordering::Release);
    }

    pub fn is_running(&self) -> bool {
        !self.ended.load(Ordering::Acquire)
    }
}

/// The latest clear job started in this process, running or finished.
#[derive(Clone, Default)]
pub struct RequestClearJobs(Arc<Mutex<Option<Arc<RequestClearJob>>>>);

enum Claim {
    Start(LaunchPermit),
    Join(Arc<RequestClearJob>),
}

/// Only the caller that installed the job can launch its worker.
struct LaunchPermit {
    job: Arc<RequestClearJob>,
    accepted: watch::Sender<bool>,
}

impl Drop for LaunchPermit {
    fn drop(&mut self) {
        if self.job.is_running() {
            self.job
                .end("failed", Some("request clear interrupted".into()));
        }
    }
}

impl RequestClearJobs {
    /// The job still running, if any.
    pub fn running(&self) -> Option<Arc<RequestClearJob>> {
        self.get().filter(|job| job.is_running())
    }

    /// The newest job of this process, running or finished.
    pub fn get(&self) -> Option<Arc<RequestClearJob>> {
        self.0.lock().unwrap().clone()
    }

    fn claim(&self) -> Claim {
        let mut slot = self.0.lock().unwrap();
        if let Some(job) = slot.as_ref().filter(|job| job.is_running()) {
            return Claim::Join(job.clone());
        }
        let (accepted, receiver) = watch::channel(false);
        let job = RequestClearJob::new(receiver);
        *slot = Some(job.clone());
        Claim::Start(LaunchPermit { job, accepted })
    }
}

/// Constructed before spawning, so dropping even an unpolled future retires
/// the job before releasing the maintenance activity.
struct ClearWorker {
    permit: LaunchPermit,
    state: AppState,
    _activity: crate::maintenance::Activity,
}

impl ClearWorker {
    async fn run(self) {
        let result = self
            .state
            .store
            .clear_requests_inner(Some(&self.permit.job), || {
                self.permit.accepted.send_replace(true);
            })
            .await;
        self.finish(result);
    }

    fn finish(&self, result: Result<(), String>) {
        let job = &self.permit.job;
        if *job.accepted.borrow() {
            // Even an error can follow a successful or uncertain commit.
            self.state.all_time_cache.invalidate();
        }
        let changed = result.is_ok() || job.snapshot().deleted_rows > 0;
        match result {
            Ok(()) => job.end("done", None),
            Err(message) => job.end("failed", Some(message)),
        }
        if changed {
            self.state.events.publish(crate::events::REQUESTS_CHANGED);
        }
    }
}

impl Drop for ClearWorker {
    fn drop(&mut self) {
        if self.permit.job.is_running() {
            self.finish(Err("request clear interrupted".into()));
        }
    }
}

/// Joining callers wait for the same read boundary. Cancelling a waiter does
/// not cancel the worker or change the outcome for the other callers.
pub async fn start_clear(state: &AppState) -> Option<Arc<RequestClearJob>> {
    let job = match state.request_clear_jobs.claim() {
        Claim::Start(permit) => {
            let job = permit.job.clone();
            let worker = ClearWorker {
                permit,
                state: state.clone(),
                _activity: state.maintenance().track(),
            };
            tokio::spawn(worker.run());
            job
        }
        Claim::Join(job) => job,
    };
    let mut accepted = job.accepted.clone();
    accepted.wait_for(|ready| *ready).await.ok()?;
    Some(job)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn concurrent_claims_have_one_worker_per_round() {
        let jobs = RequestClearJobs::default();
        for _ in 0..2 {
            let gate = Barrier::new(8);
            let claims = std::thread::scope(|scope| {
                let threads: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| {
                            gate.wait();
                            jobs.claim()
                        })
                    })
                    .collect();
                threads
                    .into_iter()
                    .map(|thread| thread.join().unwrap())
                    .collect::<Vec<_>>()
            });
            let current = jobs.running().unwrap();
            let mut starts = 0;
            for claim in &claims {
                let job = match claim {
                    Claim::Start(permit) => {
                        starts += 1;
                        &permit.job
                    }
                    Claim::Join(job) => job,
                };
                assert!(Arc::ptr_eq(&current, job));
            }
            assert_eq!(starts, 1);
            drop(claims);
            assert_eq!(current.snapshot().phase, "failed");
            assert!(jobs.running().is_none());
        }
    }

    #[tokio::test]
    async fn waiters_share_first_read_failure_and_a_cancelled_waiter_does_not_stop_retry() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("admission.db"))
            .await
            .unwrap();
        let state = AppState::for_testing(store.clone()).await;
        let mut events = state.events.subscribe();
        sqlx::query("ALTER TABLE requests RENAME TO requests_offline")
            .execute(&store.pool)
            .await
            .unwrap();

        // On this current-thread runtime neither spawned worker nor database
        // read can run until both callers have registered and yielded.
        let mut first = std::pin::pin!(start_clear(&state));
        let mut second = std::pin::pin!(start_clear(&state));
        assert!(futures_util::poll!(&mut first).is_pending());
        let failed = state.request_clear_jobs.running().unwrap();
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(first.await.is_none());
        assert!(second.await.is_none());
        assert_eq!(failed.snapshot().phase, "failed");
        assert_eq!(failed.snapshot().deleted_rows, 0);
        assert!(events.try_recv().is_err());

        sqlx::query("ALTER TABLE requests_offline RENAME TO requests")
            .execute(&store.pool)
            .await
            .unwrap();
        let mut cancelled = Box::pin(start_clear(&state));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        let retry = state.request_clear_jobs.running().unwrap();
        drop(cancelled);
        let joined = start_clear(&state).await.unwrap();
        assert!(Arc::ptr_eq(&retry, &joined));
        let _drained = state
            .maintenance()
            .enter(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(retry.snapshot().phase, "done");
        assert_eq!(retry.snapshot().deleted_rows, 0);
        assert_eq!(events.try_recv().unwrap(), crate::events::REQUESTS_CHANGED);
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn a_job_counts_the_deleted_rows_until_it_ends() {
        let jobs = RequestClearJobs::default();
        assert!(jobs.running().is_none());
        let Claim::Start(permit) = jobs.claim() else {
            panic!()
        };
        let job = &permit.job;
        let snapshot = job.snapshot();
        assert_eq!(snapshot.phase, "deleting");
        assert_eq!(snapshot.deleted_rows, 0);
        assert!(snapshot.error.is_none());
        assert!(jobs.running().is_some());

        job.add_deleted(100);
        job.add_deleted(50);
        assert_eq!(job.snapshot().deleted_rows, 150);

        job.end("done", None);
        let snapshot = job.snapshot();
        assert_eq!((snapshot.phase, snapshot.deleted_rows), ("done", 150));
        assert!(!job.is_running());
        assert!(jobs.running().is_none());
        assert!(jobs.get().is_some());

        let Claim::Start(next) = jobs.claim() else {
            panic!()
        };
        drop(permit);
        let failed = &next.job;
        failed.add_deleted(100);
        failed.end("failed", Some("database is locked".into()));
        let snapshot = jobs.get().unwrap().snapshot();
        assert_eq!(snapshot.phase, "failed");
        assert_eq!(snapshot.deleted_rows, 100);
        assert_eq!(snapshot.error.as_deref(), Some("database is locked"));
    }
}
