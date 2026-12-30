//! The console's clear-request-history as a background job. `DELETE
//! /api/v1/requests` starts the job and answers at once; the console follows
//! the deleted row count and re-reads the emptied log once the job ended.

use std::sync::{Arc, Mutex};

use crate::Store;
use serde::Serialize;

/// The clear job as the console follows it.
#[derive(Debug, Clone, Serialize)]
pub struct RequestClearSnapshot {
    pub id: String,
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
    pending: Option<Outcome>,
}

#[derive(Clone, Copy)]
struct Outcome {
    phase: &'static str,
    error: Option<&'static str>,
}

// Chrono truncates RFC3339 fractions after nine digits. The job cutoff is
// exactly nanosecond-aligned, but backfilled requests retain the original text.
fn has_subnanosecond_remainder(timestamp: &str) -> bool {
    timestamp.split_once('.').is_some_and(|(_, fraction)| {
        fraction
            .bytes()
            .take_while(u8::is_ascii_digit)
            .skip(9)
            .any(|digit| digit != b'0')
    })
}

impl Progress {
    fn terminal(phase: &str, count: i64, error: Option<String>) -> Result<Self, String> {
        Ok(Self {
            phase: match phase {
                "done" => "done",
                "failed" => "failed",
                _ => return Err("invalid request clear phase".into()),
            },
            deleted_rows: u64::try_from(count).map_err(|_| "invalid request clear count")?,
            error,
            pending: None,
        })
    }
}

pub struct RequestClearJob {
    id: String,
    started_at: String,
    progress: Mutex<Progress>,
}

impl RequestClearJob {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            id: uuid::Uuid::new_v4().to_string(),
            started_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, false),
            progress: Progress {
                phase: "deleting",
                deleted_rows: 0,
                error: None,
                pending: None,
            }
            .into(),
        })
    }

    pub fn snapshot(&self) -> RequestClearSnapshot {
        let progress = self.progress.lock().unwrap();
        RequestClearSnapshot {
            id: self.id.clone(),
            started_at: self.started_at.clone(),
            phase: progress.phase,
            deleted_rows: progress.deleted_rows,
            error: progress.error.clone(),
        }
    }

    async fn register(&self, store: &Store) -> Result<(), String> {
        let mut tx = store
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        // Never replace an active job. A failed insert also restores the
        // preceding terminal record.
        sqlx::query("DELETE FROM request_clear_job WHERE slot = 1 AND phase <> 'deleting'")
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("INSERT INTO request_clear_job (slot, job_id, started_at, phase, deleted_rows) VALUES (1, ?, ?, 'deleting', 0)")
            .bind(&self.id).bind(&self.started_at).execute(&mut tx).await.map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())
    }

    /// Return the next scan position even if the whole page was after the
    /// cutoff. RFC3339 local times do not sort in instant order across offsets.
    pub(crate) async fn delete_batch(
        &self,
        store: &Store,
        before: Option<(String, String)>,
    ) -> Result<Option<(String, String)>, String> {
        let cutoff = chrono::DateTime::parse_from_rfc3339(&self.started_at)
            .map_err(|_| "invalid request clear cutoff")?;
        // Start above every possible local date at the cutoff. Walk backwards
        // so newer writes cannot extend the scan after the first page.
        let (time, id) = before.unwrap_or_else(|| {
            let upper = (cutoff.to_utc() + chrono::Duration::days(2))
                .format("%Y-%m-%d")
                .to_string();
            (upper, String::new())
        });
        let mut tx = store
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        // Keep an explicit range on the leading column of requests_window.
        // The tuple comparison breaks ties when a timestamp spans pages.
        // Like retention, keep in-flight parents even before their realtime
        // session exists. Admission and the session insert are separate writes.
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, created_at FROM requests WHERE created_at <= ? \
             AND (created_at, id) < (?, ?) AND status NOT IN ('pending', 'routing') \
             ORDER BY created_at DESC, id DESC LIMIT 100",
        )
        .bind(&time)
        .bind(&time)
        .bind(id)
        .fetch_all(&mut tx)
        .await
        .map_err(|e| e.to_string())?;
        let next = rows
            .last()
            .filter(|_| rows.len() == 100)
            .map(|(id, time)| (time.clone(), id.clone()));
        let mut eligible = Vec::new();
        for (id, created_at) in rows {
            let instant = chrono::DateTime::parse_from_rfc3339(&created_at)
                .map_err(|_| "invalid request creation time")?;
            if instant < cutoff || (instant == cutoff && !has_subnanosecond_remainder(&created_at))
            {
                eligible.push((id, created_at));
            }
        }
        let affected = store.delete_request_rows(&mut tx, &eligible).await?;
        if affected > 0 {
            let updated = sqlx::query("UPDATE request_clear_job SET deleted_rows = deleted_rows + ? WHERE slot = 1 AND job_id = ? AND phase = 'deleting'")
                .bind(affected as i64).bind(&self.id).execute(&mut tx).await.map_err(|e| e.to_string())?;
            if updated.rows_affected() != 1 {
                return Err("request clear job changed".into());
            }
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        self.add_deleted(affected);
        Ok(next)
    }

    async fn persist_outcome(&self, store: &Store, outcome: Outcome) -> Result<(), String> {
        // A lost reply can mean the update already committed. Only accept a
        // terminal row for this job, preserving its actual outcome and count.
        let _ = sqlx::query("UPDATE request_clear_job SET phase = ?, failure = ? WHERE slot = 1 AND job_id = ? AND phase = 'deleting'")
            .bind(outcome.phase).bind(outcome.error).bind(&self.id).execute(&store.pool).await;
        let (phase, count, error) = sqlx::query_as::<_, (String, i64, Option<String>)>(
            "SELECT phase, deleted_rows, failure FROM request_clear_job WHERE slot = 1 AND job_id = ?",
        )
        .bind(&self.id)
        .fetch_one(&store.pool)
        .await
        .map_err(|e| e.to_string())?;
        *self.progress.lock().unwrap() = Progress::terminal(&phase, count, error)?;
        Ok(())
    }

    async fn finish(&self, store: &Store, error: Option<&'static str>) -> Result<(), String> {
        let outcome = Outcome {
            phase: if error.is_some() { "failed" } else { "done" },
            error,
        };
        for _ in 0..2 {
            if self.persist_outcome(store, outcome).await.is_ok() {
                return Ok(());
            }
        }
        let mut progress = self.progress.lock().unwrap();
        progress.phase = "failed";
        progress.error = Some("Could not persist request clear outcome.".into());
        progress.pending = Some(outcome);
        Err("request clear outcome unconfirmed".into())
    }

    async fn reconcile(&self, store: &Store) -> Result<(), String> {
        let pending = self.progress.lock().unwrap().pending;
        if let Some(outcome) = pending {
            self.persist_outcome(store, outcome).await?;
        }
        Ok(())
    }

    fn add_deleted(&self, rows: u64) {
        self.progress.lock().unwrap().deleted_rows += rows;
    }

    pub fn is_running(&self) -> bool {
        self.progress.lock().unwrap().phase == "deleting"
    }
}

/// An in-memory view of the current database's last committed job.
#[derive(Clone, Default)]
pub struct RequestClearJobs {
    latest: Arc<Mutex<Option<Arc<RequestClearJob>>>>,
    starting: Arc<tokio::sync::Mutex<()>>,
}

impl RequestClearJobs {
    /// Called once under the gateway instance lock. Never resume deletion:
    /// committed batches already recorded both their count and dirty hours.
    pub async fn recover(store: &Store) -> Result<Self, String> {
        sqlx::query("UPDATE request_clear_job SET phase = 'failed', failure = 'Request clear interrupted by restart. Start a new clear to continue.' WHERE slot = 1 AND phase = 'deleting'")
            .execute(&store.pool).await.map_err(|e| e.to_string())?;
        let jobs = Self::default();
        let row = sqlx::query_as::<_, (String, String, String, i64, Option<String>)>(
            "SELECT job_id, started_at, phase, deleted_rows, failure FROM request_clear_job WHERE slot = 1",
        ).fetch_optional(&store.pool).await.map_err(|e| e.to_string())?;
        if let Some((id, started_at, phase, count, error)) = row {
            jobs.insert(Arc::new(RequestClearJob {
                id,
                started_at,
                progress: Mutex::new(Progress::terminal(&phase, count, error)?),
            }));
        }
        Ok(jobs)
    }

    /// The job still running, if any.
    pub fn running(&self) -> Option<Arc<RequestClearJob>> {
        self.get().filter(|job| job.is_running())
    }

    /// The newest job in this database, running or finished.
    pub fn get(&self) -> Option<Arc<RequestClearJob>> {
        self.latest.lock().unwrap().clone()
    }

    fn insert(&self, job: Arc<RequestClearJob>) -> Arc<RequestClearJob> {
        *self.latest.lock().unwrap() = Some(job.clone());
        job
    }
}

/// Registration and execution share one task so cancelling the HTTP request
/// cannot strand a committed job between registration and spawn.
pub async fn start_clear(state: &crate::server::AppState) -> Result<Arc<RequestClearJob>, String> {
    let state = state.clone();
    let activity = state.maintenance().track();
    let (started, response) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _activity = activity;
        let jobs = &state.request_clear_jobs;
        let job = {
            let _start = jobs.starting.lock().await;
            if let Some(job) = jobs.get() {
                if job.is_running() {
                    let _ = started.send(Ok(job));
                    return;
                }
                // Retry only the old terminal write, never its deletion loop.
                if job.reconcile(&state.store).await.is_err() {
                    let _ =
                        started.send(Err("could not confirm previous request clear job".into()));
                    return;
                }
            }
            let job = RequestClearJob::new();
            if job.register(&state.store).await.is_err() {
                let _ = started.send(Err("could not register request clear job".to_string()));
                return;
            }
            jobs.insert(job)
        };
        let _ = started.send(Ok(job.clone()));
        let error = state
            .store
            .clear_requests(Some(&job))
            .await
            .err()
            .map(|_| "Request clear stopped during deletion or statistics reset.");
        let changed = error.is_none() || job.snapshot().deleted_rows > 0;
        if changed {
            state.all_time_cache.invalidate();
        }
        let _ = job.finish(&state.store, error).await;
        if changed {
            state.events.publish(&["requests", "analytics"]);
        }
    });
    response.await.map_err(|_| "request clear task stopped")?
}

#[cfg(test)]
mod tests {
    use super::{RequestClearJob, RequestClearJobs};

    #[tokio::test]
    async fn a_job_counts_the_deleted_rows_until_it_ends() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("progress.db"))
            .await
            .unwrap();
        seed(&store, 150).await;
        let jobs = RequestClearJobs::default();
        assert!(jobs.running().is_none());
        let job = jobs.insert(RequestClearJob::new());
        job.register(&store).await.unwrap();
        let snapshot = job.snapshot();
        assert_eq!(snapshot.phase, "deleting");
        assert_eq!(snapshot.deleted_rows, 0);
        assert!(snapshot.error.is_none());
        assert!(jobs.running().is_some());

        let before = job.delete_batch(&store, None).await.unwrap();
        assert_eq!(job.snapshot().deleted_rows, 100);
        assert!(job.delete_batch(&store, before).await.unwrap().is_none());
        assert_eq!(job.snapshot().deleted_rows, 150);

        job.finish(&store, None).await.unwrap();
        let snapshot = job.snapshot();
        assert_eq!((snapshot.phase, snapshot.deleted_rows), ("done", 150));
        assert!(!job.is_running());
        assert!(jobs.running().is_none());
        assert!(jobs.get().is_some());

        seed(&store, 100).await;
        let failed = jobs.insert(RequestClearJob::new());
        failed.register(&store).await.unwrap();
        failed.delete_batch(&store, None).await.unwrap();
        failed
            .finish(&store, Some("database is locked"))
            .await
            .unwrap();
        let snapshot = jobs.get().unwrap().snapshot();
        assert_eq!(snapshot.phase, "failed");
        assert_eq!(snapshot.deleted_rows, 100);
        assert_eq!(snapshot.error.as_deref(), Some("database is locked"));
    }

    async fn seed(store: &crate::Store, count: i64) {
        for n in 0..count {
            sqlx::query("INSERT INTO requests (id, protocol, model, status, created_at) VALUES (?, 'openai', 'm', 'success', '2020-01-01T00:00:00Z')")
                .bind(n.to_string()).execute(&store.pool).await.unwrap();
        }
    }

    #[tokio::test]
    async fn clear_keeps_a_reserved_parent_and_failed_session_setup_refunds_quota() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("realtime.db"))
            .await
            .unwrap();
        seed(&store, 100).await;
        let key = store
            .create_client_key(crate::UpsertClientKey {
                name: "realtime".into(),
                models: vec!["*".into()],
                token_limit: 2,
                max_amount_micros: 0,
                rpm: 0,
                tpm: 0,
                expires_at: None,
                secret: None,
            })
            .await
            .unwrap();
        let id = store
            .begin_request(key.id, crate::ProviderProtocol::OpenAI, "m")
            .await
            .unwrap();
        let mut guard =
            crate::lifecycle::RequestGuard::pending(store.clone(), id.clone(), Default::default());
        guard.reserve(key.id, 1, 1).await.unwrap();
        let job = RequestClearJob::new();
        job.register(&store).await.unwrap();
        job.delete_batch(&store, None).await.unwrap();
        assert_eq!(job.snapshot().deleted_rows, 100);
        assert_eq!(store.requests().await.unwrap()[0].id, id);

        // Reproduce the old missing-parent failure independently of the clear.
        sqlx::query("INSERT INTO providers (id, name, protocol, endpoint) VALUES (1, 'test', 'openai', 'http://localhost')")
            .execute(&store.pool).await.unwrap();
        sqlx::query("DELETE FROM requests WHERE id = ?")
            .bind(&id)
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(
            store
                .begin_realtime_session("session", &id, "websocket", "generic", "m", 1)
                .await
                .is_err()
        );
        guard.reject("failed").await;
        let usage: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM quota_reservations), SUM(tokens) FROM quota_usage",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(usage, (0, 0));
    }

    #[tokio::test]
    async fn restart_keeps_the_committed_batch_and_never_resumes_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("restart.db");
        let store = crate::Store::connect(&path).await.unwrap();
        seed(&store, 250).await;
        let job = RequestClearJob::new();
        job.register(&store).await.unwrap();
        assert!(job.delete_batch(&store, None).await.unwrap().is_some());
        assert_eq!(job.snapshot().deleted_rows, 100);
        drop(store);

        let store = crate::Store::connect(&path).await.unwrap();
        for _ in 0..2 {
            let recovered = RequestClearJobs::recover(&store).await.unwrap();
            let snapshot = recovered.get().unwrap().snapshot();
            assert_eq!(snapshot.id, job.id);
            assert_eq!(snapshot.phase, "failed");
            assert!(snapshot.error.unwrap().contains("interrupted"));
            assert_eq!(snapshot.deleted_rows, 100);
            assert!(recovered.running().is_none());
        }
        let dirty: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM usage_hourly_dirty")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(dirty, 1);
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM requests")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(count, 150);

        let next = RequestClearJob::new();
        next.register(&store).await.unwrap();
        assert!(job.delete_batch(&store, None).await.is_err());
        sqlx::query("INSERT INTO requests (id, protocol, model, status, created_at) VALUES ('new', 'openai', 'm', 'success', '2099-01-01T00:00:00Z')")
            .execute(&store.pool).await.unwrap();
        store.clear_requests(Some(&next)).await.unwrap();
        next.finish(&store, None).await.unwrap();
        drop(store);
        let store = crate::Store::connect(&path).await.unwrap();
        let finished = RequestClearJobs::recover(&store)
            .await
            .unwrap()
            .get()
            .unwrap()
            .snapshot();
        assert_eq!(finished.id, next.id);
        assert_eq!((finished.phase, finished.deleted_rows), ("done", 150));
        let remaining: Vec<String> = sqlx::query_scalar("SELECT id FROM requests")
            .fetch_all(&store.pool)
            .await
            .unwrap();
        assert_eq!(remaining, ["new"]);
    }

    #[tokio::test]
    async fn clear_cutoff_handles_different_utc_precisions() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("cutoff.db"))
            .await
            .unwrap();
        let mut job = RequestClearJob::new();
        std::sync::Arc::get_mut(&mut job).unwrap().started_at =
            "2026-01-01T00:00:00.500000000+00:00".into();
        job.register(&store).await.unwrap();
        for suffix in ["Z", "+00:00", ".500Z", ".501Z", ".500000001+00:00"] {
            sqlx::query("INSERT INTO requests (id, protocol, model, status, created_at) VALUES (?, 'openai', 'm', 'success', ?)")
                .bind(suffix).bind(format!("2026-01-01T00:00:00{suffix}")).execute(&store.pool).await.unwrap();
        }
        assert!(job.delete_batch(&store, None).await.unwrap().is_none());
        assert_eq!(job.snapshot().deleted_rows, 3);
        let recovered = RequestClearJobs::recover(&store)
            .await
            .unwrap()
            .get()
            .unwrap()
            .snapshot();
        assert_eq!((recovered.phase, recovered.deleted_rows), ("failed", 3));
    }

    #[tokio::test]
    async fn clear_does_not_chase_a_full_page_of_new_writes_between_batches() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("busy.db"))
            .await
            .unwrap();
        seed(&store, 201).await;
        let mut job = RequestClearJob::new();
        std::sync::Arc::get_mut(&mut job).unwrap().started_at =
            "2026-01-01T12:00:00.000000000+00:00".into();
        job.register(&store).await.unwrap();
        let mut before = None;
        for page in 1..=2 {
            before = job.delete_batch(&store, before).await.unwrap();
            assert!(before.is_some());
            let added = sqlx::query(
                "INSERT INTO requests (id, protocol, model, status, created_at) \
                 SELECT ? || id, protocol, model, status, ? FROM requests LIMIT 100",
            )
            .bind(format!("new-{page}-"))
            .bind(format!("2026-01-01T12:00:0{page}Z"))
            .execute(&store.pool)
            .await
            .unwrap();
            assert_eq!(added.rows_affected(), 100);
        }
        assert!(job.delete_batch(&store, before).await.unwrap().is_none());
        assert_eq!(job.snapshot().deleted_rows, 201);
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM requests WHERE id LIKE 'new-%'")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(remaining, 200);
    }

    #[tokio::test]
    async fn clear_compares_instants_and_advances_past_a_full_page_of_newer_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("offsets.db"))
            .await
            .unwrap();
        let mut job = RequestClearJob::new();
        std::sync::Arc::get_mut(&mut job).unwrap().started_at =
            "2026-01-01T12:00:00.123456789+00:00".into();
        job.register(&store).await.unwrap();
        seed(&store, 101).await;
        sqlx::query("UPDATE requests SET created_at = '2026-01-02T02:00:01+14:00'")
            .execute(&store.pool)
            .await
            .unwrap();
        for (id, time) in [
            ("before", "2026-01-01T17:30:00.1234567889+05:30"),
            ("equal", "2026-01-02T02:00:00.123456789000+14:00"),
            ("after", "2026-01-01T08:00:01-04:00"),
            ("tail", "2026-01-01T12:00:00.1234567891Z"),
            ("offset-tail", "2026-01-01T08:00:00.1234567890001-04:00"),
        ] {
            sqlx::query("INSERT INTO requests (id, protocol, model, status, created_at) VALUES (?, 'openai', 'm', 'success', ?)")
                .bind(id).bind(time).execute(&store.pool).await.unwrap();
        }
        store.clear_requests(Some(&job)).await.unwrap();
        assert_eq!(job.snapshot().deleted_rows, 2);
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM requests WHERE id NOT IN ('before', 'equal')")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(count, 104);
    }

    #[tokio::test]
    async fn next_start_reconciles_a_failed_terminal_write_without_resuming_the_old_job() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("finish.db"))
            .await
            .unwrap();
        let state = crate::server::AppState::for_testing(store.clone()).await;
        seed(&store, 101).await;
        let job = state.request_clear_jobs.insert(RequestClearJob::new());
        job.register(&store).await.unwrap();
        job.delete_batch(&store, None).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_finish BEFORE UPDATE OF phase ON request_clear_job BEGIN SELECT RAISE(ABORT, 'stop'); END")
            .execute(&store.pool).await.unwrap();
        assert!(job.finish(&store, Some("stopped")).await.is_err());
        assert_eq!(job.snapshot().phase, "failed");
        assert!(super::start_clear(&state).await.is_err());
        let row: (String, String, i64) =
            sqlx::query_as("SELECT job_id, phase, deleted_rows FROM request_clear_job")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(row, (job.id.clone(), "deleting".into(), 100));
        sqlx::query("DROP TRIGGER fail_finish")
            .execute(&store.pool)
            .await
            .unwrap();
        let next = super::start_clear(&state).await.unwrap();
        assert_ne!(job.id, next.id);
        assert_eq!(job.snapshot().error.as_deref(), Some("stopped"));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while next.is_running() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            (next.snapshot().phase, next.snapshot().deleted_rows),
            ("done", 1)
        );
        // A retry cannot overwrite another job or change a committed outcome.
        next.finish(&store, Some("late retry")).await.unwrap();
        assert_eq!(next.snapshot().phase, "done");
        assert!(job.finish(&store, None).await.is_err());
        assert_eq!(
            RequestClearJobs::recover(&store)
                .await
                .unwrap()
                .get()
                .unwrap()
                .id,
            next.id
        );
    }

    #[tokio::test]
    async fn progress_or_dirty_hour_failure_rolls_back_the_batch() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("rollback.db"))
            .await
            .unwrap();
        seed(&store, 2).await;
        let job = RequestClearJob::new();
        job.register(&store).await.unwrap();
        for (trigger, action) in [
            (
                "fail_progress",
                "UPDATE OF deleted_rows ON request_clear_job",
            ),
            ("fail_dirty_hour", "INSERT ON usage_hourly_dirty"),
        ] {
            sqlx::query(&format!(
                "CREATE TRIGGER {trigger} BEFORE {action} BEGIN SELECT RAISE(ABORT, 'stop'); END"
            ))
            .execute(&store.pool)
            .await
            .unwrap();
            assert!(job.delete_batch(&store, None).await.is_err());
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM requests")
                .fetch_one(&store.pool)
                .await
                .unwrap();
            assert_eq!(count, 2);
            sqlx::query(&format!("DROP TRIGGER {trigger}"))
                .execute(&store.pool)
                .await
                .unwrap();
        }
        let recovered = RequestClearJobs::recover(&store)
            .await
            .unwrap()
            .get()
            .unwrap()
            .snapshot();
        assert_eq!((recovered.phase, recovered.deleted_rows), ("failed", 0));
    }
}
