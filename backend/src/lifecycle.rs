use crate::Store;
use crate::protocol::StreamEvent;
use sqlx::Row;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

type BillableUsage = (u64, u64, Option<i64>);

pub struct RequestGuard {
    store: Store,
    request_id: String,
    reservation: String,
    admitted: bool,
    settled: BillableUsage,
    pub(crate) claimed: bool,
    dispatched: bool,
    // Staged usage and local outcome, independent of the dispatch claim.
    received: Option<Outcome>,
    stream_usage: Option<Arc<Mutex<Option<BillableUsage>>>>,
    streaming_attempt: bool,
    started: std::time::Instant,
    completed: AtomicBool,
    events: crate::events::Events,
    observer: Option<CompletionObserver>,
    realtime: Option<crate::realtime::SharedSession>,
}

struct CompletionObserver {
    state: crate::server::AppState,
    model: String,
    stream: bool,
    provider_id: Option<i64>,
}

impl CompletionObserver {
    fn observe(&self, request_id: &str, status: &str) {
        crate::plugin::observe_completion(
            &self.state,
            serde_json::json!({
                "request_id": request_id,
                "model": self.model,
                "provider_id": self.provider_id,
                "success": status == "success",
                "status": status,
                "stream": self.stream,
            }),
        );
    }
}
impl RequestGuard {
    /// The request ID is known before the reservation transaction starts. Drop can
    /// refund it even if the task is cancelled while the commit is in flight.
    pub fn pending(store: Store, request_id: String, events: crate::events::Events) -> Self {
        let mut guard = Self::new(store, request_id.clone(), request_id, events);
        guard.admitted = false;
        guard
    }

    pub(crate) async fn reserve(
        &mut self,
        key: i64,
        input: i64,
        output: i64,
    ) -> Result<(), String> {
        if self.admitted {
            return Ok(());
        }
        self.store
            .reserve_route_quota(self.reservation.clone(), key, input, output)
            .await?;
        self.admitted = true;
        Ok(())
    }

    // Issue #31 explicitly allows retrying a decoded empty result. Charge
    // measured work to its own model before rebinding, then require fresh
    // admission for the next attempt. No new reservation exists in between.
    pub(crate) async fn settle_empty_attempt(
        &mut self,
        input: u64,
        output: u64,
        cost: Option<i64>,
    ) -> Result<(), String> {
        if input == 0 && output == 0 {
            self.stream_usage = None;
            return Ok(());
        }
        let outcome = self.outcome("failed", input, output, cost);
        let total = outcome.total_usage()?;
        let tokens = input
            .checked_add(output)
            .and_then(|n| i64::try_from(n).ok())
            .ok_or("invalid actual usage")?;
        self.received = Some(outcome);
        // A dropped COMMIT can find either the old reservation or no row.
        // Drop can safely settle the former without charging the latter twice.
        self.admitted = false;
        let mut tx = self
            .store
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        if !Store::settle_quota_tx(
            &mut tx,
            &self.reservation,
            tokens,
            Some(cost.unwrap_or_default()),
        )
        .await?
        {
            return Err("reservation not found".into());
        }
        // Startup may cancel this request before the next admission. Publish
        // cumulative usage atomically with each charge, leaving it in flight.
        Store::finish_request_on(
            &mut tx,
            &self.request_id,
            "routing",
            total.0,
            total.1,
            total.2,
            self.elapsed_ms(),
        )
        .await?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.settled = total;
        self.received = None;
        self.stream_usage = None;
        Ok(())
    }

    pub(crate) fn elapsed_ms(&self) -> i64 {
        self.started.elapsed().as_millis() as i64
    }

    // Once the outbound future may have sent bytes, a disconnect is no
    // longer evidence that the caller can safely submit the same key again.
    pub(crate) fn mark_dispatched(&mut self) {
        self.dispatched = true;
    }

    pub(crate) async fn reject_quota(&self) {
        // Replicas skip quota_denied rows. A retry denied after a charged
        // attempt is a billable failure, even though the client gets a 429.
        let charged = self.settled.0 != 0 || self.settled.1 != 0;
        self.reject(if charged { "failed" } else { "quota_denied" })
            .await;
    }

    pub(crate) async fn reject(&self, status: &str) {
        if let Err(cause) = self.complete(status, 0, 0, None).await {
            eprintln!(
                "request rejection write failed for {}: {cause}",
                self.request_id
            );
        }
    }

    pub fn new(
        store: Store,
        request_id: String,
        reservation: String,
        events: crate::events::Events,
    ) -> Self {
        Self {
            store,
            request_id,
            reservation,
            started: std::time::Instant::now(),
            admitted: true,
            settled: BillableUsage::default(),
            claimed: false,
            dispatched: false,
            received: None,
            stream_usage: None,
            streaming_attempt: false,
            completed: AtomicBool::new(false),
            events,
            observer: None,
            realtime: None,
        }
    }
    pub fn observe_completion(
        &mut self,
        state: crate::server::AppState,
        model: String,
        stream: bool,
    ) {
        self.observer = Some(CompletionObserver {
            state,
            model,
            stream,
            provider_id: None,
        });
    }

    pub fn observe_attempt(&mut self, provider_id: i64, model: &str) {
        if let Some(observer) = &mut self.observer {
            observer.provider_id = Some(provider_id);
            observer.model = model.to_owned();
        }
    }

    // Each validated sample replaces the previous cumulative counters, even
    // on frames that produce no downstream usage event (start or failure).
    pub(crate) fn stream_meter(
        &mut self,
        pricing: crate::quota::ModelPricing,
    ) -> impl Fn(&StreamEvent) + use<> {
        let latest = Arc::new(Mutex::new(None));
        self.stream_usage = Some(latest.clone());
        move |event| {
            if let StreamEvent::Usage {
                input_tokens,
                output_tokens,
                cached_tokens,
                cache_write_tokens,
                ..
            } = *event
            {
                let cost = pricing.charge(
                    input_tokens,
                    output_tokens,
                    cached_tokens,
                    cache_write_tokens,
                );
                *latest.lock().unwrap() = Some((input_tokens, output_tokens, cost));
            }
        }
    }

    pub(crate) fn stream_usage(&self) -> Option<BillableUsage> {
        self.stream_usage
            .as_ref()
            .and_then(|usage| *usage.lock().unwrap())
    }

    pub(crate) async fn begin_streaming_attempt(
        &mut self,
        attempt: crate::observability::NewAttempt<'_>,
    ) -> Result<i64, String> {
        // Drop can race the insert, before its id reaches the stream.
        self.streaming_attempt = true;
        let result = self.store.begin_streaming_attempt(attempt).await;
        self.streaming_attempt = result.is_ok();
        result
    }

    pub(crate) fn track_realtime(
        &mut self,
        summary: crate::realtime::SessionSummary,
    ) -> crate::realtime::SharedSession {
        let session = std::sync::Arc::new(std::sync::Mutex::new(summary));
        self.realtime = Some(session.clone());
        session
    }

    fn pending_outcome(&self) -> Outcome {
        let (input_tokens, output_tokens, cost_micros) = self.stream_usage().unwrap_or_default();
        let mut outcome = self.outcome("cancelled", input_tokens, output_tokens, cost_micros);
        if let Some(session) = &self.realtime {
            let snapshot = session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .settlement();
            outcome.status = snapshot.status.to_string();
            outcome.input_tokens = snapshot.input_tokens;
            outcome.output_tokens = snapshot.output_tokens;
            outcome.cost_micros = snapshot.cost_micros;
            outcome.realtime = Some(Box::new(snapshot));
        }
        outcome
    }

    pub(crate) async fn complete_realtime(&self) -> Result<(), String> {
        self.commit(&mut self.pending_outcome(), None).await
    }

    // Preserve measured usage if the relay is dropped during logging or
    // response persistence, before it reaches the settlement transaction.
    pub(crate) fn stage_received(
        &mut self,
        status: &str,
        input_tokens: u64,
        output_tokens: u64,
        cost_micros: Option<i64>,
    ) {
        self.received = Some(self.outcome(status, input_tokens, output_tokens, cost_micros));
    }

    fn outcome(
        &self,
        status: &str,
        input_tokens: u64,
        output_tokens: u64,
        cost_micros: Option<i64>,
    ) -> Outcome {
        Outcome {
            status: status.into(),
            input_tokens,
            output_tokens,
            cost_micros,
            latency_ms: self.elapsed_ms(),
            streaming_attempt: self.streaming_attempt,
            release_claim: self.claimed && !self.dispatched,
            settled: self.settled,
            realtime: None,
        }
    }

    pub(crate) async fn publish_response(
        &mut self,
        client: i64,
        status: &str,
        body: &serde_json::Value,
        output: &[serde_json::Value],
        events: &[serde_json::Value],
    ) -> Result<bool, String> {
        let mut outcome = self.received.clone().ok_or("missing response usage")?;
        outcome.status = match status {
            "completed" | "incomplete" => "success",
            "cancelled" => "cancelled",
            _ => "failed",
        }
        .into();
        let saved = serde_json::to_string(&outcome).map_err(|e| e.to_string())?;
        let published = self
            .store
            .update_response_with_settlement(
                client,
                &self.request_id,
                status,
                body,
                output,
                events,
                Some(&saved),
            )
            .await?;
        if published {
            self.received = Some(outcome);
        }
        Ok(published)
    }

    /// Preserve the exact billable outcome across cancellation of the committing
    /// future, an ambiguous COMMIT error, or a restart after a failed write.
    pub(crate) async fn complete_received(
        &mut self,
        status: &str,
        input_tokens: u64,
        output_tokens: u64,
        cost_micros: Option<i64>,
    ) -> Result<(), String> {
        let mut outcome = self.outcome(status, input_tokens, output_tokens, cost_micros);
        self.received = Some(outcome.clone());
        let result = self.commit(&mut outcome, None).await;
        if result.is_err() {
            outcome.remember(&self.store, &self.reservation).await;
        }
        result
    }

    pub async fn complete(
        &self,
        status: &str,
        input_tokens: u64,
        output_tokens: u64,
        cost_micros: Option<i64>,
    ) -> Result<(), String> {
        let mut outcome = self.outcome(status, input_tokens, output_tokens, cost_micros);
        self.commit(&mut outcome, None).await
    }

    pub(crate) fn remember_stream_usage(&mut self, input: u64, output: u64, cost: Option<i64>) {
        let latest = self
            .stream_usage
            .get_or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone();
        *latest.lock().unwrap() = Some((input, output, cost));
    }

    pub(crate) async fn complete_stream(
        &self,
        status: &str,
        response: Option<crate::database::DatabaseTransaction<'_>>,
    ) -> Result<(), String> {
        let (input, output, cost) = self.stream_usage().unwrap_or_default();
        let mut outcome = self.outcome(status, input, output, cost);
        let Err(cause) = self.commit(&mut outcome, response).await else {
            return Ok(());
        };
        eprintln!(
            "stream settlement failed for {} ({status}): {}",
            self.request_id,
            crate::db_settings::sanitize_error(&cause)
        );
        // The response transaction rolled back. Bill the same usage without
        // publishing success or letting Drop replace a failed charge with cancellation.
        let fallback = if status == "cancelled" {
            "cancelled"
        } else {
            "failed"
        };
        let mut outcome = self.outcome(fallback, input, output, cost);
        if let Err(retry) = self.commit(&mut outcome, None).await {
            self.completed.store(true, Ordering::Release);
            outcome.remember(&self.store, &self.reservation).await;
            eprintln!(
                "stream settlement fallback failed for {}: {}",
                self.request_id,
                crate::db_settings::sanitize_error(&retry)
            );
        }
        Err(cause)
    }

    async fn commit(
        &self,
        outcome: &mut Outcome,
        response: Option<crate::database::DatabaseTransaction<'_>>,
    ) -> Result<(), String> {
        if self.completed.load(Ordering::Acquire) {
            return Ok(());
        }
        let publishing_response = response.is_some();
        let committed = outcome
            .commit(
                &self.store,
                &self.request_id,
                &self.reservation,
                self.admitted,
                response,
            )
            .await?;
        self.completed.store(true, Ordering::Release);
        if !committed {
            // A raced settlement is harmless, but a rolled-back response
            // cannot be advertised as a successful terminal frame.
            if publishing_response {
                return Err("request missing or already settled".into());
            }
            return Ok(());
        }
        self.events.publish(crate::events::REQUESTS_CHANGED);
        if let Some(observer) = &self.observer {
            observer.observe(&self.request_id, &outcome.status);
        }
        Ok(())
    }
    pub fn reservation(&self) -> &str {
        &self.reservation
    }
}
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Outcome {
    status: String,
    input_tokens: u64,
    output_tokens: u64,
    cost_micros: Option<i64>,
    latency_ms: i64,
    streaming_attempt: bool,
    // Previously charged attempts count in request totals only.
    #[serde(default)]
    settled: BillableUsage,
    #[serde(skip)]
    release_claim: bool,
    #[serde(skip)]
    realtime: Option<Box<crate::realtime::Settlement>>,
}

pub(crate) async fn recover_settlement(store: &Store, id: &str, saved: &str) -> Result<(), String> {
    let mut outcome: Outcome = serde_json::from_str(saved).map_err(|e| e.to_string())?;
    outcome.commit(store, id, id, true, None).await?;
    Ok(())
}

impl Outcome {
    fn total_usage(&self) -> Result<BillableUsage, String> {
        let (input, output, cost) = self.settled;
        let cost = match (cost, self.cost_micros) {
            (Some(a), Some(b)) => Some(a.checked_add(b).ok_or("total charge overflow")?),
            (a, b) => a.or(b),
        };
        Ok((
            input
                .checked_add(self.input_tokens)
                .ok_or("total input overflow")?,
            output
                .checked_add(self.output_tokens)
                .ok_or("total output overflow")?,
            cost,
        ))
    }

    async fn remember(&self, store: &Store, reservation: &str) {
        // A successful (possibly ambiguous) commit has already consumed the
        // row. Never recreate it: an UPDATE that finds nothing is harmless.
        let saved = serde_json::to_string(self).expect("serializable settlement");
        if sqlx::query("UPDATE quota_reservations SET pending_settlement = ? WHERE id = ? AND pending_settlement IS NULL")
            .bind(saved)
            .bind(reservation)
            .execute(&store.pool)
            .await
            .is_err()
        {
            eprintln!("failed to persist pending settlement for {reservation}");
        }
    }

    async fn commit(
        &mut self,
        store: &Store,
        id: &str,
        reservation: &str,
        admitted: bool,
        response: Option<crate::database::DatabaseTransaction<'_>>,
    ) -> Result<bool, String> {
        let mut tx = match response {
            Some(tx) => tx,
            None => store
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| e.to_string())?,
        };
        // Drop or a lost COMMIT acknowledgement may race publication.
        // Prefer its durable terminal outcome to a provisional cancellation.
        if admitted && self.status != "success"
            && let Some(saved) = sqlx::query_scalar::<_, String>(
                "SELECT pending_settlement FROM quota_reservations WHERE id = ? AND pending_settlement IS NOT NULL",
            ).bind(reservation).fetch_optional(&mut tx).await.map_err(|e| e.to_string())?
        {
            *self = serde_json::from_str(&saved).map_err(|e| e.to_string())?;
        }
        let attempt_input = i64::try_from(self.input_tokens).map_err(|_| "invalid actual usage")?;
        let attempt_output =
            i64::try_from(self.output_tokens).map_err(|_| "invalid actual usage")?;
        let usage = attempt_input
            .checked_add(attempt_output)
            .ok_or("invalid actual usage")?;
        if !Store::settle_quota_tx(
            &mut tx,
            reservation,
            usage,
            Some(self.cost_micros.unwrap_or_default()),
        )
        .await?
        {
            // Cancellation may race a completed commit. Never overwrite a terminal row.
            let Some(row) = sqlx::query("SELECT status, client_key_id FROM requests WHERE id = ?")
                .bind(id)
                .fetch_optional(&mut tx)
                .await
                .map_err(|e| e.to_string())?
            else {
                return Ok(false);
            };
            if !matches!(row.get::<&str, _>("status"), "pending" | "routing") {
                return Ok(false);
            }
            if admitted && row.get::<Option<i64>, _>("client_key_id").is_some() {
                return Err("reservation not found".into());
            }
        }
        if self.release_claim {
            sqlx::query(
                "UPDATE requests SET submission_hash = NULL, payload_hash = NULL WHERE id = ?",
            )
            .bind(id)
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        }
        let (input, output, cost) = self.total_usage()?;
        Store::finish_request_on(
            &mut tx,
            id,
            &self.status,
            input,
            output,
            cost,
            self.latency_ms,
        )
        .await?;
        if self.streaming_attempt {
            sqlx::query(
                "UPDATE attempts SET status = ?, input_tokens = ?, output_tokens = ? WHERE request_id = ? AND status = 'streaming'",
            )
            .bind(&self.status)
            .bind(attempt_input)
            .bind(attempt_output)
            .bind(id)
            .execute(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        }
        if let Some(realtime) = &self.realtime {
            realtime.finish_on(&mut tx, id).await?;
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(true)
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.completed.load(Ordering::Acquire) {
            return;
        }
        let admitted = self.admitted;
        let usage = self.stream_usage();
        // A cancellation during the body read still needs reliable settlement
        // of the open reservation, even before any usage is available.
        let retry_settlement =
            self.received.is_some() || usage.is_some() || (admitted && self.dispatched);
        let mut outcome = self
            .received
            .take()
            .unwrap_or_else(|| self.pending_outcome());
        let store = self.store.clone();
        let request_id = self.request_id.clone();
        let reservation = self.reservation.clone();
        let events = self.events.clone();
        let observer = self.observer.take();
        let activity = store.maintenance().track();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _activity = activity;
                let mut result = outcome
                    .commit(&store, &request_id, &reservation, admitted, None)
                    .await;
                if result.is_err() && (retry_settlement || outcome.realtime.is_some()) {
                    // The in-memory realtime snapshot must be retried with its
                    // session counters, which the relay journal does not store.
                    let delays: &[u64] = if outcome.realtime.is_some() {
                        &[50, 200]
                    } else {
                        outcome.remember(&store, &reservation).await;
                        &[100, 500, 1500]
                    };
                    for &delay in delays {
                        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        result = outcome
                            .commit(&store, &request_id, &reservation, admitted, None)
                            .await;
                        if result.is_ok() {
                            break;
                        }
                    }
                }
                match result {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(cause) => {
                        eprintln!("request finalization failed for {request_id}: {cause}");
                        return;
                    }
                }
                events.publish(crate::events::REQUESTS_CHANGED);
                if let Some(observer) = observer {
                    observer.observe(&request_id, &outcome.status);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn create_key(store: &Store) -> crate::store::CreatedClientKey {
        store
            .create_client_key(crate::UpsertClientKey {
                name: "pending".into(),
                models: vec!["*".into()],
                token_limit: 20,
                max_amount_micros: 0,
                rpm: 0,
                tpm: 0,
                expires_at: None,
                secret: None,
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn restart_keeps_charged_empty_attempts_and_refunds_only_the_open_reservation() {
        for readmitted in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("retry.db");
            let store = Store::connect(&path).await.unwrap();
            let key = create_key(&store).await;
            let id = store
                .begin_request(key.id, crate::ProviderProtocol::OpenAI, "m")
                .await
                .unwrap();
            let mut guard = RequestGuard::pending(store.clone(), id.clone(), Default::default());
            for (input, output, cost) in [(3, 2, 8), (1, 2, 4)] {
                guard.reserve(key.id, 5, 5).await.unwrap();
                guard.mark_dispatched();
                guard
                    .settle_empty_attempt(input, output, Some(cost))
                    .await
                    .unwrap();
            }
            if readmitted {
                guard.reserve(key.id, 5, 5).await.unwrap();
            }
            // Simulate process loss on either side of fresh admission.
            guard.completed.store(true, Ordering::Release);
            drop(guard);
            drop(store);
            let reopened = Store::connect(&path).await.unwrap();
            for expected in [1, 0] {
                assert_eq!(
                    reopened.recover_orphaned_requests().await.unwrap(),
                    expected
                );
                let row = reopened.request_record(&id).await.unwrap().unwrap();
                assert_eq!(row.status, "cancelled");
                assert_eq!(
                    (row.input_tokens, row.output_tokens, row.cost_micros),
                    (4, 4, 12)
                );
                let totals: (i64, i64) =
                    sqlx::query_as("SELECT SUM(tokens), SUM(amount_micros) FROM quota_usage")
                        .fetch_one(&reopened.pool)
                        .await
                        .unwrap();
                assert_eq!(totals, (8, 12));
            }
        }
    }

    #[tokio::test]
    async fn startup_settles_saved_usage_once_before_cancelling_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending.db");
        let store = Store::connect(&path).await.unwrap();
        let key = create_key(&store).await;
        use serde_json::json;
        let id = store
            .begin_request(key.id, crate::ProviderProtocol::OpenAIResponses, "m")
            .await
            .unwrap();
        let conversation = store
            .create_conversation(key.id, &json!({}), &[])
            .await
            .unwrap();
        let conversation = conversation["id"].as_str().unwrap();
        store
            .create_response(
                key.id,
                &id,
                "m",
                true,
                Some(conversation),
                None,
                &json!({}),
                &[],
            )
            .await
            .unwrap();
        let mut guard = RequestGuard::pending(store.clone(), id.clone(), Default::default());
        guard.reserve(key.id, 5, 5).await.unwrap();
        guard.mark_dispatched();
        guard.stage_received("failed", 3, 2, Some(8));
        let output = [json!({"id":"msg_a","type":"message","role":"assistant","content":[]})];
        let body = json!({"status":"completed","output":output});
        sqlx::query("CREATE TRIGGER no_journal BEFORE UPDATE OF pending_settlement ON quota_reservations BEGIN SELECT RAISE(ABORT, 'journal unavailable'); END")
            .execute(&store.pool).await.unwrap();
        assert!(
            guard
                .publish_response(key.id, "completed", &body, &output, &[])
                .await
                .is_err()
        );
        assert_eq!(
            store.response(key.id, &id).await.unwrap().unwrap().status,
            "queued"
        );
        sqlx::query("DROP TRIGGER no_journal")
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(
            guard
                .publish_response(key.id, "completed", &body, &output, &[])
                .await
                .unwrap()
        );
        // Simulate process loss at publication, without running settlement,
        // its error handler or the normal asynchronous Drop cleanup.
        guard.completed.store(true, Ordering::Release);
        drop(guard);
        drop(store);
        let reopened = Store::connect(&path).await.unwrap();
        for _ in 0..2 {
            assert_eq!(reopened.recover_orphaned_requests().await.unwrap(), 0);
            assert_eq!(
                reopened
                    .response(key.id, &id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                "completed"
            );
            assert_eq!(
                reopened
                    .conversation_items(key.id, conversation, 10, false, None)
                    .await
                    .unwrap()
                    .unwrap()
                    .len(),
                1
            );
            let row = reopened.request_record(&id).await.unwrap().unwrap();
            assert_eq!(row.status, "success");
            assert_eq!(
                (row.input_tokens, row.output_tokens, row.cost_micros),
                (3, 2, 8)
            );
            assert_eq!(
                reopened.key_panel_quota(key.id).await.unwrap()["token_limit_used"],
                5
            );
        }
    }
}
