//! A relay POST has no replay guarantee after upstream acceptance. Never
//! expose a partially rewritten body or invite a second submission.

use super::{AppState, HeaderMap, Json, ProviderProtocol, Response, StatusCode, error, json};
use crate::lifecycle::RequestGuard;
use axum::response::IntoResponse;
use sha2::{Digest, Sha256};

fn non_retryable(mut detail: serde_json::Value, id: &str, stored: bool) -> Response {
    detail["request_id"] = json!(id);
    detail["retryable"] = json!(false);
    if stored {
        detail["status_url"] = json!(format!("/v1/responses/resp_{id}"));
    }
    (
        StatusCode::UNPROCESSABLE_ENTITY,
        [("x-should-retry", "false"), ("x-request-id", id)],
        Json(json!({"error":detail})),
    )
        .into_response()
}

/// Claim before dispatch (including background Responses jobs). The unique
/// index and the same writer lock as quota admission serialize concurrent
/// callers. Store only digests, never the key, payload or an unredacted reply.
pub(crate) async fn begin(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    client: i64,
    protocol: ProviderProtocol,
    model: &str,
    payload: impl serde::Serialize,
) -> Result<RequestGuard, Box<Response>> {
    let unavailable = || {
        Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "observability unavailable",
        ))
    };
    let Some(key) = headers.get("idempotency-key") else {
        state
            .store
            .begin_request_with_id(id, client, protocol, model)
            .await
            .map_err(|cause| {
                eprintln!("begin_request failed: {cause}");
                unavailable()
            })?;
        return Ok(RequestGuard::pending(
            state.store.clone(),
            id.into(),
            state.events.clone(),
        ));
    };
    if key.is_empty() || key.len() > 255 || headers.get_all("idempotency-key").iter().count() != 1 {
        return Err(Box::new(error(
            StatusCode::BAD_REQUEST,
            "invalid Idempotency-Key",
        )));
    }
    // The claim lives for the same retention window as the request record.
    let key_hash = hex::encode(Sha256::digest(key.as_bytes()));
    let mut digest = Sha256::new();
    serde_json::to_writer(&mut digest, &payload).map_err(|_| unavailable())?;
    let payload_hash = hex::encode(digest.finalize());
    let mut tx = state
        .store
        .pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| unavailable())?;
    let existing: Option<(String, String, String)> = sqlx::query_as(
        "SELECT id, payload_hash, status FROM requests WHERE client_key_id = ? AND protocol = ? AND submission_hash = ?",
    )
    .bind(client)
    .bind(protocol.as_str())
    .bind(&key_hash)
    .fetch_optional(&mut tx)
    .await
    .map_err(|_| unavailable())?;
    if let Some((original, hash, status)) = existing {
        tx.rollback().await.map_err(|_| unavailable())?;
        let same = hash == payload_hash;
        let stored = same
            && protocol == ProviderProtocol::OpenAIResponses
            && state
                .store
                .response(client, &original)
                .await
                .ok()
                .flatten()
                .is_some();
        return Err(Box::new(non_retryable(
            json!({
                "code": if same { "duplicate_submission" } else { "idempotency_conflict" },
                "message": if same { "Request already submitted. Do not retry. Check the original request ID." } else { "Idempotency-Key already used with another payload." },
                "status": status,
            }),
            &original,
            stored,
        )));
    }
    sqlx::query("INSERT INTO requests (id, client_key_id, protocol, model, status, created_at, submission_hash, payload_hash) VALUES (?, ?, ?, ?, 'pending', ?, ?, ?)")
        .bind(id)
        .bind(client)
        .bind(protocol.as_str())
        .bind(model)
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(key_hash)
        .bind(payload_hash)
        .execute(&mut tx)
        .await
        .map_err(|_| unavailable())?;
    // Drop must also cover cancellation while the claim commit is in flight.
    let mut guard = RequestGuard::pending(state.store.clone(), id.into(), state.events.clone());
    guard.claimed = true;
    tx.commit().await.map_err(|_| unavailable())?;
    Ok(guard)
}

pub(super) struct Accepted<'a> {
    pub id: &'a str,
    pub status: StatusCode,
    pub stored_for: Option<i64>,
    pub provider_id: i64,
    pub key_id: i64,
    pub route_id: i64,
    pub model: &'a str,
    pub endpoint: &'a str,
    pub started: std::time::Instant,
    pub pricing: crate::quota::ModelPricing,
}

impl Accepted<'_> {
    pub async fn uncertain(&self, state: &AppState, stage: &str) -> Response {
        let detail = json!({
            "code": "upstream_result_unknown",
            "message": "Upstream returned success but local processing failed. Do not retry. Check the request ID with the gateway operator.",
            "stage": stage,
            "upstream_status": self.status.as_u16(),
            "upstream_accepted": true,
            "retryable": false,
            "request_id": self.id,
        });
        // Background clients only see the stored result. update_response
        // guards against overwriting a concurrent completion or cancellation.
        if let Some(client) = self.stored_for
            && let Ok(Some(stored)) = state.store.response(client, self.id).await
            && matches!(stored.status.as_str(), "queued" | "in_progress")
        {
            let mut body = crate::response_api::placeholder(&stored);
            body["status"] = json!("failed");
            body["error"] = detail.clone();
            let event = json!({"type":"response.failed","sequence_number":0,"response":body});
            let _ = state
                .store
                .update_response(client, self.id, "failed", &body, &[], &[event])
                .await;
        }
        non_retryable(detail, self.id, self.stored_for.is_some())
    }

    pub async fn fail(
        &self,
        state: &AppState,
        guard: &mut RequestGuard,
        stage: &str,
        reason: &str,
        usage: Option<super::ChatResponse>,
    ) -> Response {
        let latency_ms = self.started.elapsed().as_millis() as i64;
        state.routing_stats.record(
            self.route_id,
            self.provider_id,
            self.model,
            false,
            latency_ms,
        );
        let (input, output, cost) = match usage {
            Some(reply) => (
                reply.input_tokens,
                reply.output_tokens,
                self.pricing.charge(
                    reply.input_tokens,
                    reply.output_tokens,
                    reply.cached_tokens,
                    reply.cache_write_tokens,
                ),
            ),
            None => guard.stream_usage().unwrap_or_default(),
        };
        guard.stage_received("failed", input, output, cost);
        let message = format!(
            "upstream HTTP {} accepted ({}) — {stage}: {reason}; do not retry",
            self.status.as_u16(),
            self.endpoint
        );
        super::record_attempt(
            state,
            crate::observability::NewAttempt {
                request_id: self.id,
                provider_id: Some(self.provider_id),
                provider_key_id: Some(self.key_id),
                model: self.model,
                status: "failed",
                error: Some(&message),
                input_tokens: input,
                output_tokens: output,
                latency_ms,
            },
        )
        .await;
        if guard
            .complete_received("failed", input, output, cost)
            .await
            .is_err()
        {
            eprintln!("settlement pending for {}", self.id);
        }
        self.uncertain(state, stage).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disconnect_releases_only_a_claim_that_never_reached_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::connect(&dir.path().join("claim.db"))
            .await
            .unwrap();
        let client = store
            .create_client_key(crate::UpsertClientKey {
                name: "claim".into(),
                models: vec!["*".into()],
                token_limit: 0,
                max_amount_micros: 0,
                rpm: 0,
                tpm: 0,
                expires_at: None,
                secret: None,
            })
            .await
            .unwrap();
        let state = AppState::for_testing(store).await;
        let mut headers = HeaderMap::new();
        headers.insert(
            "idempotency-key",
            uuid::Uuid::new_v4().to_string().parse().unwrap(),
        );
        let claim = |id: &'static str| {
            begin(
                &state,
                &headers,
                id,
                client.id,
                ProviderProtocol::OpenAI,
                "m",
                (),
            )
        };
        for (id, dispatched) in [("first", false), ("second", true)] {
            let mut guard = claim(id).await.unwrap();
            if dispatched {
                guard.reserve(client.id, 1, 1).await.unwrap();
                guard.mark_dispatched();
            }
            drop(guard);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while state
                    .store
                    .request_record(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status
                    != "cancelled"
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(claim("third").await.err().unwrap().status(), 422);
    }
}
