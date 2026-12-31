//! Keep today's UTC buckets and every minute/day still referenced by a
//! reservation. Older model counters have no consumers. Fold older key
//! counters into one non-calendar period so existing lifetime SUMs, exports,
//! restores and key deletion all include the base without a schema change.

use crate::{Store, database::DatabaseTransaction};
use sqlx::Row;
use std::collections::BTreeMap;

const BASE: &str = "lifetime";
const BATCH: usize = 100;

#[derive(Default)]
struct Cursor {
    key: i64,
    model: String,
    period: String,
}

#[derive(Default)]
struct Totals {
    requests: i64,
    tokens: i64,
    amount: i64,
}

impl Totals {
    fn add(&mut self, row: &sqlx::any::AnyRow) -> Result<(), String> {
        for (value, column) in [
            (&mut self.requests, "requests"),
            (&mut self.tokens, "tokens"),
            (&mut self.amount, "amount_micros"),
        ] {
            *value = value
                .checked_add(row.get::<i64, _>(column))
                .ok_or("quota total overflow")?;
        }
        Ok(())
    }

    async fn fold_into_base(
        mut self,
        tx: &mut DatabaseTransaction<'_>,
        key: i64,
    ) -> Result<(), String> {
        if let Some(base) = sqlx::query("SELECT requests, tokens, amount_micros FROM quota_usage WHERE client_key_id = ? AND period = ?")
            .bind(key).bind(BASE).fetch_optional(&mut *tx).await.map_err(|e| e.to_string())? {
            self.add(&base)?;
        }
        sqlx::query("INSERT INTO quota_usage (client_key_id, period, requests, tokens, amount_micros) VALUES (?, ?, ?, ?, ?) ON CONFLICT(client_key_id, period) DO UPDATE SET requests = excluded.requests, tokens = excluded.tokens, amount_micros = excluded.amount_micros")
            .bind(key).bind(BASE).bind(self.requests).bind(self.tokens).bind(self.amount)
            .execute(&mut *tx).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Store {
    pub(crate) async fn compact_quota(&self, today: &str) -> Result<(), String> {
        for models in [false, true] {
            let mut cursor = Cursor::default();
            while !self.maintenance().is_closed() {
                if !self.compact_quota_batch(today, models, &mut cursor).await? {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
        Ok(())
    }

    async fn compact_quota_batch(
        &self,
        today: &str,
        models: bool,
        cursor: &mut Cursor,
    ) -> Result<bool, String> {
        // Same writer lock as admission, rebinding and settlement on all three
        // engines. A crash rolls back both the base update and the deletion.
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| e.to_string())?;
        let rows = if models {
            sqlx::query("SELECT client_key_id, model, period FROM quota_model_usage WHERE (client_key_id, model, period) > (?, ?, ?) AND period < ? ORDER BY client_key_id, model, period LIMIT ?")
                .bind(cursor.key).bind(&cursor.model).bind(&cursor.period).bind(today).bind(BATCH as i64)
                .fetch_all(&mut tx).await
        } else {
            sqlx::query("SELECT client_key_id, period, requests, tokens, amount_micros FROM quota_usage WHERE (client_key_id, period) > (?, ?) AND period < ? AND period <> ? ORDER BY client_key_id, period LIMIT ?")
                .bind(cursor.key).bind(&cursor.period).bind(today).bind(BASE).bind(BATCH as i64)
                .fetch_all(&mut tx).await
        }.map_err(|e| e.to_string())?;
        let Some(last) = rows.last() else {
            tx.commit().await.map_err(|e| e.to_string())?;
            return Ok(false);
        };
        // Advance over pinned rows too, so an old open reservation cannot
        // starve later keys. A new sweep revisits it after settlement.
        cursor.key = last.get("client_key_id");
        cursor.period = last.get("period");
        if models {
            cursor.model = last.get("model");
        }
        // Probe only the selected buckets, in one round trip. Even a key
        // with many open requests needs just one index hit per time range.
        // Rebinding may touch any model in the pinned minute.
        let probe = "CASE WHEN EXISTS (SELECT 1 FROM quota_reservations WHERE client_key_id = ? AND created_at >= ? AND created_at < ?) THEN 1 ELSE 0 END";
        let sql = format!("SELECT {}", vec![probe; rows.len()].join(", "));
        let mut query = sqlx::query(&sql);
        for row in &rows {
            let period: &str = row.get("period");
            let (start, duration) = if period.len() == 8 {
                let day = chrono::NaiveDate::parse_from_str(period, "%Y%m%d")
                    .map_err(|e| e.to_string())?;
                (
                    day.and_time(chrono::NaiveTime::MIN),
                    chrono::Duration::days(1),
                )
            } else {
                let minute = chrono::NaiveDateTime::parse_from_str(period, "%Y%m%d%H%M")
                    .map_err(|e| e.to_string())?;
                (minute, chrono::Duration::minutes(1))
            };
            // created_at is RFC3339 UTC, with optional fractional seconds.
            query = query
                .bind(row.get::<i64, _>("client_key_id"))
                .bind(start.format("%FT%T").to_string())
                .bind((start + duration).format("%FT%T").to_string());
        }
        let pinned = query.fetch_one(&mut tx).await.map_err(|e| e.to_string())?;
        let mut totals = BTreeMap::<i64, Totals>::new();
        let mut closed = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            if pinned.get::<i64, _>(index) != 0 {
                continue;
            }
            let key = row.get::<i64, _>("client_key_id");
            if !models {
                totals.entry(key).or_default().add(row)?;
            }
            closed.push(row);
        }
        for (key, total) in totals {
            total.fold_into_base(&mut tx, key).await?;
        }
        if !closed.is_empty() {
            let (table, predicate) = if models {
                (
                    "quota_model_usage",
                    "(client_key_id = ? AND model = ? AND period = ?)",
                )
            } else {
                ("quota_usage", "(client_key_id = ? AND period = ?)")
            };
            let sql = format!(
                "DELETE FROM {table} WHERE {}",
                vec![predicate; closed.len()].join(" OR ")
            );
            let mut delete = sqlx::query(&sql);
            for row in &closed {
                delete = delete.bind(row.get::<i64, _>("client_key_id"));
                if models {
                    delete = delete.bind(row.get::<String, _>("model"));
                }
                delete = delete.bind(row.get::<String, _>("period"));
            }
            let removed = delete
                .execute(&mut tx)
                .await
                .map_err(|e| e.to_string())?
                .rows_affected();
            if removed != closed.len() as u64 {
                return Err("quota compaction row count changed".into());
            }
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(rows.len() == BATCH)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn key(store: &Store, limit: i64) -> i64 {
        store
            .create_client_key(crate::UpsertClientKey {
                name: "retention".into(),
                models: vec!["*".into()],
                token_limit: limit,
                max_amount_micros: 0,
                rpm: 0,
                tpm: 0,
                expires_at: None,
                secret: None,
            })
            .await
            .unwrap()
            .id
    }

    async fn reserve(store: &Store, id: i64, at: &str, tokens: i64) -> String {
        store
            .reserve_quota_at(
                id,
                Some("a"),
                tokens,
                0,
                || at.parse().unwrap(),
                uuid::Uuid::new_v4().to_string(),
            )
            .await
            .unwrap()
    }

    async fn buckets(store: &Store) -> Vec<(String, i64, i64, i64)> {
        sqlx::query_as(
            "SELECT period, requests, tokens, amount_micros FROM quota_usage ORDER BY period",
        )
        .fetch_all(&store.pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn admission_waiting_on_the_writer_uses_the_new_utc_day() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&dir.path().join("midnight.db"))
            .await
            .unwrap();
        let id = key(&store, 0).await;
        let writer = store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let midnight = std::cell::Cell::new(false);
        let pending = store.reserve_quota_at(
            id,
            Some("a"),
            3,
            0,
            || {
                assert!(midnight.get(), "clock sampled before acquiring the writer");
                "2025-01-02T00:00:00Z".parse().unwrap()
            },
            uuid::Uuid::new_v4().to_string(),
        );
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        midnight.set(true);
        writer.commit().await.unwrap();
        pending.await.unwrap();
        assert_eq!(
            buckets(&store).await,
            [
                ("20250102".into(), 0, 0, 0),
                ("202501020000".into(), 1, 3, 0),
            ]
        );
    }

    #[tokio::test]
    async fn pinned_minute_survives_until_late_rebinding_and_settlement() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::connect(&dir.path().join("late.db")).await.unwrap();
        let id = key(&store, 20).await;
        let first = reserve(&store, id, "2025-01-01T23:58:00Z", 5).await;
        let second = reserve(&store, id, "2025-01-01T23:58:30Z", 2).await;
        let late = reserve(&store, id, "2025-01-01T23:59:59Z", 10).await;
        let current = reserve(&store, id, "2025-01-02T00:00:00Z", 3).await;
        for (reservation, tokens) in [(first, 5), (second, 2), (current, 3)] {
            assert!(
                store
                    .settle_quota_amount(&reservation, tokens, tokens)
                    .await
                    .unwrap()
            );
        }
        store.compact_quota("20250102").await.unwrap();
        assert_eq!(
            buckets(&store).await,
            [
                ("20250101".into(), 0, 0, 7),
                ("202501012359".into(), 1, 10, 0),
                ("20250102".into(), 0, 0, 3),
                ("202501020000".into(), 1, 3, 0),
                (BASE.into(), 2, 7, 0),
            ]
        );
        assert!(store.reserve_quota(id, "a", 1).await.is_err());
        store.reassign_quota_model(&late, 1, "b").await.unwrap();
        assert!(store.settle_quota_amount(&late, 4, 4).await.unwrap());
        let rebound: i64 = sqlx::query_scalar(
            "SELECT tokens FROM quota_model_usage WHERE model = 'b' AND period = '202501012359'",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(rebound, 4);
        for _ in 0..2 {
            store.compact_quota("20250102").await.unwrap();
            assert_eq!(
                buckets(&store).await,
                [
                    ("20250102".into(), 0, 0, 3),
                    ("202501020000".into(), 1, 3, 0),
                    (BASE.into(), 3, 11, 11),
                ]
            );
            let models: Vec<(String, i64)> =
                sqlx::query_as("SELECT period, tokens FROM quota_model_usage")
                    .fetch_all(&store.pool)
                    .await
                    .unwrap();
            assert_eq!(models, [("202501020000".into(), 3)]);
        }
        assert_eq!(
            store.key_panel_quota(id).await.unwrap()["token_limit_used"],
            14
        );
        assert_eq!(
            store.client_key_usage("30 days", None, None).await.unwrap()[0]["token_limit_used"],
            14
        );
        store
            .set_client_policy(
                id,
                &crate::policy::ClientPolicy {
                    model_quotas: [("a".into(), crate::policy::ModelQuota { rpm: 1, tpm: 3 })]
                        .into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut tx = store.pool.begin().await.unwrap();
        assert!(
            crate::quota::check_model_quota(&mut tx, id, "a", "202501020000", 1, None)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert!(store.reserve_quota(id, "b", 7).await.is_err());
        assert!(store.reserve_quota(id, "b", 6).await.is_ok());
        assert!(store.delete_client_key(id).await.unwrap());
        assert!(buckets(&store).await.is_empty());
    }

    #[tokio::test]
    async fn compaction_rolls_back_and_restarts_without_double_counting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("restart.db");
        let store = Store::connect(&path).await.unwrap();
        let id = key(&store, 0).await;
        for minute in 0..=BATCH {
            let period = format!("20250101{:02}{:02}", minute / 60, minute % 60);
            sqlx::query("INSERT INTO quota_usage (client_key_id, period, requests, tokens) VALUES (?, ?, 1, 2)")
                .bind(id).bind(&period).execute(&store.pool).await.unwrap();
            sqlx::query("INSERT INTO quota_model_usage (client_key_id, model, period, requests, tokens) VALUES (?, 'a', ?, 1, 2)")
                .bind(id).bind(period).execute(&store.pool).await.unwrap();
        }
        sqlx::query("CREATE TRIGGER stop_fold BEFORE DELETE ON quota_usage BEGIN SELECT RAISE(ABORT, 'rollback'); END")
            .execute(&store.pool).await.unwrap();
        let before = buckets(&store).await;
        assert!(store.compact_quota("20250102").await.is_err());
        assert_eq!(buckets(&store).await, before);
        sqlx::query("DROP TRIGGER stop_fold")
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(
            store
                .compact_quota_batch("20250102", false, &mut Cursor::default())
                .await
                .unwrap()
        );
        drop(store);
        let store = Store::connect(&path).await.unwrap();
        let count = BATCH as i64 + 1;
        let freeze = store
            .maintenance()
            .enter(std::time::Duration::from_secs(1))
            .await
            .unwrap();
        store.compact_quota("20250102").await.unwrap();
        assert_eq!(buckets(&store).await.len(), 2);
        drop(freeze);
        store.compact_quota("20250102").await.unwrap();
        assert_eq!(buckets(&store).await, [(BASE.into(), count, count * 2, 0)]);
        let models: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM quota_model_usage")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(models, 0);
    }
}
