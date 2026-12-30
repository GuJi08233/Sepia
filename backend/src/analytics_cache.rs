//! Short cache for the unbounded `period=all` aggregates. They scan the whole
//! request table, so a console refresh per finished request would stack full
//! scans on a large gateway. A value is served while it is younger than the
//! TTL; once it is older, the next reader recomputes, and readers arriving
//! during that recomputation still get the previous value (at most one refresh
//! old). Writes never invalidate: the staleness bound IS the TTL.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

#[derive(Clone)]
pub struct AllTimeCache {
    inner: Arc<Mutex<HashMap<String, Cached>>>,
    ttl: Duration,
}

#[derive(Clone)]
struct Cached {
    // A cold refresh has no result yet. It must miss both reads.
    value: Option<Value>,
    at: Instant,
    refreshing: bool,
    invalidated: bool,
}

/// Owns the refresh claim across the await, including cancellation and unwinding.
pub(crate) struct RefreshGuard<'a> {
    cache: &'a AllTimeCache,
    key: &'a str,
    armed: bool,
}

impl RefreshGuard<'_> {
    pub(crate) fn store(mut self, value: Value) {
        self.cache.store(self.key, value);
        // The store released this claim. A new reader may already own the next one.
        self.armed = false;
    }
}

impl Drop for RefreshGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.cache.end_refresh(self.key);
        }
    }
}

impl Default for AllTimeCache {
    fn default() -> Self {
        Self::shared(Duration::from_secs(60))
    }
}

impl AllTimeCache {
    /// A zero TTL never serves a stored value: every reader computes.
    pub fn disabled() -> Self {
        Self::shared(Duration::ZERO)
    }

    pub fn shared(ttl: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            ttl,
        }
    }

    /// The stored value while it is within the TTL.
    pub fn fresh(&self, key: &str) -> Option<Value> {
        let entries = self.inner.lock().unwrap();
        entries
            .get(key)
            .filter(|entry| entry.at.elapsed() < self.ttl)
            .and_then(|entry| entry.value.clone())
    }

    /// The stored value regardless of age; `None` while the very first read of
    /// the key is still running.
    pub fn stale(&self, key: &str) -> Option<Value> {
        let entries = self.inner.lock().unwrap();
        entries.get(key).and_then(|entry| entry.value.clone())
    }

    pub(crate) fn try_refresh<'a>(&'a self, key: &'a str) -> Option<RefreshGuard<'a>> {
        self.begin_refresh(key).then(|| RefreshGuard {
            cache: self,
            key,
            armed: true,
        })
    }

    /// Claims the refresh for `key`; `false` when another reader already holds it.
    pub fn begin_refresh(&self, key: &str) -> bool {
        let mut entries = self.inner.lock().unwrap();
        match entries.get_mut(key) {
            Some(entry) if entry.refreshing => false,
            Some(entry) => {
                entry.refreshing = true;
                true
            }
            None => {
                entries.insert(
                    key.to_string(),
                    Cached {
                        value: None,
                        at: Instant::now(),
                        refreshing: true,
                        invalidated: false,
                    },
                );
                true
            }
        }
    }

    /// Discard cached aggregates and any pre-clear computation still running.
    /// Retain the claim until its owner releases it.
    pub(crate) fn invalidate(&self) {
        self.inner.lock().unwrap().retain(|_, entry| {
            entry.value = None;
            entry.invalidated = true;
            entry.refreshing
        });
    }

    pub fn store(&self, key: &str, value: Value) {
        let mut entries = self.inner.lock().unwrap();
        if entries.get(key).is_some_and(|entry| entry.invalidated) {
            entries.remove(key);
            return;
        }
        entries.insert(
            key.to_string(),
            Cached {
                value: Some(value),
                at: Instant::now(),
                refreshing: false,
                invalidated: false,
            },
        );
    }

    /// Releases a failed refresh; the previous value is kept.
    pub fn end_refresh(&self, key: &str) {
        let mut entries = self.inner.lock().unwrap();
        if let Some(entry) = entries.get_mut(key) {
            if entry.value.is_some() {
                entry.refreshing = false;
            } else {
                entries.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cache(ttl: Duration) -> AllTimeCache {
        AllTimeCache::shared(ttl)
    }

    #[test]
    fn a_clear_discards_cached_and_in_progress_aggregates() {
        let cache = AllTimeCache::default();
        cache.store("all", json!(1));
        let pending = cache.try_refresh("scoped").unwrap();
        cache.invalidate();
        pending.store(json!(1));
        assert!(cache.stale("all").is_none());
        assert!(cache.stale("scoped").is_none());
        assert!(cache.begin_refresh("scoped"));
    }

    #[test]
    fn a_stored_value_is_fresh_within_the_ttl_and_stale_after_it() {
        let cache = cache(Duration::from_millis(40));
        assert!(cache.fresh("k").is_none());
        assert!(cache.begin_refresh("k"));
        cache.store("k", json!({"requests": 1}));
        assert_eq!(cache.fresh("k"), Some(json!({"requests": 1})));
        std::thread::sleep(Duration::from_millis(60));
        assert!(cache.fresh("k").is_none());
        assert!(cache.begin_refresh("k"));
        assert!(!cache.begin_refresh("k"));
        assert_eq!(cache.stale("k"), Some(json!({"requests": 1})));
    }

    #[test]
    fn one_refresh_at_a_time_and_no_value_before_the_first_computation() {
        let cache = cache(Duration::from_millis(40));
        assert!(cache.begin_refresh("k"));
        assert!(!cache.begin_refresh("k"));
        // Nothing was computed yet: a concurrent reader gets no value and must compute.
        assert!(cache.fresh("k").is_none());
        assert!(cache.stale("k").is_none());
        cache.store("k", json!({"requests": 1}));
        assert!(cache.begin_refresh("k"));
        assert_eq!(cache.stale("k"), Some(json!({"requests": 1})));
    }

    #[test]
    fn a_failed_first_read_leaves_no_entry_and_can_retry() {
        let cache = AllTimeCache::default();
        assert!(cache.begin_refresh("k"));
        cache.end_refresh("k");
        assert!(!cache.inner.lock().unwrap().contains_key("k"));
        assert!(cache.begin_refresh("k"));
    }

    #[test]
    fn a_failed_refresh_releases_the_claim_and_keeps_the_previous_value() {
        let cache = cache(Duration::from_millis(40));
        assert!(cache.begin_refresh("k"));
        cache.store("k", json!({"requests": 1}));
        assert!(cache.begin_refresh("k"));
        cache.end_refresh("k");
        assert!(cache.begin_refresh("k"));
        assert_eq!(cache.stale("k"), Some(json!({"requests": 1})));
    }

    #[test]
    fn a_zero_ttl_never_serves_a_stored_value() {
        let cache = AllTimeCache::disabled();
        assert!(cache.begin_refresh("k"));
        cache.store("k", json!({"requests": 1}));
        assert!(cache.fresh("k").is_none());
        // Still exact: the next reader computes.
        assert!(cache.begin_refresh("k"));
    }
}
