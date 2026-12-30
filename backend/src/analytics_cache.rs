//! Short cache for the unbounded `period=all` aggregates. They scan the whole
//! request table, so a console refresh per finished request would stack full
//! scans on a large gateway. A value is served while it is younger than the
//! TTL; once it is older, the next reader recomputes, and readers arriving
//! during that recomputation still get the previous value (at most one refresh
//! old). Ordinary writes rely on the TTL. A history clear also retires all
//! outstanding refresh claims so an older read cannot repopulate the cache.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

#[derive(Clone)]
pub struct AllTimeCache {
    inner: Arc<Mutex<CacheState>>,
    ttl: Duration,
}

#[derive(Default)]
struct CacheState {
    generation: u64,
    entries: HashMap<String, Cached>,
}

#[derive(Clone)]
struct Cached {
    // A cold refresh has no result yet. It must miss both reads.
    value: Option<Value>,
    at: Instant,
    refreshing: bool,
}

/// Owns the refresh claim across the await, including cancellation and unwinding.
pub(crate) struct RefreshGuard<'a> {
    cache: &'a AllTimeCache,
    key: &'a str,
    generation: u64,
    armed: bool,
}

impl RefreshGuard<'_> {
    pub(crate) fn store(mut self, value: Value) {
        let mut state = self.cache.inner.lock().unwrap();
        if state.generation == self.generation {
            state.store(self.key, value);
        }
        // The store released this claim. A new reader may already own the next one.
        self.armed = false;
    }
}

impl Drop for RefreshGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.cache.inner.lock().unwrap();
            if state.generation == self.generation {
                state.end_refresh(self.key);
            }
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
            inner: Default::default(),
            ttl,
        }
    }

    pub(crate) fn invalidate(&self) {
        let mut state = self.inner.lock().unwrap();
        state.generation += 1;
        state.entries.clear();
    }

    /// The stored value while it is within the TTL.
    pub fn fresh(&self, key: &str) -> Option<Value> {
        let entries = &self.inner.lock().unwrap().entries;
        entries
            .get(key)
            .filter(|entry| entry.at.elapsed() < self.ttl)
            .and_then(|entry| entry.value.clone())
    }

    /// The stored value regardless of age; `None` while the very first read of
    /// the key is still running.
    pub fn stale(&self, key: &str) -> Option<Value> {
        let entries = &self.inner.lock().unwrap().entries;
        entries.get(key).and_then(|entry| entry.value.clone())
    }

    pub(crate) fn try_refresh<'a>(&'a self, key: &'a str) -> Option<RefreshGuard<'a>> {
        let mut state = self.inner.lock().unwrap();
        if !state.begin_refresh(key) {
            return None;
        }
        Some(RefreshGuard {
            cache: self,
            key,
            generation: state.generation,
            armed: true,
        })
    }

    /// Claims the refresh for `key`; `false` when another reader already holds it.
    pub fn begin_refresh(&self, key: &str) -> bool {
        self.inner.lock().unwrap().begin_refresh(key)
    }

    pub fn store(&self, key: &str, value: Value) {
        self.inner.lock().unwrap().store(key, value);
    }

    pub fn end_refresh(&self, key: &str) {
        self.inner.lock().unwrap().end_refresh(key);
    }
}

impl CacheState {
    fn begin_refresh(&mut self, key: &str) -> bool {
        let entries = &mut self.entries;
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
                    },
                );
                true
            }
        }
    }

    fn store(&mut self, key: &str, value: Value) {
        self.entries.insert(
            key.to_string(),
            Cached {
                value: Some(value),
                at: Instant::now(),
                refreshing: false,
            },
        );
    }

    /// Releases a failed refresh; the previous value is kept.
    fn end_refresh(&mut self, key: &str) {
        let entries = &mut self.entries;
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
        assert!(!cache.inner.lock().unwrap().entries.contains_key("k"));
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
    fn clearing_history_retires_both_completed_and_cancelled_refreshes() {
        let cache = AllTimeCache::default();
        cache.store("all", json!(100));
        let old = cache.try_refresh("all").unwrap();
        let cancelled = cache.try_refresh("usage").unwrap();
        cache.invalidate();
        assert!(cache.stale("all").is_none());

        let current = cache.try_refresh("all").unwrap();
        let usage = cache.try_refresh("usage").unwrap();
        old.store(json!(100));
        drop(cancelled);
        assert!(cache.stale("all").is_none());
        assert!(cache.try_refresh("all").is_none());
        assert!(cache.try_refresh("usage").is_none());
        current.store(json!(1));
        usage.store(json!(1));
        assert_eq!(cache.fresh("all"), Some(json!(1)));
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
