//! Per-invocation and process-local limits. Persisted usage is checked by the Store.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Quota {
    pub count: usize,
    pub bytes: usize,
}

#[derive(Debug)]
pub(crate) struct PluginLimits {
    log_line: usize,
    log_call: Quota,
    log_rate: Quota,
    kv_call: Quota,
    kv_rate: Quota,
    pub kv_key: usize,
    pub kv_value: usize,
    pub storage: Quota,
    pub migration_input: Quota,
    pub migration_snapshot: Quota,
    active_ids: usize,
}

impl Default for PluginLimits {
    fn default() -> Self {
        Self {
            log_line: 4096,
            log_call: Quota {
                count: 16,
                bytes: 16 * 1024,
            },
            log_rate: Quota {
                count: 64,
                bytes: 64 * 1024,
            },
            kv_call: Quota {
                count: 32,
                bytes: 256 * 1024,
            },
            kv_rate: Quota {
                count: 64,
                bytes: 512 * 1024,
            },
            kv_key: 255,
            kv_value: 64 * 1024,
            storage: Quota {
                count: 512,
                bytes: 4 * 1024 * 1024,
            },
            migration_input: Quota {
                count: 1024,
                bytes: 8 * 1024 * 1024,
            },
            // Conflict detection may need the full old key set plus new, absent keys.
            migration_snapshot: Quota {
                count: 1024,
                bytes: 8 * 1024 * 1024,
            },
            active_ids: 4096,
        }
    }
}

#[derive(Clone, Copy)]
enum Resource {
    Log,
    Kv,
}

// Keep sub-unit debt in billionths. Both dimensions refill fully in one second.
#[derive(Default)]
struct Bucket {
    last: Option<Instant>,
    count: u128,
    bytes: u128,
}

impl Bucket {
    fn take(&mut self, now: Instant, limit: Quota, bytes: usize) -> bool {
        const SECOND: u128 = 1_000_000_000;
        let elapsed = self.last.map_or(0, |last| {
            now.saturating_duration_since(last).as_nanos().min(SECOND)
        });
        self.last = Some(self.last.unwrap_or(now).max(now));
        self.count = self.count.saturating_sub(elapsed * limit.count as u128);
        self.bytes = self.bytes.saturating_sub(elapsed * limit.bytes as u128);
        let next_count = self.count + SECOND;
        let next_bytes = self.bytes + SECOND * bytes as u128;
        if next_count > SECOND * limit.count as u128 || next_bytes > SECOND * limit.bytes as u128 {
            return false;
        }
        self.count = next_count;
        self.bytes = next_bytes;
        true
    }
}

#[derive(Default)]
struct Rates {
    log: Bucket,
    kv: Bucket,
}

#[derive(Default)]
pub(crate) struct PluginBudgets {
    limits: PluginLimits,
    plugins: Mutex<HashMap<String, Rates>>,
}

impl PluginBudgets {
    fn take(&self, id: &str, resource: Resource, bytes: usize, now: Instant) -> bool {
        let mut plugins = self.plugins.lock().unwrap();
        if plugins.len() >= self.limits.active_ids && !plugins.contains_key(id) {
            // Both buckets are necessarily full after a minute without an attempt.
            plugins.retain(|_, rates| {
                rates.log.last.max(rates.kv.last).is_some_and(|last| {
                    now.saturating_duration_since(last) <= Duration::from_secs(60)
                })
            });
            if plugins.len() >= self.limits.active_ids {
                return false;
            }
        }
        let rates = plugins.entry(id.to_owned()).or_default();
        match resource {
            Resource::Log => rates.log.take(now, self.limits.log_rate, bytes),
            Resource::Kv => rates.kv.take(now, self.limits.kv_rate, bytes),
        }
    }
}

#[derive(Default)]
struct Usage {
    attempts: usize,
    accepted: Quota,
}

impl Usage {
    fn attempt(&mut self, limit: Quota) -> bool {
        self.attempts = self.attempts.saturating_add(1);
        self.attempts <= limit.count * 2 && self.accepted.count < limit.count
    }

    fn charge(&mut self, limit: Quota, bytes: usize, shared: impl FnOnce() -> bool) -> bool {
        if bytes > limit.bytes - self.accepted.bytes || !shared() {
            return false;
        }
        self.accepted.count += 1;
        self.accepted.bytes += bytes;
        true
    }
}

pub(crate) struct InvocationBudget {
    shared: Arc<PluginBudgets>,
    log: Usage,
    kv: Usage,
}

impl InvocationBudget {
    pub fn new(shared: Arc<PluginBudgets>) -> Self {
        Self {
            shared,
            log: Usage::default(),
            kv: Usage::default(),
        }
    }

    pub fn log(&mut self, id: &str, message: &str, emit: impl FnOnce(&str)) -> Result<(), String> {
        let limits = &self.shared.limits;
        if !self.log.attempt(limits.log_call) {
            return Err("log_rate_limited".into());
        }
        let line = format!("[plugin {id}] {message}\n");
        if line.len() > limits.log_line {
            return Err("log_too_large".into());
        }
        if !self.log.charge(limits.log_call, line.len(), || {
            self.shared
                .take(id, Resource::Log, line.len(), Instant::now())
        }) {
            return Err("log_rate_limited".into());
        }
        emit(&line);
        Ok(())
    }

    pub fn kv_write(&mut self, id: &str, key: &str, value: Option<&str>) -> Result<(), String> {
        let limits = &self.shared.limits;
        if !self.kv.attempt(limits.kv_call) {
            return Err("kv_rate_limited".into());
        }
        // A delete may clean up a legacy long key, but still pays for its bytes.
        if value.is_some() && key.len() > limits.kv_key {
            return Err("kv_key_too_large".into());
        }
        // The transaction can allow a strictly smaller legacy oversized value.
        let value_bytes = value.map_or(0, str::len);
        if value_bytes > limits.kv_call.bytes {
            return Err("kv_value_too_large".into());
        }
        let bytes = key.len() + value_bytes;
        if !self.kv.charge(limits.kv_call, bytes, || {
            self.shared.take(id, Resource::Kv, bytes, Instant::now())
        }) {
            return Err("kv_rate_limited".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_budget_counts_rendered_bytes() {
        let line = "[plugin a] 界\n";
        let shared = Arc::new(PluginBudgets {
            limits: PluginLimits {
                log_line: line.len(),
                log_call: Quota {
                    count: 3,
                    bytes: line.len() * 2,
                },
                ..Default::default()
            },
            ..Default::default()
        });
        let mut call = InvocationBudget::new(shared);
        let mut output = String::new();
        let mut log = |msg: &str| call.log("a", msg, |s| output.push_str(s));
        assert_eq!(log("界!").unwrap_err(), "log_too_large");
        log("界").unwrap();
        log("界").unwrap();
        assert_eq!(log("").unwrap_err(), "log_rate_limited");
        assert_eq!(output, line.repeat(2));
    }

    #[test]
    fn calls_count_bytes_and_bound_rejected_attempts() {
        let shared = Arc::new(PluginBudgets {
            limits: PluginLimits {
                kv_call: Quota { count: 2, bytes: 5 },
                ..Default::default()
            },
            ..Default::default()
        });
        let mut call = InvocationBudget::new(shared.clone());
        call.kv_write("a", "k", Some("界")).unwrap();
        assert_eq!(
            call.kv_write("a", "ab", None).unwrap_err(),
            "kv_rate_limited"
        );
        call.kv_write("a", "b", None).unwrap();
        assert_eq!(
            call.kv_write("a", "", Some("")).unwrap_err(),
            "kv_rate_limited"
        );
        let mut call = InvocationBudget::new(shared);
        for _ in 0..4 {
            assert_eq!(
                call.kv_write("a", &"x".repeat(256), Some("")).unwrap_err(),
                "kv_key_too_large"
            );
        }
        assert_eq!(
            call.kv_write("a", "a", None).unwrap_err(),
            "kv_rate_limited"
        );
    }

    #[test]
    fn deletes_pay_shared_count_and_key_bytes_even_for_legacy_keys() {
        let key = "界".repeat(86);
        let shared = Arc::new(PluginBudgets {
            limits: PluginLimits {
                kv_rate: Quota {
                    count: 2,
                    bytes: key.len(),
                },
                ..Default::default()
            },
            ..Default::default()
        });
        // Check the bucket without allowing wall-clock refill during the test.
        let start = Instant::now();
        let mut call = InvocationBudget::new(shared.clone());
        assert_eq!(
            call.kv_write("a", &key, Some("")).unwrap_err(),
            "kv_key_too_large"
        );
        call.kv_write("a", &key, None).unwrap();
        assert!(!shared.take("a", Resource::Kv, 1, start));
        assert!(shared.take("a", Resource::Kv, 0, start));
        assert!(!shared.take("a", Resource::Kv, 0, start));
        assert!(shared.take("b", Resource::Kv, key.len(), start));
    }

    #[test]
    fn refill_preserves_fractions_and_never_partially_charges() {
        let shared = PluginBudgets {
            limits: PluginLimits {
                log_rate: Quota {
                    count: 2,
                    bytes: 10,
                },
                active_ids: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        let start = Instant::now();
        let take = |id, bytes, ms| {
            shared.take(id, Resource::Log, bytes, start + Duration::from_millis(ms))
        };
        assert!(take("a", 9, 0));
        assert!(!take("a", 2, 0));
        assert!(take("a", 1, 0));
        assert!(!take("a", 1, 250));
        assert!(!take("a", 6, 500));
        assert!(take("a", 5, 500));
        assert!(shared.take("a", Resource::Kv, 20, start));
        assert!(take("b", 10, 500));
        assert!(!take("c", 1, 501));
        assert!(!take("a", 11, 60_500));
        assert!(!take("c", 1, 60_500));
        assert!(take("c", 1, 60_501));
        assert!(!take("b", 1, 60_501));
    }

    #[test]
    fn only_one_thread_can_spend_the_last_slot() {
        let shared = PluginBudgets::default();
        let now = Instant::now();
        for _ in 1..shared.limits.kv_rate.count {
            assert!(shared.take("a", Resource::Kv, 1, now));
        }
        std::thread::scope(|scope| {
            let take = || shared.take("a", Resource::Kv, 1, now);
            let first = scope.spawn(take);
            let second = scope.spawn(take);
            assert_ne!(first.join().unwrap(), second.join().unwrap());
        });
    }
}
