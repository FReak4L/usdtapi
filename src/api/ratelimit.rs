//! `O(1)` bounded in-memory Token-Bucket rate limiter emitting IETF
//! `RateLimit-Policy` / `RateLimit` (RFC 8941 Structured Fields) and `Retry-After`.
//!
//! Capped at `50,000` tracked client keys with deterministic eviction to prevent
//! memory-exhaustion `DoS` from spoofed/distributed client IPs.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

const MAX_TRACKED_KEYS: usize = 50_000;

#[derive(Debug, Clone)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

/// Decision returned on every incoming request.
#[derive(Debug, Clone, Copy)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub quota_rpm: u32,
    pub remaining: u32,
    pub reset_sec: u64,
}

impl RateLimitDecision {
    /// Format RFC 8941 `RateLimit-Policy` header (`"public";q=<rpm>;w=60`).
    pub fn policy_header(self) -> String {
        format!("\"public\";q={};w=60", self.quota_rpm)
    }

    /// Format RFC 8941 `RateLimit` header (`"public";r=<remaining>;t=<reset_sec>`).
    pub fn state_header(self) -> String {
        format!("\"public\";r={};t={}", self.remaining, self.reset_sec)
    }
}

/// Bounded in-memory token bucket rate limiter (`O(1)` amortized per check).
#[derive(Debug, Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            buckets: Mutex::new(HashMap::with_capacity(256)),
        }
    }

    /// Evaluate and consume 1 token for `key` under dynamic `(rpm, burst)`.
    pub fn check(&self, key: &str, rpm: u32, burst: u32) -> RateLimitDecision {
        let now = Instant::now();
        let rate_per_sec = f64::from(rpm.max(1)) / 60.0;
        let capacity = f64::from(burst.max(1));

        let Ok(mut guard) = self.buckets.lock() else {
            return RateLimitDecision {
                allowed: true,
                quota_rpm: rpm,
                remaining: burst,
                reset_sec: 1,
            };
        };

        // Bounded eviction when cardinality approaches cap (prevents OOM attack)
        if guard.len() >= MAX_TRACKED_KEYS && !guard.contains_key(key) {
            guard.retain(|_, b| now.duration_since(b.last_refill).as_secs() < 120);
            if guard.len() >= MAX_TRACKED_KEYS {
                guard.clear();
            }
        }

        let bucket = guard.entry(key.to_owned()).or_insert_with(|| Bucket {
            tokens: capacity,
            last_refill: now,
        });

        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            bucket.tokens = (bucket.tokens + elapsed * rate_per_sec).min(capacity);
            bucket.last_refill = now;
        }

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            let remaining = bucket.tokens.floor() as u32;
            let missing = (capacity - bucket.tokens).max(0.0);
            let reset_sec = (missing / rate_per_sec).ceil().max(1.0) as u64;
            RateLimitDecision {
                allowed: true,
                quota_rpm: rpm,
                remaining,
                reset_sec,
            }
        } else {
            let need = (1.0 - bucket.tokens).max(0.0);
            let retry = (need / rate_per_sec).ceil().max(1.0) as u64;
            RateLimitDecision {
                allowed: false,
                quota_rpm: rpm,
                remaining: 0,
                reset_sec: retry,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_bucket_enforces_burst_and_emits_ietf_headers() {
        let rl = RateLimiter::new();
        for _ in 0..3 {
            let d = rl.check("127.0.0.1", 60, 3);
            assert!(d.allowed);
        }
        let blocked = rl.check("127.0.0.1", 60, 3);
        assert!(!blocked.allowed);
        assert_eq!(blocked.remaining, 0);
        assert!(blocked.reset_sec >= 1);
        assert_eq!(blocked.policy_header(), "\"public\";q=60;w=60");
    }
}
