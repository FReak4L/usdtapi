//! `O(1)` bounded in-memory Token-Bucket rate limiter keyed by fixed-size [`IpAddr`]
//! emitting IETF `RateLimit-Policy` / `RateLimit` (RFC 8941) and `Retry-After`.
//!
//! Hardened in v0.2.0 (`CR-H4`):
//! - Keys buckets by fixed-size `IpAddr` (zero `String` heap allocation per request).
//! - Trusts `X-Forwarded-For` (walking from the **rightmost** untrusted hop) ONLY when the
//!   TCP peer IP is listed in `USDTAPI_TRUSTED_PROXIES`.
//! - Replaces full-map `clear()` with bounded eviction of idle/full buckets only.
//! - Includes dedicated per-IP failed-authentication brute-force throttling (`5 failures / 60s`).

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Mutex;
use std::time::Instant;

use axum::http::HeaderMap;

use crate::config::{IpNet, is_trusted_proxy};

const MAX_TRACKED_IPS: usize = 50_000;
const MAX_AUTH_FAIL_IPS: usize = 10_000;
const AUTH_FAIL_WINDOW_SECS: u64 = 60;
const AUTH_FAIL_MAX_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

#[derive(Debug, Clone)]
struct AuthFailWindow {
    failures: u32,
    window_start: Instant,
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

/// Bounded in-memory token bucket rate limiter + failed-auth brute-force guard.
#[derive(Debug, Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
    auth_failures: Mutex<HashMap<IpAddr, AuthFailWindow>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self {
            buckets: Mutex::new(HashMap::with_capacity(256)),
            auth_failures: Mutex::new(HashMap::with_capacity(64)),
        }
    }

    /// Evaluate and consume 1 token for `ip` under dynamic `(rpm, burst)`.
    pub fn check(&self, ip: IpAddr, rpm: u32, burst: u32) -> RateLimitDecision {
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

        // Bounded eviction of idle/refilled buckets only (never wipes active throttled buckets!)
        if guard.len() >= MAX_TRACKED_IPS && !guard.contains_key(&ip) {
            guard.retain(|_, b| now.duration_since(b.last_refill).as_secs() < 60);
            if guard.len() >= MAX_TRACKED_IPS {
                // Evict oldest ~25% of entries deterministically rather than wiping active throttles.
                let mut by_age: Vec<(IpAddr, Instant)> =
                    guard.iter().map(|(&k, v)| (k, v.last_refill)).collect();
                by_age.sort_by_key(|(_, ts)| *ts);
                let drop_n = (MAX_TRACKED_IPS / 4).max(1);
                for (old_ip, _) in by_age.into_iter().take(drop_n) {
                    guard.remove(&old_ip);
                }
            }
        }

        let bucket = guard.entry(ip).or_insert_with(|| Bucket {
            tokens: capacity,
            last_refill: now,
        });

        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            bucket.tokens = elapsed.mul_add(rate_per_sec, bucket.tokens).min(capacity);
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

    /// Check whether `ip` is currently locked out due to repeated failed auth attempts.
    pub fn check_auth_lockout(&self, ip: IpAddr) -> Option<u64> {
        let now = Instant::now();
        let Ok(mut guard) = self.auth_failures.lock() else {
            return None;
        };
        if let Some(entry) = guard.get(&ip) {
            let elapsed = now.duration_since(entry.window_start).as_secs();
            if elapsed >= AUTH_FAIL_WINDOW_SECS {
                guard.remove(&ip);
                return None;
            }
            if entry.failures >= AUTH_FAIL_MAX_ATTEMPTS {
                return Some((AUTH_FAIL_WINDOW_SECS - elapsed).max(1));
            }
        }
        None
    }

    /// Record a failed auth attempt for `ip` with bounded `10_000`-entry `DoS` eviction.
    pub fn record_auth_failure(&self, ip: IpAddr) {
        let now = Instant::now();
        let Ok(mut guard) = self.auth_failures.lock() else {
            return;
        };
        if guard.len() >= MAX_AUTH_FAIL_IPS && !guard.contains_key(&ip) {
            guard.retain(|_, v| {
                now.duration_since(v.window_start).as_secs() < AUTH_FAIL_WINDOW_SECS
            });
            if guard.len() >= MAX_AUTH_FAIL_IPS {
                // Evict oldest ~25% of entries deterministically so distributed invalid-token
                // floods cannot cause unbounded memory growth or O(N^2) mutex stalls.
                let mut by_age: Vec<(IpAddr, Instant)> =
                    guard.iter().map(|(&k, v)| (k, v.window_start)).collect();
                by_age.sort_by_key(|(_, ts)| *ts);
                let drop_n = (MAX_AUTH_FAIL_IPS / 4).max(1);
                for (old_ip, _) in by_age.into_iter().take(drop_n) {
                    guard.remove(&old_ip);
                }
            }
        }
        let entry = guard.entry(ip).or_insert_with(|| AuthFailWindow {
            failures: 0,
            window_start: now,
        });
        if now.duration_since(entry.window_start).as_secs() >= AUTH_FAIL_WINDOW_SECS {
            entry.failures = 1;
            entry.window_start = now;
        } else {
            entry.failures = entry.failures.saturating_add(1);
        }
    }
}

/// Extract the true client [`IpAddr`].
///
/// Only honors `X-Forwarded-For` / `X-Real-IP` when the TCP peer matches `trusted_proxies`
/// (exact host or CIDR prefix), walking ALL `X-Forwarded-For` header values in reverse header
/// and raw-byte token order so multi-header spoofing and non-UTF8 `obs-text` bytes cannot hide
/// trailing proxy-appended hops. Falls back to `X-Real-IP` ONLY when no `X-Forwarded-For`
/// header is present at all and rejects trusted-proxy values in `X-Real-IP`.
pub fn extract_client_ip(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    trusted_proxies: &[IpNet],
) -> IpAddr {
    let peer = peer_ip.unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    if !is_trusted_proxy(peer, trusted_proxies) {
        return peer;
    }

    let xff_values: Vec<_> = headers.get_all("x-forwarded-for").iter().collect();
    if !xff_values.is_empty() {
        // Walk reverse header order & reverse raw-byte token order (handles non-UTF8 obs-text safely).
        for val in xff_values.into_iter().rev() {
            for token in val.as_bytes().split(|&b| b == b',').rev() {
                if let Ok(candidate) = std::str::from_utf8(token)
                    && let Ok(ip) = candidate.trim().parse::<IpAddr>()
                    && !is_trusted_proxy(ip, trusted_proxies)
                {
                    return ip;
                }
            }
        }
        // X-Forwarded-For existed: NEVER fall back to X-Real-IP.
        return peer;
    }

    if let Some(xri) = headers
        .get_all("x-real-ip")
        .iter()
        .next_back()
        .and_then(|v| v.to_str().ok())
        && let Ok(ip) = xri.trim().parse::<IpAddr>()
        && !is_trusted_proxy(ip, trusted_proxies)
    {
        return ip;
    }

    peer
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;

    #[test]
    fn token_bucket_enforces_burst_and_emits_ietf_headers() {
        let rl = RateLimiter::new();
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        for _ in 0..3 {
            let d = rl.check(ip, 60, 3);
            assert!(d.allowed);
        }
        let blocked = rl.check(ip, 60, 3);
        assert!(!blocked.allowed);
        assert_eq!(blocked.remaining, 0);
        assert!(blocked.reset_sec >= 1);
        assert_eq!(blocked.policy_header(), "\"public\";q=60;w=60");
    }

    #[test]
    fn untrusted_peer_cannot_spoof_xff_and_trusted_proxy_uses_rightmost_hop() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("1.2.3.4, 203.0.113.9"),
        );

        let trusted = [IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))];
        let untrusted_peer = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7));
        // Untrusted peer -> ignores spoofed XFF completely
        assert_eq!(
            extract_client_ip(Some(untrusted_peer), &h, &trusted),
            untrusted_peer
        );

        // Trusted reverse proxy -> picks rightmost non-proxy hop (203.0.113.9), ignoring spoofed 1.2.3.4!
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h, &trusted),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9))
        );
    }

    #[test]
    fn cidr_trusted_proxies_match_ipv4_and_ipv6_hops() {
        let trusted = [
            IpNet::parse("10.0.0.0/8")
                .unwrap_or_else(|| IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))),
            IpNet::parse("2001:db8::/32")
                .unwrap_or_else(|| IpNet::from(IpAddr::V6(Ipv6Addr::LOCALHOST))),
        ];
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("198.51.100.77, 10.42.0.5, 2001:db8::99"),
        );
        // Peer inside 10.0.0.0/8 CIDR; trailing proxy hops in 10/8 and 2001:db8::/32 are skipped.
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))), &h, &trusted),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 77))
        );
    }

    #[test]
    fn multi_header_xff_uses_rightmost_header_defeating_first_header_spoofing() {
        let mut h = HeaderMap::new();
        h.append(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("1.1.1.1"),
        );
        h.append(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("2.2.2.2"),
        );
        let trusted = [IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))];
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h, &trusted),
            IpAddr::V4(Ipv4Addr::new(2, 2, 2, 2))
        );
    }

    #[test]
    fn obs_text_in_first_xff_header_neither_hides_trailing_hop_nor_falls_back_to_xri() {
        let trusted = [IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))];

        // Case 1: obs-text in leading token, valid client IP in trailing token -> extracts client IP.
        let mut h1 = HeaderMap::new();
        if let Ok(val) = axum::http::HeaderValue::from_bytes(b"\xffbad, 198.51.100.44") {
            h1.append("x-forwarded-for", val);
        }
        h1.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("203.0.113.1"),
        );
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h1, &trusted),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 44))
        );

        // Case 2: obs-text-only XFF header -> MUST NOT fall back to spoofed x-real-ip.
        let mut h2 = HeaderMap::new();
        if let Ok(val) = axum::http::HeaderValue::from_bytes(b"\xff\xfe-invalid") {
            h2.append("x-forwarded-for", val);
        }
        h2.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("203.0.113.2"),
        );
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h2, &trusted),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
    }

    #[test]
    fn trusted_proxy_only_xff_never_falls_back_to_xri_and_xri_rejects_trusted_proxies() {
        let trusted = [
            IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            IpNet::parse("10.0.0.0/8")
                .unwrap_or_else(|| IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))),
        ];

        // XFF contains only trusted proxies -> returns peer, NOT x-real-ip.
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("10.0.0.1, 127.0.0.1"),
        );
        h.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("198.51.100.88"),
        );
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h, &trusted),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );

        // No XFF, but x-real-ip itself is in trusted_proxies -> rejected, returns peer.
        let mut h_xri_trusted = HeaderMap::new();
        h_xri_trusted.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("10.20.30.40"),
        );
        assert_eq!(
            extract_client_ip(
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                &h_xri_trusted,
                &trusted
            ),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );

        // No XFF, valid untrusted x-real-ip -> accepted.
        let mut h_xri_ok = HeaderMap::new();
        h_xri_ok.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("203.0.113.55"),
        );
        assert_eq!(
            extract_client_ip(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), &h_xri_ok, &trusted),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 55))
        );
    }

    #[test]
    fn auth_failures_map_is_strictly_bounded_under_distributed_flood() {
        let rl = RateLimiter::new();
        for i in 0..10_500u32 {
            let ip = IpAddr::V4(Ipv4Addr::from(0x0a00_0000u32 + i));
            rl.record_auth_failure(ip);
        }
        let len = rl.auth_failures.lock().map_or(usize::MAX, |g| g.len());
        assert!(
            len <= MAX_AUTH_FAIL_IPS,
            "auth_failures map exceeded hard DoS cap: {len} > {MAX_AUTH_FAIL_IPS}"
        );
    }
}
