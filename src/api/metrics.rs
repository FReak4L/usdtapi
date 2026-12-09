//! Zero-crate Prometheus Exposition Format `0.0.4` registry backed by lock-free
//! `AtomicU64` counters, gauges, and logarithmic latency histogram buckets.
//!
//! Hardened in v0.2.0 (`CR-H7`, `CR-M17`):
//! - Every metric family emits strict `# HELP` and `# TYPE` headers.
//! - Multi-label source metrics are grouped contiguously (zero interleaved families).
//! - HTTP response status classes (`2xx`, `304`, `4xx`, `5xx`) are mutually exclusive;
//!   `429` rate limits are exposed as a dedicated `usdtapi_http_rate_limited_total` counter.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::domain::MarketSnapshot;

/// Logarithmic latency histogram boundaries in seconds (`5 ms` to `10 s`).
pub const LATENCY_BUCKETS_SEC: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Lock-free atomic metrics registry.
#[derive(Debug)]
pub struct MetricsRegistry {
    pub http_requests_total: AtomicU64,
    pub http_2xx_total: AtomicU64,
    pub http_304_total: AtomicU64,
    pub http_4xx_total: AtomicU64,
    pub http_429_total: AtomicU64,
    pub http_5xx_total: AtomicU64,
    pub sse_active_clients: AtomicU64,
    pub alerts_fired_total: AtomicU64,
    pub webhooks_delivered_total: AtomicU64,
    pub webhooks_failed_total: AtomicU64,
    latency_buckets: [AtomicU64; 12], // 11 finite bounds + +Inf
    latency_sum_micros: AtomicU64,
    latency_count: AtomicU64,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            http_requests_total: AtomicU64::new(0),
            http_2xx_total: AtomicU64::new(0),
            http_304_total: AtomicU64::new(0),
            http_4xx_total: AtomicU64::new(0),
            http_429_total: AtomicU64::new(0),
            http_5xx_total: AtomicU64::new(0),
            sse_active_clients: AtomicU64::new(0),
            alerts_fired_total: AtomicU64::new(0),
            webhooks_delivered_total: AtomicU64::new(0),
            webhooks_failed_total: AtomicU64::new(0),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_sum_micros: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
        }
    }

    /// Observe a single HTTP response status and duration in seconds (`O(1)`).
    pub fn observe_http(&self, status: u16, duration_sec: f64) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        match status {
            200..=299 => {
                self.http_2xx_total.fetch_add(1, Ordering::Relaxed);
            }
            304 => {
                self.http_304_total.fetch_add(1, Ordering::Relaxed);
            }
            429 => {
                self.http_429_total.fetch_add(1, Ordering::Relaxed);
                self.http_4xx_total.fetch_add(1, Ordering::Relaxed);
            }
            400..=499 => {
                self.http_4xx_total.fetch_add(1, Ordering::Relaxed);
            }
            500..=599 => {
                self.http_5xx_total.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }

        for (i, &bound) in LATENCY_BUCKETS_SEC.iter().enumerate() {
            if duration_sec <= bound {
                self.latency_buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.latency_buckets[11].fetch_add(1, Ordering::Relaxed);
        self.latency_sum_micros.fetch_add(
            (duration_sec.max(0.0) * 1_000_000.0) as u64,
            Ordering::Relaxed,
        );
        self.latency_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Render strictly valid Prometheus Exposition Format `0.0.4` text output.
    pub fn render_prometheus(&self, snapshot: &MarketSnapshot, now_unix: i64) -> String {
        let mut out = String::with_capacity(3072);

        let _ = writeln!(
            out,
            "# HELP usdtapi_http_requests_total Total HTTP requests served."
        );
        let _ = writeln!(out, "# TYPE usdtapi_http_requests_total counter");
        let _ = writeln!(
            out,
            "usdtapi_http_requests_total {}",
            self.http_requests_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_http_responses_total Mutually exclusive HTTP responses by status class."
        );
        let _ = writeln!(out, "# TYPE usdtapi_http_responses_total counter");
        let _ = writeln!(
            out,
            "usdtapi_http_responses_total{{class=\"2xx\"}} {}",
            self.http_2xx_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "usdtapi_http_responses_total{{class=\"304\"}} {}",
            self.http_304_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "usdtapi_http_responses_total{{class=\"4xx\"}} {}",
            self.http_4xx_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "usdtapi_http_responses_total{{class=\"5xx\"}} {}",
            self.http_5xx_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_http_rate_limited_total Total HTTP 429 rate-limited responses."
        );
        let _ = writeln!(out, "# TYPE usdtapi_http_rate_limited_total counter");
        let _ = writeln!(
            out,
            "usdtapi_http_rate_limited_total {}",
            self.http_429_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_http_request_duration_seconds Logarithmic HTTP latency histogram."
        );
        let _ = writeln!(
            out,
            "# TYPE usdtapi_http_request_duration_seconds histogram"
        );
        for (i, &bound) in LATENCY_BUCKETS_SEC.iter().enumerate() {
            let _ = writeln!(
                out,
                "usdtapi_http_request_duration_seconds_bucket{{le=\"{bound}\"}} {}",
                self.latency_buckets[i].load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "usdtapi_http_request_duration_seconds_bucket{{le=\"+Inf\"}} {}",
            self.latency_buckets[11].load(Ordering::Relaxed)
        );
        let sum_sec = (self.latency_sum_micros.load(Ordering::Relaxed) as f64) / 1_000_000.0;
        let _ = writeln!(
            out,
            "usdtapi_http_request_duration_seconds_sum {sum_sec:.6}"
        );
        let _ = writeln!(
            out,
            "usdtapi_http_request_duration_seconds_count {}",
            self.latency_count.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_sse_active_clients Active SSE streaming clients."
        );
        let _ = writeln!(out, "# TYPE usdtapi_sse_active_clients gauge");
        let _ = writeln!(
            out,
            "usdtapi_sse_active_clients {}",
            self.sse_active_clients.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_alerts_fired_total Total crossing alerts triggered."
        );
        let _ = writeln!(out, "# TYPE usdtapi_alerts_fired_total counter");
        let _ = writeln!(
            out,
            "usdtapi_alerts_fired_total {}",
            self.alerts_fired_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_webhooks_delivered_total Successful alert webhook HTTPS deliveries."
        );
        let _ = writeln!(out, "# TYPE usdtapi_webhooks_delivered_total counter");
        let _ = writeln!(
            out,
            "usdtapi_webhooks_delivered_total {}",
            self.webhooks_delivered_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP usdtapi_webhooks_failed_total Failed or SSRF-blocked alert webhook deliveries."
        );
        let _ = writeln!(out, "# TYPE usdtapi_webhooks_failed_total counter");
        let _ = writeln!(
            out,
            "usdtapi_webhooks_failed_total {}",
            self.webhooks_failed_total.load(Ordering::Relaxed)
        );

        if let Some(ref usdt) = snapshot.usdt {
            let age = now_unix.saturating_sub(usdt.fetched_at_unix).max(0);
            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_median_toman Current trusted USDT median in Tomans."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_median_toman gauge");
            let _ = writeln!(out, "usdtapi_usdt_median_toman {}", usdt.stats.median_toman);

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_trusted_exchanges Number of trusted exchanges in quorum."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_trusted_exchanges gauge");
            let _ = writeln!(
                out,
                "usdtapi_usdt_trusted_exchanges {}",
                usdt.stats.trusted_count
            );

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_excluded_exchanges Number of excluded exchanges."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_excluded_exchanges gauge");
            let _ = writeln!(
                out,
                "usdtapi_usdt_excluded_exchanges {}",
                usdt.stats.excluded_count
            );

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_mad_pct Median Absolute Deviation in percent."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_mad_pct gauge");
            let _ = writeln!(out, "usdtapi_usdt_mad_pct {:.4}", usdt.stats.mad_pct);

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_log_dispersion_bps RMS log price dispersion in basis points."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_log_dispersion_bps gauge");
            let _ = writeln!(
                out,
                "usdtapi_usdt_log_dispersion_bps {:.2}",
                usdt.stats.log_dispersion_bps
            );

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_snapshot_age_seconds Age of active USDT snapshot in seconds."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_snapshot_age_seconds gauge");
            let _ = writeln!(out, "usdtapi_usdt_snapshot_age_seconds {age}");

            let _ = writeln!(
                out,
                "# HELP usdtapi_usdt_quorum_ok Whether active USDT snapshot meets quorum (1 or 0)."
            );
            let _ = writeln!(out, "# TYPE usdtapi_usdt_quorum_ok gauge");
            let _ = writeln!(
                out,
                "usdtapi_usdt_quorum_ok {}",
                u8::from(usdt.stats.quorum_ok)
            );

            if !usdt.validators.is_empty() {
                let _ = writeln!(
                    out,
                    "# HELP usdtapi_validator_decisions Latest tick per-validator quote outcomes."
                );
                let _ = writeln!(out, "# TYPE usdtapi_validator_decisions gauge");
                for v in &usdt.validators {
                    let _ = writeln!(
                        out,
                        "usdtapi_validator_decisions{{validator=\"{}\",outcome=\"passed\"}} {}",
                        v.id, v.passed
                    );
                    let _ = writeln!(
                        out,
                        "usdtapi_validator_decisions{{validator=\"{}\",outcome=\"flagged\"}} {}",
                        v.id, v.flagged
                    );
                    let _ = writeln!(
                        out,
                        "usdtapi_validator_decisions{{validator=\"{}\",outcome=\"rejected\"}} {}",
                        v.id, v.rejected
                    );
                }
            }
        }

        // Group each per-source metric family contiguously (never interleave families!).
        if !snapshot.sources.is_empty() {
            let _ = writeln!(
                out,
                "# HELP usdtapi_source_consecutive_failures Per-source failure count."
            );
            let _ = writeln!(out, "# TYPE usdtapi_source_consecutive_failures gauge");
            for src in snapshot.sources.iter() {
                let _ = writeln!(
                    out,
                    "usdtapi_source_consecutive_failures{{source=\"{}\"}} {}",
                    src.id.as_str(),
                    src.consecutive_failures
                );
            }

            let _ = writeln!(
                out,
                "# HELP usdtapi_source_etag_hits_total Per-source conditional HTTP 304 ETag hits."
            );
            let _ = writeln!(out, "# TYPE usdtapi_source_etag_hits_total counter");
            for src in snapshot.sources.iter() {
                let _ = writeln!(
                    out,
                    "usdtapi_source_etag_hits_total{{source=\"{}\"}} {}",
                    src.id.as_str(),
                    src.etag_hits
                );
            }
        }

        out
    }
}
