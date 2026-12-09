//! Per-source circuit breaker with full-jitter exponential backoff and
//! decoupled background market poller publishing immutable `Arc<MarketSnapshot>`
//! via `tokio::sync::watch` (zero cache stampede).
//!
//! Hardened in v0.2.0:
//! - Distinct 64-bit PRNG seeds per source (no lockstep retries).
//! - Per-source `in_flight` guard prevents concurrent `HalfOpen` / manual overlaps.
//! - Evicts/skips stale cached quotes when a source is `Open` or past TTL, and tracks
//!   `any_usdt_updated` so total outages never falsely report `X-Data-Freshness: fresh`.
//! - `recompute_with_current_cache()` preserves LKG on quorum failure, updates crypto
//!   Toman conversions, and emits SSE events.
//! - RAII `Drop` guard on `manual_in_flight` prevents permanent lockups on cancel/timeout/panic.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, broadcast, watch};
use tracing::{debug, info, warn};

use crate::config::AssetsRuntimeConfig;
use crate::domain::{
    CircuitState, CryptoAsset, MarketSnapshot, RawExchangeQuote, SourceHealth, SourceId, TgjuAsset,
};
use crate::jalali::{format_jalali_tehran, format_rfc3339_utc, now_unix_secs};
use crate::quality::{QualityMemory, QualityParams, evaluate_usdt_quotes_with_memory};
use crate::sources::{ConditionalFetch, SourcePayload, fetch_source};

/// Per-source polling parameters controlled at runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceSchedule {
    pub enabled: bool,
    pub poll_interval_sec: u64,
    pub timeout_ms: u64,
}

impl Default for SourceSchedule {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval_sec: 60,
            timeout_ms: 6_000,
        }
    }
}

impl SourceSchedule {
    /// Build the default schedule for a built-in [`SourceId`] from `SOURCE_SPECS`.
    pub const fn default_for(id: SourceId) -> Self {
        Self {
            enabled: true,
            poll_interval_sec: id.default_poll_sec(),
            timeout_ms: id.default_timeout_ms(),
        }
    }
}

/// Snapshot of runtime poller settings consumed by the background loop.
#[derive(Debug, Clone, PartialEq)]
pub struct PollerSettings {
    pub quality: QualityParams,
    pub sources: HashMap<SourceId, SourceSchedule>,
    pub manual_poll_cooldown_sec: u64,
    pub assets: AssetsRuntimeConfig,
}

impl Default for PollerSettings {
    fn default() -> Self {
        let mut sources = HashMap::with_capacity(SourceId::ALL.len());
        for id in SourceId::ALL {
            sources.insert(id, SourceSchedule::default_for(id));
        }
        Self {
            quality: QualityParams::default(),
            sources,
            manual_poll_cooldown_sec: 10,
            assets: AssetsRuntimeConfig::default(),
        }
    }
}

/// Full-jitter exponential backoff circuit breaker (`Closed -> Open -> HalfOpen`).
#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    pub state: CircuitState,
    pub consecutive_failures: u32,
    pub failure_threshold: u32,
    pub base_backoff_sec: u64,
    pub max_backoff_sec: u64,
    pub next_retry_unix: Option<i64>,
    prng_state: u64,
}

impl CircuitBreaker {
    pub fn new(seed: u64) -> Self {
        // Never clamp distinct seeds to a shared constant; only guard against the Xorshift64 zero fixed-point.
        let non_zero_seed = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        Self {
            state: CircuitState::Closed,
            consecutive_failures: 0,
            failure_threshold: 3,
            base_backoff_sec: 15,
            max_backoff_sec: 600,
            next_retry_unix: None,
            prng_state: non_zero_seed,
        }
    }

    /// Whether a poll attempt is allowed at `now_unix`.
    pub fn allow_attempt(&mut self, now_unix: i64) -> bool {
        match self.state {
            CircuitState::Closed | CircuitState::HalfOpen => true,
            CircuitState::Open => {
                if let Some(next) = self.next_retry_unix
                    && now_unix >= next
                {
                    self.state = CircuitState::HalfOpen;
                    return true;
                }
                false
            }
        }
    }

    /// Record a successful upstream call (resets breaker to `Closed`).
    pub fn record_success(&mut self) {
        self.state = CircuitState::Closed;
        self.consecutive_failures = 0;
        self.next_retry_unix = None;
    }

    /// Record a failed upstream call and compute full-jitter exponential backoff.
    pub fn record_failure(&mut self, now_unix: i64) -> u64 {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let exp = self.consecutive_failures.saturating_sub(1).min(10);
        let cap = self
            .base_backoff_sec
            .saturating_mul(1u64 << exp)
            .min(self.max_backoff_sec);
        let jittered = self.full_jitter(cap).max(5);

        if self.consecutive_failures >= self.failure_threshold
            || self.state == CircuitState::HalfOpen
        {
            self.state = CircuitState::Open;
            self.next_retry_unix = Some(now_unix + jittered as i64);
        }
        jittered
    }

    /// Deterministic Xorshift64 full jitter in `[0, cap]`.
    fn full_jitter(&mut self, cap: u64) -> u64 {
        if cap == 0 {
            return 0;
        }
        let mut x = self.prng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.prng_state = x;
        x % (cap + 1)
    }
}

/// Internal per-source runtime state tracked by the coordinator.
#[derive(Debug)]
struct SourceState {
    id: SourceId,
    breaker: CircuitBreaker,
    in_flight: bool,
    last_attempt_unix: i64,
    last_success_unix: Option<i64>,
    last_error: Option<String>,
    last_latency_ms: Option<u64>,
    last_quote_count: usize,
    etag: Option<String>,
    etag_hits: u64,
    cached_usdt_quotes: Vec<RawExchangeQuote>,
}

impl SourceState {
    fn new(id: SourceId, idx: u64) -> Self {
        let seed =
            0x517C_C1B7_2722_0A95u64 ^ (idx.wrapping_add(1)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        Self {
            id,
            breaker: CircuitBreaker::new(seed),
            in_flight: false,
            last_attempt_unix: 0,
            last_success_unix: None,
            last_error: None,
            last_latency_ms: None,
            last_quote_count: 0,
            etag: None,
            etag_hits: 0,
            cached_usdt_quotes: Vec::new(),
        }
    }

    /// Whether cached USDT quotes from this source are still eligible for evaluation.
    ///
    /// Evicts sources whose circuit is `Open` or whose last success exceeded `max(3 * poll_interval, 300s)`.
    fn cached_quotes_fresh(&self, sched: &SourceSchedule, now_unix: i64) -> bool {
        if self.breaker.state == CircuitState::Open {
            return false;
        }
        let Some(last_ok) = self.last_success_unix else {
            return false;
        };
        let ttl = (sched.poll_interval_sec.saturating_mul(3)).max(300) as i64;
        now_unix.saturating_sub(last_ok) <= ttl
    }

    fn health(&self, sched: &SourceSchedule) -> SourceHealth {
        SourceHealth {
            id: self.id,
            tier: self.id.tier(),
            enabled: sched.enabled,
            poll_interval_sec: sched.poll_interval_sec,
            timeout_ms: sched.timeout_ms,
            circuit_state: self.breaker.state,
            consecutive_failures: self.breaker.consecutive_failures,
            last_success_unix: self.last_success_unix,
            last_success_utc: self.last_success_unix.map(format_rfc3339_utc),
            last_error: self.last_error.clone(),
            last_latency_ms: self.last_latency_ms,
            last_quote_count: self.last_quote_count,
            etag_hits: self.etag_hits,
            next_retry_unix: self.breaker.next_retry_unix,
        }
    }
}

/// Real-time market event pushed to public SSE subscribers on published snapshots.
#[derive(Debug, Clone, Serialize)]
pub struct MarketStreamEvent {
    pub event: String,
    pub version: u64,
    pub fetched_at_utc: String,
    pub median_toman: Option<i64>,
    pub best_buy_toman: Option<i64>,
    pub best_sell_toman: Option<i64>,
    pub trusted_count: usize,
    pub quorum_ok: bool,
}

/// Outcome of an admin-triggered manual poll (`POST /api/v1/admin/poll`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManualPollResult {
    Completed { version: u64, sources_polled: usize },
    InFlight,
    Cooldown { retry_after_sec: u64 },
}

/// RAII guard guaranteeing `manual_in_flight` resets even on cancellation, timeout, or panic.
struct AtomicFlagGuard<'a>(&'a AtomicBool);

impl Drop for AtomicFlagGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Thread-safe poller coordinator owning all upstream fetch state and publishing
/// immutable snapshots to `watch::Sender<Arc<MarketSnapshot>>`.
#[derive(Debug)]
pub struct MarketPoller {
    client: Client,
    snapshot_tx: watch::Sender<Arc<MarketSnapshot>>,
    event_tx: broadcast::Sender<MarketStreamEvent>,
    settings_rx: watch::Receiver<Arc<PollerSettings>>,
    inner: Mutex<PollerInner>,
    manual_in_flight: AtomicBool,
    last_manual_poll_unix: AtomicI64,
}

#[derive(Debug)]
struct PollerInner {
    version: u64,
    usdt_version: u64,
    crypto_version: u64,
    tgju_version: u64,
    sources: HashMap<SourceId, SourceState>,
    last_good_usdt: Option<Arc<crate::domain::UsdtSnapshot>>,
    last_good_gold: Arc<[TgjuAsset]>,
    last_good_fiat: Arc<[TgjuAsset]>,
    last_good_crypto: Arc<[CryptoAsset]>,
    /// Live `TON/IRT` Toman price piggybacked from Wallex (`TONTMN`) / Exir (`ton-irt`).
    last_ton_toman: Option<i64>,
    /// Cross-tick temporal memory for V5 frozen-quote, V6 velocity, V9 drift, and V10 EWMA trust.
    quality_memory: QualityMemory,
    /// Bounded 64-event replay ring supporting SSE `Last-Event-ID` reconnection catch-up.
    event_ring: VecDeque<MarketStreamEvent>,
}

impl PollerInner {
    fn collect_fresh_usdt_quotes(
        &self,
        settings: &PollerSettings,
        now_unix: i64,
    ) -> Vec<RawExchangeQuote> {
        let mut combined = Vec::new();
        for id in SourceId::ALL.into_iter().filter(|id| id.is_usdt_source()) {
            let Some(sched) = settings.sources.get(&id) else {
                continue;
            };
            if !sched.enabled {
                continue;
            }
            if let Some(st) = self.sources.get(&id)
                && st.cached_quotes_fresh(sched, now_unix)
            {
                combined.extend(st.cached_usdt_quotes.iter().cloned());
            }
        }
        combined
    }

    fn recompute_crypto_tomans(&mut self, assets_cfg: &AssetsRuntimeConfig) {
        let usdt_median = self
            .last_good_usdt
            .as_ref()
            .map(|u| u.stats.median_toman)
            .filter(|&m| m > 0);
        let mut updated: Vec<CryptoAsset> = self.last_good_crypto.to_vec();

        if let Some(m) = usdt_median {
            for c in &mut updated {
                if c.symbol == "TON" && self.last_ton_toman.is_some() {
                    continue;
                }
                c.price_toman =
                    ((i128::from(c.price_micro_usd) * i128::from(m) + 500_000) / 1_000_000) as i64;
                c.price_rial = c.price_toman.saturating_mul(10);
            }
        }

        // Synthesize live TON from Wallex/Exir TON/IRT when Binance TONUSDT is BREAK/absent.
        let ton_disabled = assets_cfg
            .disabled
            .iter()
            .any(|s| s.eq_ignore_ascii_case("TON"));
        if !ton_disabled && let Some(ton_toman) = self.last_ton_toman.filter(|&p| p > 0) {
            let micro_usd = usdt_median.map_or(0, |m| {
                ((i128::from(ton_toman) * 1_000_000 + i128::from(m) / 2) / i128::from(m)) as i64
            });
            let price_usd = (micro_usd as f64) / 1_000_000.0;
            let ton_asset = CryptoAsset {
                symbol: "TON".to_owned(),
                name: "Toncoin".to_owned(),
                name_fa: "تون‌کوین".to_owned(),
                price_micro_usd: micro_usd,
                price_usd,
                price_toman: ton_toman,
                price_rial: ton_toman.saturating_mul(10),
                change_24h_pct: 0.0,
                high_24h_usd: price_usd,
                low_24h_usd: price_usd,
            };
            if let Some(slot) = updated.iter_mut().find(|c| c.symbol == "TON") {
                *slot = ton_asset;
            } else {
                let pos = updated.len().min(2);
                updated.insert(pos, ton_asset);
            }
        }

        self.last_good_crypto = Arc::from(updated);
    }

    fn build_snapshot(
        &self,
        settings: &PollerSettings,
        now_unix: i64,
    ) -> (Arc<MarketSnapshot>, MarketStreamEvent) {
        let sources_health: Vec<SourceHealth> = SourceId::ALL
            .into_iter()
            .filter_map(|id| {
                let st = self.sources.get(&id)?;
                let sched = settings.sources.get(&id)?;
                Some(st.health(sched))
            })
            .collect();

        let snap = Arc::new(MarketSnapshot {
            version: self.version,
            usdt_version: self.usdt_version,
            crypto_version: self.crypto_version,
            tgju_version: self.tgju_version,
            fetched_at_unix: now_unix,
            fetched_at_utc: format_rfc3339_utc(now_unix),
            fetched_at_jalali: format_jalali_tehran(now_unix),
            usdt: self.last_good_usdt.clone(),
            crypto: Arc::clone(&self.last_good_crypto),
            gold: Arc::clone(&self.last_good_gold),
            fiat: Arc::clone(&self.last_good_fiat),
            sources: Arc::from(sources_health),
        });

        let ev = MarketStreamEvent {
            event: "market_update".to_owned(),
            version: snap.version,
            fetched_at_utc: snap.fetched_at_utc.clone(),
            median_toman: snap.usdt.as_ref().map(|u| u.stats.median_toman),
            best_buy_toman: snap.usdt.as_ref().map(|u| u.stats.best_buy_toman),
            best_sell_toman: snap.usdt.as_ref().and_then(|u| u.stats.best_sell_toman),
            trusted_count: snap.usdt.as_ref().map_or(0, |u| u.stats.trusted_count),
            quorum_ok: snap.usdt.as_ref().is_some_and(|u| u.stats.quorum_ok),
        };

        (snap, ev)
    }
}

impl MarketPoller {
    /// Create a new [`MarketPoller`] wired to snapshot watch & SSE broadcast channels.
    pub fn new(
        client: Client,
        snapshot_tx: watch::Sender<Arc<MarketSnapshot>>,
        event_tx: broadcast::Sender<MarketStreamEvent>,
        settings_rx: watch::Receiver<Arc<PollerSettings>>,
    ) -> Self {
        let mut sources = HashMap::with_capacity(SourceId::ALL.len());
        for (i, id) in SourceId::ALL.into_iter().enumerate() {
            sources.insert(id, SourceState::new(id, i as u64));
        }

        Self {
            client,
            snapshot_tx,
            event_tx,
            settings_rx,
            inner: Mutex::new(PollerInner {
                version: 0,
                usdt_version: 0,
                crypto_version: 0,
                tgju_version: 0,
                sources,
                last_good_usdt: None,
                last_good_gold: Arc::from([]),
                last_good_fiat: Arc::from([]),
                last_good_crypto: Arc::from([]),
                last_ton_toman: None,
                quality_memory: QualityMemory::new(),
                event_ring: VecDeque::with_capacity(64),
            }),
            manual_in_flight: AtomicBool::new(false),
            last_manual_poll_unix: AtomicI64::new(0),
        }
    }

    /// Run a single polling tick, fetching only due enabled sources (or all enabled if `force`).
    pub async fn poll_due(&self, force: bool) -> (u64, usize) {
        let settings = self.settings_rx.borrow().clone();
        let now = now_unix_secs();

        // Collect due jobs under a brief lock, enforcing per-source `in_flight` exclusivity.
        let (due_jobs, usdt_median) = {
            let mut inner = self.inner.lock().await;
            let median = inner
                .last_good_usdt
                .as_ref()
                .map_or(0, |u| u.stats.median_toman);

            let mut jobs = Vec::new();
            for id in SourceId::ALL {
                let Some(sched) = settings.sources.get(&id) else {
                    continue;
                };
                if !sched.enabled {
                    continue;
                }
                let Some(st) = inner.sources.get_mut(&id) else {
                    continue;
                };
                if st.in_flight {
                    continue;
                }
                let elapsed = now.saturating_sub(st.last_attempt_unix);
                let is_due =
                    force || st.last_attempt_unix == 0 || elapsed >= sched.poll_interval_sec as i64;
                if !is_due {
                    continue;
                }
                if !force && !st.breaker.allow_attempt(now) {
                    continue;
                }
                st.in_flight = true;
                st.last_attempt_unix = now;
                jobs.push((id, Duration::from_millis(sched.timeout_ms), st.etag.clone()));
            }
            (jobs, median)
        };

        let polled_count = due_jobs.len();
        if due_jobs.is_empty() {
            let ver = self.inner.lock().await.version;
            return (ver, 0);
        }

        let polled_ids: Vec<SourceId> = due_jobs.iter().map(|(id, ..)| *id).collect();
        let mut set = tokio::task::JoinSet::new();
        for (id, timeout, etag) in due_jobs {
            let client = self.client.clone();
            let assets_cfg = settings.assets.clone();
            set.spawn(async move {
                let started = Instant::now();
                let res = fetch_source(
                    &client,
                    id,
                    timeout,
                    etag.as_deref(),
                    now,
                    usdt_median,
                    &assets_cfg,
                )
                .await;
                let latency_ms = started.elapsed().as_millis() as u64;
                (id, latency_ms, res)
            });
        }

        let mut results = Vec::with_capacity(polled_count);
        while let Some(joined) = set.join_next().await {
            if let Ok(item) = joined {
                results.push(item);
            }
        }

        // Merge outcomes and publish immutable snapshot only when real data changed.
        let published = {
            let mut inner = self.inner.lock().await;
            let finish_now = now_unix_secs();

            for id in polled_ids {
                if let Some(st) = inner.sources.get_mut(&id) {
                    st.in_flight = false;
                }
            }

            let mut any_usdt_updated = false;
            let mut any_tgju_updated = false;
            let mut any_crypto_updated = false;

            for (id, latency_ms, res) in results {
                let Some(st) = inner.sources.get_mut(&id) else {
                    continue;
                };
                st.last_latency_ms = Some(latency_ms);

                match res {
                    Ok(SourcePayload::UsdtQuotes { quotes, ton_toman }) => {
                        st.breaker.record_success();
                        st.last_success_unix = Some(finish_now);
                        st.last_error = None;
                        st.last_quote_count = quotes.len();
                        st.cached_usdt_quotes = quotes;
                        let quote_count = st.last_quote_count;
                        debug!(source = %id, count = quote_count, latency_ms, "usdt source updated");
                        if let Some(tp) = ton_toman.filter(|&p| p > 0) {
                            inner.last_ton_toman = Some(tp);
                        }
                        any_usdt_updated = true;
                    }
                    Ok(SourcePayload::TgjuMarkets(ConditionalFetch::NotModified)) => {
                        st.breaker.record_success();
                        st.last_success_unix = Some(finish_now);
                        st.last_error = None;
                        st.etag_hits = st.etag_hits.saturating_add(1);
                        debug!(source = %id, latency_ms, "tgju ajax 304 not modified");
                    }
                    Ok(SourcePayload::TgjuMarkets(ConditionalFetch::Modified {
                        data: (gold, fiat),
                        etag,
                    })) => {
                        st.breaker.record_success();
                        st.last_success_unix = Some(finish_now);
                        st.last_error = None;
                        st.last_quote_count = gold.len() + fiat.len();
                        if etag.is_some() {
                            st.etag = etag;
                        }
                        if !gold.is_empty() {
                            inner.last_good_gold = Arc::from(gold);
                        }
                        if !fiat.is_empty() {
                            inner.last_good_fiat = Arc::from(fiat);
                        }
                        any_tgju_updated = true;
                        debug!(source = %id, latency_ms, "tgju markets updated");
                    }
                    Ok(SourcePayload::CryptoAssets(crypto)) => {
                        st.breaker.record_success();
                        st.last_success_unix = Some(finish_now);
                        st.last_error = None;
                        st.last_quote_count = crypto.len();
                        inner.last_good_crypto = Arc::from(crypto);
                        any_crypto_updated = true;
                        debug!(source = %id, latency_ms, "binance vision updated");
                    }
                    Err(err) => {
                        let backoff = st.breaker.record_failure(finish_now);
                        let msg = err.to_string();
                        if st.breaker.state == CircuitState::Open {
                            st.cached_usdt_quotes.clear();
                        }
                        warn!(source = %id, error = %msg, backoff_sec = backoff, "source poll failed");
                        st.last_error = Some(msg);
                    }
                }
            }

            // Re-evaluate USDT ONLY when at least one USDT source actually succeeded (or cold start).
            // Prevents total outages from re-stamping stale cached quotes as fresh.
            if any_usdt_updated || inner.last_good_usdt.is_none() {
                let combined_quotes = inner.collect_fresh_usdt_quotes(&settings, finish_now);
                let prev_median = inner.last_good_usdt.as_ref().map(|u| u.stats.median_toman);
                let evaluated = evaluate_usdt_quotes_with_memory(
                    combined_quotes,
                    &settings.quality,
                    finish_now,
                    prev_median,
                    &mut inner.quality_memory,
                );

                if evaluated.stats.quorum_ok || inner.last_good_usdt.is_none() {
                    inner.last_good_usdt = Some(Arc::new(evaluated));
                } else {
                    warn!(
                        trusted = evaluated.stats.trusted_count,
                        min_required = settings.quality.min_trusted,
                        "quorum not met on latest poll; preserving last-known-good snapshot"
                    );
                }
            }

            if any_usdt_updated {
                inner.usdt_version = inner.usdt_version.saturating_add(1);
            }
            if any_tgju_updated {
                inner.tgju_version = inner.tgju_version.saturating_add(1);
            }
            if any_crypto_updated {
                inner.crypto_version = inner.crypto_version.saturating_add(1);
            }

            if any_usdt_updated || any_tgju_updated || any_crypto_updated {
                if any_usdt_updated || any_crypto_updated {
                    inner.recompute_crypto_tomans(&settings.assets);
                }
                inner.version = inner.version.saturating_add(1);
                Some(inner.build_snapshot(&settings, finish_now))
            } else {
                // Publish updated source health without bumping data version or faking SSE updates.
                let (snap, _) = inner.build_snapshot(&settings, finish_now);
                let _ = self.snapshot_tx.send(snap);
                None
            }
        };

        if let Some((snapshot, event)) = published {
            let ver = snapshot.version;
            {
                let mut inner = self.inner.lock().await;
                if inner.event_ring.len() >= 64 {
                    inner.event_ring.pop_front();
                }
                inner.event_ring.push_back(event.clone());
            }
            let _ = self.snapshot_tx.send(snapshot);
            let _ = self.event_tx.send(event);
            (ver, polled_count)
        } else {
            let ver = self.inner.lock().await.version;
            (ver, polled_count)
        }
    }

    /// Re-run the quality filter immediately when Runtime Config changes while
    /// preserving the last-known-good snapshot on quorum loss.
    pub async fn recompute_with_current_cache(&self) {
        let settings = self.settings_rx.borrow().clone();
        let (snap, event) = {
            let mut inner = self.inner.lock().await;
            let now = now_unix_secs();
            let combined_quotes = inner.collect_fresh_usdt_quotes(&settings, now);
            if !combined_quotes.is_empty() {
                let prev = inner.last_good_usdt.as_ref().map(|u| u.stats.median_toman);
                let evaluated = evaluate_usdt_quotes_with_memory(
                    combined_quotes,
                    &settings.quality,
                    now,
                    prev,
                    &mut inner.quality_memory,
                );
                // Enforce the exact same LKG invariant as poll_due!
                if evaluated.stats.quorum_ok || inner.last_good_usdt.is_none() {
                    inner.last_good_usdt = Some(Arc::new(evaluated));
                } else {
                    warn!(
                        trusted = evaluated.stats.trusted_count,
                        min_required = settings.quality.min_trusted,
                        "recompute after config patch failed quorum; preserving LKG snapshot"
                    );
                }
            }
            inner.recompute_crypto_tomans(&settings.assets);
            inner.usdt_version = inner.usdt_version.saturating_add(1);
            inner.version = inner.version.saturating_add(1);
            inner.build_snapshot(&settings, now)
        };
        let _ = self.snapshot_tx.send(snap);
        let _ = self.event_tx.send(event);
    }

    /// Guarded singleflight manual poll with cooldown and RAII `Drop` release guard.
    pub async fn trigger_manual_poll(&self) -> ManualPollResult {
        let settings = self.settings_rx.borrow().clone();
        let now = now_unix_secs();
        let last = self.last_manual_poll_unix.load(Ordering::Relaxed);
        let cooldown = settings.manual_poll_cooldown_sec as i64;
        if last > 0 && now.saturating_sub(last) < cooldown {
            let remain = (cooldown - now.saturating_sub(last)).max(1) as u64;
            return ManualPollResult::Cooldown {
                retry_after_sec: remain,
            };
        }

        if self
            .manual_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return ManualPollResult::InFlight;
        }
        let _guard = AtomicFlagGuard(&self.manual_in_flight);

        self.last_manual_poll_unix.store(now, Ordering::Relaxed);
        let (version, sources_polled) = self.poll_due(true).await;
        ManualPollResult::Completed {
            version,
            sources_polled,
        }
    }

    /// Return all buffered SSE events strictly newer than `last_event_id` (bounded at 64).
    pub async fn replay_events_since(&self, last_event_id: u64) -> Vec<MarketStreamEvent> {
        let inner = self.inner.lock().await;
        inner
            .event_ring
            .iter()
            .filter(|ev| ev.version > last_event_id)
            .cloned()
            .collect()
    }

    /// Collect raw un-filtered quotes currently cached across all USDT sources (for admin diagnostics).
    pub async fn raw_quotes(&self) -> Vec<RawExchangeQuote> {
        let inner = self.inner.lock().await;
        let mut all = Vec::new();
        for id in SourceId::ALL.into_iter().filter(|id| id.is_usdt_source()) {
            if let Some(st) = inner.sources.get(&id) {
                all.extend(st.cached_usdt_quotes.iter().cloned());
            }
        }
        all
    }

    /// Background polling loop with immediate config-change wakeup and graceful shutdown.
    pub async fn run_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        info!("starting decoupled background market poller");
        self.poll_due(true).await;

        let mut settings_rx = self.settings_rx.clone();
        let mut ticker = tokio::time::interval(Duration::from_secs(5));

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.poll_due(false).await;
                }
                changed = settings_rx.changed() => {
                    if changed.is_ok() {
                        self.recompute_with_current_cache().await;
                        self.poll_due(false).await;
                    }
                }
                res = shutdown.changed() => {
                    if res.is_err() || *shutdown.borrow() {
                        info!("market poller shutting down cleanly");
                        break;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_breaker_opens_after_threshold_and_recovers() {
        let mut cb = CircuitBreaker::new(42);
        let t0 = 1_796_760_000i64;
        assert!(cb.allow_attempt(t0));
        cb.record_failure(t0);
        assert_eq!(cb.state, CircuitState::Closed);
        cb.record_failure(t0 + 1);
        assert_eq!(cb.state, CircuitState::Closed);
        let delay = cb.record_failure(t0 + 2);
        assert_eq!(cb.state, CircuitState::Open);
        assert!(delay >= 5);
        assert!(!cb.allow_attempt(t0 + 3));

        let next = cb.next_retry_unix.unwrap_or(t0 + 100);
        assert!(cb.allow_attempt(next));
        assert_eq!(cb.state, CircuitState::HalfOpen);

        cb.record_success();
        assert_eq!(cb.state, CircuitState::Closed);
        assert_eq!(cb.consecutive_failures, 0);
    }

    #[test]
    fn per_source_circuit_breakers_have_distinct_prng_seeds() {
        let states: Vec<SourceState> = SourceId::ALL
            .into_iter()
            .enumerate()
            .map(|(i, id)| SourceState::new(id, i as u64))
            .collect();
        let seeds: std::collections::HashSet<u64> =
            states.iter().map(|s| s.breaker.prng_state).collect();
        assert_eq!(seeds.len(), SourceId::ALL.len());
    }
}
