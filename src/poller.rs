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

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use reqwest::Client;
use serde::Serialize;
use tokio::sync::{Mutex, broadcast, watch};
use tracing::{debug, info, warn};

use crate::config::AssetsRuntimeConfig;
pub use crate::config::SourceSchedule;
use crate::domain::{
    CircuitState, CryptoAsset, MarketSnapshot, RawExchangeQuote, SourceHealth, SourceId, TgjuAsset,
};
use crate::jalali::{format_jalali_tehran, format_rfc3339_utc, now_unix_secs};
use crate::quality::{QualityMemory, QualityParams, evaluate_usdt_quotes_with_memory_and_updates};
use crate::sources::markets::sort_crypto_assets;
use crate::sources::{ConditionalFetch, SourcePayload, fetch_source};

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

/// Synchronous RAII guard guaranteeing every claimed per-source `in_flight` flag is released
/// even if `poll_due()` is cancelled, timed out, or dropped mid-flight.
struct SourceInFlightGuard {
    flags: Arc<[AtomicBool; SourceId::ALL.len()]>,
    claimed: Vec<SourceId>,
}

impl SourceInFlightGuard {
    fn new(flags: Arc<[AtomicBool; SourceId::ALL.len()]>) -> Self {
        Self {
            flags,
            claimed: Vec::new(),
        }
    }

    fn try_claim(&mut self, id: SourceId) -> bool {
        if self.flags[id as usize]
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.claimed.push(id);
            true
        } else {
            false
        }
    }

    fn release_all(mut self) {
        for id in self.claimed.drain(..) {
            self.flags[id as usize].store(false, Ordering::Release);
        }
    }
}

impl Drop for SourceInFlightGuard {
    fn drop(&mut self) {
        for id in self.claimed.drain(..) {
            self.flags[id as usize].store(false, Ordering::Release);
        }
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
    in_flight: Arc<[AtomicBool; SourceId::ALL.len()]>,
    manual_in_flight: AtomicBool,
    last_manual_poll_unix: AtomicI64,
}

#[derive(Debug)]
struct PollerInner {
    version: u64,
    usdt_version: u64,
    crypto_version: u64,
    tgju_version: u64,
    /// Monotonic generation incremented on every `recompute_with_current_cache()` to detect
    /// in-flight upstream polls started before an admin asset/watchlist config patch.
    asset_config_gen: u64,
    sources: HashMap<SourceId, SourceState>,
    last_good_usdt: Option<Arc<crate::domain::UsdtSnapshot>>,
    last_good_gold: Arc<[TgjuAsset]>,
    last_good_fiat: Arc<[TgjuAsset]>,
    last_good_crypto: Arc<[CryptoAsset]>,
    last_tgju_fetched_at_unix: Option<i64>,
    last_crypto_fetched_at_unix: Option<i64>,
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

    fn disabled_set(assets_cfg: &AssetsRuntimeConfig) -> HashSet<String> {
        assets_cfg
            .disabled
            .iter()
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    }

    fn prune_disabled_assets(&mut self, assets_cfg: &AssetsRuntimeConfig) {
        let disabled = Self::disabled_set(assets_cfg);
        if disabled.is_empty() {
            return;
        }
        let filtered_crypto: Vec<CryptoAsset> = self
            .last_good_crypto
            .iter()
            .filter(|c| !disabled.contains(&c.symbol.to_ascii_uppercase()))
            .cloned()
            .collect();
        self.last_good_crypto = Arc::from(filtered_crypto);

        let filtered_gold: Vec<TgjuAsset> = self
            .last_good_gold
            .iter()
            .filter(|a| {
                !disabled.contains(&a.symbol.to_ascii_uppercase())
                    && !disabled.contains(&a.key.to_ascii_uppercase())
            })
            .cloned()
            .collect();
        self.last_good_gold = Arc::from(filtered_gold);

        let filtered_fiat: Vec<TgjuAsset> = self
            .last_good_fiat
            .iter()
            .filter(|a| {
                !disabled.contains(&a.symbol.to_ascii_uppercase())
                    && !disabled.contains(&a.key.to_ascii_uppercase())
            })
            .cloned()
            .collect();
        self.last_good_fiat = Arc::from(filtered_fiat);
    }

    fn apply_crypto_fetch(
        &mut self,
        assets: Vec<CryptoAsset>,
        partial_error: Option<String>,
        failed_symbols: &[String],
        assets_cfg: &AssetsRuntimeConfig,
        finish_now: i64,
        latency_ms: u64,
    ) -> bool {
        let disabled = Self::disabled_set(assets_cfg);
        if let Some(err_msg) = partial_error {
            let failed_set: HashSet<String> = failed_symbols
                .iter()
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect();

            // Preserve ONLY cached LKG assets whose symbols belonged to a FAILED chunk
            // (never restore halted/zero-volume tickers dropped by a succeeded chunk).
            let mut merged: Vec<CryptoAsset> = self
                .last_good_crypto
                .iter()
                .filter(|c| {
                    let sym = c.symbol.to_ascii_uppercase();
                    !disabled.contains(&sym) && failed_set.contains(&sym)
                })
                .cloned()
                .collect();

            for incoming in assets {
                if disabled.contains(&incoming.symbol.to_ascii_uppercase()) {
                    continue;
                }
                if let Some(slot) = merged
                    .iter_mut()
                    .find(|c| c.symbol.eq_ignore_ascii_case(&incoming.symbol))
                {
                    *slot = incoming;
                } else {
                    merged.push(incoming);
                }
            }
            sort_crypto_assets(&mut merged);

            if let Some(st) = self.sources.get_mut(&SourceId::BinanceVision) {
                let backoff = st.breaker.record_failure(finish_now);
                st.last_quote_count = merged.len();
                warn!(
                    source = %SourceId::BinanceVision,
                    error = %err_msg,
                    backoff_sec = backoff,
                    merged_count = merged.len(),
                    latency_ms,
                    "binance vision partial chunk failure; preserved failed-chunk LKG crypto entries"
                );
                st.last_error = Some(err_msg);
            }
            self.last_good_crypto = Arc::from(merged);
            true
        } else {
            let mut filtered: Vec<CryptoAsset> = assets
                .into_iter()
                .filter(|c| !disabled.contains(&c.symbol.to_ascii_uppercase()))
                .collect();
            sort_crypto_assets(&mut filtered);

            if let Some(st) = self.sources.get_mut(&SourceId::BinanceVision) {
                st.breaker.record_success();
                st.last_success_unix = Some(finish_now);
                st.last_error = None;
                st.last_quote_count = filtered.len();
            }
            self.last_good_crypto = Arc::from(filtered);
            self.last_crypto_fetched_at_unix = Some(finish_now);
            debug!(source = %SourceId::BinanceVision, latency_ms, "binance vision updated");
            true
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_tgju_fetch(
        &mut self,
        gold: Vec<TgjuAsset>,
        fiat: Vec<TgjuAsset>,
        etag: Option<String>,
        captured_asset_gen: u64,
        current_assets_cfg: &AssetsRuntimeConfig,
        finish_now: i64,
        latency_ms: u64,
    ) -> bool {
        let config_changed = captured_asset_gen != self.asset_config_gen;
        let disabled = Self::disabled_set(current_assets_cfg);

        let had_gold = !gold.is_empty();
        let had_fiat = !fiat.is_empty();
        let filtered_gold: Vec<TgjuAsset> = if disabled.is_empty() {
            gold
        } else {
            gold.into_iter()
                .filter(|a| {
                    !disabled.contains(&a.symbol.to_ascii_uppercase())
                        && !disabled.contains(&a.key.to_ascii_uppercase())
                })
                .collect()
        };
        let filtered_fiat: Vec<TgjuAsset> = if disabled.is_empty() {
            fiat
        } else {
            fiat.into_iter()
                .filter(|a| {
                    !disabled.contains(&a.symbol.to_ascii_uppercase())
                        && !disabled.contains(&a.key.to_ascii_uppercase())
                })
                .collect()
        };

        if let Some(st) = self.sources.get_mut(&SourceId::TgjuMarket) {
            st.breaker.record_success();
            st.last_success_unix = Some(finish_now);
            st.last_error = None;
            st.last_quote_count = filtered_gold.len() + filtered_fiat.len();
            if config_changed {
                // Config changed while this poll was in flight: keep ETag cleared so the next
                // poll fetches fresh data against the updated watchlist/disabled config.
                st.etag = None;
            } else if etag.is_some() {
                st.etag = etag;
            }
        }
        if had_gold {
            self.last_good_gold = Arc::from(filtered_gold);
        }
        if had_fiat {
            self.last_good_fiat = Arc::from(filtered_fiat);
        }
        if had_gold || had_fiat {
            self.last_tgju_fetched_at_unix = Some(finish_now);
        }
        if config_changed {
            self.prune_disabled_assets(current_assets_cfg);
        }
        debug!(
            source = %SourceId::TgjuMarket,
            latency_ms,
            config_changed,
            "tgju markets updated"
        );
        true
    }

    fn recompute_crypto_tomans(&mut self, assets_cfg: &AssetsRuntimeConfig) {
        let disabled = Self::disabled_set(assets_cfg);
        let usdt_median = self
            .last_good_usdt
            .as_ref()
            .map(|u| u.stats.median_toman)
            .filter(|&m| m > 0);
        let mut updated: Vec<CryptoAsset> = self
            .last_good_crypto
            .iter()
            .filter(|c| !disabled.contains(&c.symbol.to_ascii_uppercase()))
            .cloned()
            .collect();

        if let Some(m) = usdt_median {
            for c in &mut updated {
                if c.symbol == "TON" && self.last_ton_toman.is_some() {
                    continue;
                }
                c.price_toman = if c.price_usd.is_finite() && c.price_usd > 0.0 {
                    let raw = c.price_usd * (m as f64);
                    if raw.is_finite() && (0.0..=9_007_199_254_740_992.0).contains(&raw) {
                        raw.round() as i64
                    } else {
                        ((i128::from(c.price_micro_usd) * i128::from(m) + 500_000) / 1_000_000)
                            as i64
                    }
                } else {
                    ((i128::from(c.price_micro_usd) * i128::from(m) + 500_000) / 1_000_000) as i64
                };
                c.price_rial = c.price_toman.saturating_mul(10);
            }
        }

        // Synthesize live TON from Wallex/Exir TON/IRT when Binance TONUSDT is BREAK/absent.
        let ton_disabled = disabled.contains("TON");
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
            tgju_fetched_at_unix: self.last_tgju_fetched_at_unix,
            crypto_fetched_at_unix: self.last_crypto_fetched_at_unix,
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
                asset_config_gen: 0,
                sources,
                last_good_usdt: None,
                last_good_gold: Arc::from([]),
                last_good_fiat: Arc::from([]),
                last_good_crypto: Arc::from([]),
                last_tgju_fetched_at_unix: None,
                last_crypto_fetched_at_unix: None,
                last_ton_toman: None,
                quality_memory: QualityMemory::new(),
                event_ring: VecDeque::with_capacity(64),
            }),
            in_flight: Arc::new(std::array::from_fn(|_| AtomicBool::new(false))),
            manual_in_flight: AtomicBool::new(false),
            last_manual_poll_unix: AtomicI64::new(0),
        }
    }

    /// Atomically record SSE replay history and broadcast snapshot/event **while holding**
    /// `self.inner` lock so versions in `watch::Sender`, `event_tx`, and `event_ring` are
    /// guaranteed strictly monotonic.
    fn publish_locked(
        &self,
        inner: &mut PollerInner,
        settings: &PollerSettings,
        now_unix: i64,
        emit_event: bool,
    ) -> u64 {
        let (snap, event) = inner.build_snapshot(settings, now_unix);
        let ver = snap.version;
        if emit_event {
            if inner.event_ring.len() >= 64 {
                inner.event_ring.pop_front();
            }
            inner.event_ring.push_back(event.clone());
            let _ = self.snapshot_tx.send(snap);
            let _ = self.event_tx.send(event);
        } else {
            let _ = self.snapshot_tx.send(snap);
        }
        ver
    }

    /// Run a single polling tick, fetching only due enabled sources (or all enabled if `force`).
    pub async fn poll_due(&self, force: bool) -> (u64, usize) {
        let settings = self.settings_rx.borrow().clone();
        let now = now_unix_secs();
        let mut in_flight_guard = SourceInFlightGuard::new(Arc::clone(&self.in_flight));

        // Collect due jobs under a brief lock, enforcing per-source `in_flight` exclusivity
        // guarded by synchronous RAII `Drop` release on cancellation/timeout/panic.
        let (due_jobs, usdt_median, start_asset_config_gen) = {
            let mut inner = self.inner.lock().await;
            let median = inner
                .last_good_usdt
                .as_ref()
                .map_or(0, |u| u.stats.median_toman);
            let asset_gen = inner.asset_config_gen;

            let mut jobs = Vec::new();
            for id in SourceId::ALL {
                let Some(sched) = settings.sources.get(&id) else {
                    continue;
                };
                if !sched.enabled {
                    continue;
                }
                if self.in_flight[id as usize].load(Ordering::Acquire) {
                    continue;
                }
                let Some(st) = inner.sources.get_mut(&id) else {
                    continue;
                };
                let elapsed = now.saturating_sub(st.last_attempt_unix);
                let is_due =
                    force || st.last_attempt_unix == 0 || elapsed >= sched.poll_interval_sec as i64;
                if !is_due {
                    continue;
                }
                if !force && !st.breaker.allow_attempt(now) {
                    continue;
                }
                if !in_flight_guard.try_claim(id) {
                    continue;
                }
                st.last_attempt_unix = now;
                jobs.push((id, Duration::from_millis(sched.timeout_ms), st.etag.clone()));
            }
            (jobs, median, asset_gen)
        };

        let polled_count = due_jobs.len();
        if due_jobs.is_empty() {
            in_flight_guard.release_all();
            let ver = self.inner.lock().await.version;
            return (ver, 0);
        }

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

        // Merge outcomes and publish immutable snapshot atomically under `self.inner` lock.
        let ver = {
            let mut inner = self.inner.lock().await;
            let current_settings = self.settings_rx.borrow().clone();
            let finish_now = now_unix_secs();

            let mut updated_usdt_sources = Vec::new();
            let mut any_tgju_updated = false;
            let mut any_crypto_updated = false;

            for (id, latency_ms, res) in results {
                if let Some(st) = inner.sources.get_mut(&id) {
                    st.last_latency_ms = Some(latency_ms);
                } else {
                    continue;
                }

                match res {
                    Ok(SourcePayload::UsdtQuotes { quotes, ton_toman }) => {
                        if let Some(st) = inner.sources.get_mut(&id) {
                            st.breaker.record_success();
                            st.last_success_unix = Some(finish_now);
                            st.last_error = None;
                            st.last_quote_count = quotes.len();
                            st.cached_usdt_quotes = quotes;
                            debug!(
                                source = %id,
                                count = st.last_quote_count,
                                latency_ms,
                                "usdt source updated"
                            );
                        }
                        if let Some(tp) = ton_toman.filter(|&p| p > 0) {
                            inner.last_ton_toman = Some(tp);
                        }
                        updated_usdt_sources.push(id);
                    }
                    Ok(SourcePayload::TgjuMarkets(ConditionalFetch::NotModified)) => {
                        let config_changed = start_asset_config_gen != inner.asset_config_gen;
                        if let Some(st) = inner.sources.get_mut(&id) {
                            st.breaker.record_success();
                            st.last_success_unix = Some(finish_now);
                            st.last_error = None;
                            st.etag_hits = st.etag_hits.saturating_add(1);
                            if config_changed {
                                st.etag = None;
                            }
                        }
                        if !inner.last_good_gold.is_empty() || !inner.last_good_fiat.is_empty() {
                            inner.last_tgju_fetched_at_unix = Some(finish_now);
                        }
                        debug!(source = %id, latency_ms, config_changed, "tgju ajax 304 not modified");
                    }
                    Ok(SourcePayload::TgjuMarkets(ConditionalFetch::Modified {
                        data: (gold, fiat),
                        etag,
                    })) => {
                        if inner.apply_tgju_fetch(
                            gold,
                            fiat,
                            etag,
                            start_asset_config_gen,
                            &current_settings.assets,
                            finish_now,
                            latency_ms,
                        ) {
                            any_tgju_updated = true;
                        }
                    }
                    Ok(SourcePayload::CryptoAssets {
                        assets,
                        partial_error,
                        failed_symbols,
                    }) => {
                        if inner.apply_crypto_fetch(
                            assets,
                            partial_error,
                            &failed_symbols,
                            &current_settings.assets,
                            finish_now,
                            latency_ms,
                        ) {
                            any_crypto_updated = true;
                        }
                    }
                    Err(err) => {
                        if let Some(st) = inner.sources.get_mut(&id) {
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
            }

            let any_usdt_updated = !updated_usdt_sources.is_empty();

            // Re-evaluate USDT ONLY when at least one USDT source actually succeeded (or cold start).
            // Prevents total outages from re-stamping stale cached quotes as fresh.
            if any_usdt_updated || inner.last_good_usdt.is_none() {
                let combined_quotes =
                    inner.collect_fresh_usdt_quotes(&current_settings, finish_now);
                let prev_median = inner.last_good_usdt.as_ref().map(|u| u.stats.median_toman);
                let evaluated = evaluate_usdt_quotes_with_memory_and_updates(
                    combined_quotes,
                    &current_settings.quality,
                    finish_now,
                    prev_median,
                    &mut inner.quality_memory,
                    Some(&updated_usdt_sources),
                );

                if evaluated.stats.quorum_ok || inner.last_good_usdt.is_none() {
                    inner.last_good_usdt = Some(Arc::new(evaluated));
                } else {
                    warn!(
                        trusted = evaluated.stats.trusted_count,
                        min_required = current_settings.quality.min_trusted,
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

            let emit_event = any_usdt_updated || any_tgju_updated || any_crypto_updated;
            if emit_event {
                if any_usdt_updated || any_crypto_updated {
                    inner.recompute_crypto_tomans(&current_settings.assets);
                }
                inner.version = inner.version.saturating_add(1);
            }

            let published_ver =
                self.publish_locked(&mut inner, &current_settings, finish_now, emit_event);
            in_flight_guard.release_all();
            published_ver
        };

        (ver, polled_count)
    }

    /// Re-run the quality filter immediately when Runtime Config changes while
    /// preserving the last-known-good snapshot on quorum loss.
    pub async fn recompute_with_current_cache(&self) {
        let settings = self.settings_rx.borrow().clone();
        let mut inner = self.inner.lock().await;
        let now = now_unix_secs();

        // Advance asset config generation so any in-flight TgjuMarket poll started before
        // this patch re-filters against current disabled assets and cannot restore stale ETags.
        inner.asset_config_gen = inner.asset_config_gen.saturating_add(1);
        if let Some(tgju_st) = inner.sources.get_mut(&SourceId::TgjuMarket) {
            tgju_st.etag = None;
        }
        inner.prune_disabled_assets(&settings.assets);

        let combined_quotes = inner.collect_fresh_usdt_quotes(&settings, now);
        if !combined_quotes.is_empty() {
            let prev = inner.last_good_usdt.as_ref().map(|u| u.stats.median_toman);
            let evaluated = evaluate_usdt_quotes_with_memory_and_updates(
                combined_quotes,
                &settings.quality,
                now,
                prev,
                &mut inner.quality_memory,
                Some(&[]),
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
        let _ = self.publish_locked(&mut inner, &settings, now, true);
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

    /// Subscribe to live SSE broadcast events.
    ///
    /// Callers implementing `Last-Event-ID` replay MUST subscribe **before** calling
    /// [`Self::replay_events_since`] so no events published during replay are missed.
    pub fn subscribe_events(&self) -> broadcast::Receiver<MarketStreamEvent> {
        self.event_tx.subscribe()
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

    fn mk_crypto(symbol: &str, price_usd: f64, price_toman: i64) -> CryptoAsset {
        CryptoAsset {
            symbol: symbol.to_owned(),
            name: symbol.to_owned(),
            name_fa: symbol.to_owned(),
            price_micro_usd: (price_usd * 1_000_000.0).round() as i64,
            price_usd,
            price_toman,
            price_rial: price_toman.saturating_mul(10),
            change_24h_pct: 0.0,
            high_24h_usd: price_usd,
            low_24h_usd: price_usd,
        }
    }

    struct TestPollerHarness {
        poller: Arc<MarketPoller>,
        snap_rx: watch::Receiver<Arc<MarketSnapshot>>,
        ev_rx: broadcast::Receiver<MarketStreamEvent>,
        settings_tx: watch::Sender<Arc<PollerSettings>>,
    }

    fn build_test_poller(client: Client, settings: PollerSettings) -> TestPollerHarness {
        let (snap_tx, snap_rx) = watch::channel(Arc::new(MarketSnapshot::empty(0)));
        let (event_tx, ev_rx) = broadcast::channel(64);
        let (settings_tx, settings_rx) = watch::channel(Arc::new(settings));
        let poller = Arc::new(MarketPoller::new(client, snap_tx, event_tx, settings_rx));
        TestPollerHarness {
            poller,
            snap_rx,
            ev_rx,
            settings_tx,
        }
    }

    #[tokio::test]
    async fn cancelled_poll_due_releases_in_flight_immediately() {
        // Bind an offline local TCP listener that accepts and stalls, simulating a hung upstream proxy.
        let listener_res = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        assert!(listener_res.is_ok());
        let Ok(listener) = listener_res else {
            return;
        };
        let addr_res = listener.local_addr();
        assert!(addr_res.is_ok());
        let Ok(addr) = addr_res else {
            return;
        };

        let stall_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });

        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let client_res = crate::sources::build_http_client(Some(&proxy_url));
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            stall_task.abort();
            return;
        };

        let mut settings = PollerSettings::default();
        for (id, sched) in &mut settings.sources {
            sched.enabled = *id == SourceId::Nobitex;
            sched.timeout_ms = 5_000;
        }
        let TestPollerHarness {
            poller,
            settings_tx,
            ..
        } = build_test_poller(client, settings.clone());

        // Cancel poll_due mid-flight via timeout.
        let timed = tokio::time::timeout(Duration::from_millis(80), poller.poll_due(true)).await;
        assert!(
            timed.is_err(),
            "expected first poll_due to time out mid-flight"
        );

        // RAII Drop guard MUST have immediately cleared Nobitex's in_flight flag!
        assert!(
            !poller.in_flight[SourceId::Nobitex as usize].load(Ordering::Acquire),
            "in_flight flag leaked after poll_due cancellation"
        );

        // Drop the stalling server so the subsequent poll completes immediately instead of hanging.
        stall_task.abort();
        if let Some(sched) = settings.sources.get_mut(&SourceId::Nobitex) {
            sched.timeout_ms = 500;
        }
        let _ = settings_tx.send(Arc::new(settings));

        let (_ver, sources_polled) = poller.poll_due(true).await;
        assert_eq!(
            sources_polled, 1,
            "subsequent poll_due must be able to poll Nobitex after cancellation"
        );
    }

    #[tokio::test]
    async fn recompute_with_current_cache_records_event_ring_and_monotonic_versions() {
        let client_res = crate::sources::build_http_client(None);
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            return;
        };

        let TestPollerHarness {
            poller,
            snap_rx,
            mut ev_rx,
            ..
        } = build_test_poller(client, PollerSettings::default());

        // Run concurrent recomputes; publish_locked under inner lock guarantees strictly monotonic versions.
        let p1 = Arc::clone(&poller);
        let p2 = Arc::clone(&poller);
        let p3 = Arc::clone(&poller);
        tokio::join!(
            p1.recompute_with_current_cache(),
            p2.recompute_with_current_cache(),
            p3.recompute_with_current_cache(),
        );

        let replayed = poller.replay_events_since(0).await;
        assert_eq!(replayed.len(), 3);
        let ring_versions: Vec<u64> = replayed.iter().map(|e| e.version).collect();
        assert_eq!(ring_versions, vec![1, 2, 3]);

        let mut broadcast_versions = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            broadcast_versions.push(ev.version);
        }
        assert_eq!(broadcast_versions, vec![1, 2, 3]);
        assert_eq!(snap_rx.borrow().version, 3);
    }

    #[tokio::test]
    async fn partial_binance_chunk_failure_preserves_lkg_crypto_and_records_error() {
        let client_res = crate::sources::build_http_client(None);
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            return;
        };
        let TestPollerHarness { poller, .. } = build_test_poller(client, PollerSettings::default());

        let now = 1_796_760_000i64;
        let assets_cfg = AssetsRuntimeConfig::default();

        {
            let mut inner = poller.inner.lock().await;
            inner.last_good_crypto = Arc::from([
                mk_crypto("BTC", 90_000.0, 27_000_000_000),
                mk_crypto("ETH", 3_000.0, 900_000_000),
                mk_crypto("SOL", 200.0, 60_000_000),
                mk_crypto("DOGE", 0.30, 90_000),
            ]);

            // Chunk 1 (BTC/ETH) failed; chunk 2 (SOL halted/omitted, DOGE updated, AVAX new) succeeded.
            let changed = inner.apply_crypto_fetch(
                vec![
                    mk_crypto("DOGE", 0.35, 105_000),
                    mk_crypto("AVAX", 40.0, 12_000_000),
                ],
                Some("1 binance chunk(s) failed: HTTP status 503".to_owned()),
                &["BTC".to_owned(), "ETH".to_owned()],
                &assets_cfg,
                now,
                120,
            );
            assert!(changed);

            let symbols: Vec<&str> = inner
                .last_good_crypto
                .iter()
                .map(|c| c.symbol.as_str())
                .collect();
            assert!(
                symbols.contains(&"BTC"),
                "BTC from failed chunk must be preserved"
            );
            assert!(
                symbols.contains(&"ETH"),
                "ETH from failed chunk must be preserved"
            );
            assert!(
                !symbols.contains(&"SOL"),
                "halted SOL dropped by a succeeded chunk must NOT be restored"
            );
            assert!(symbols.contains(&"DOGE"));
            assert!(symbols.contains(&"AVAX"));

            let doge = inner.last_good_crypto.iter().find(|c| c.symbol == "DOGE");
            assert!(doge.is_some());
            if let Some(d) = doge {
                assert_eq!(d.price_toman, 105_000);
            }

            let st = inner.sources.get(&SourceId::BinanceVision);
            assert!(st.is_some());
            if let Some(s) = st {
                assert!(s.last_error.is_some(), "partial error must be recorded");
                assert_eq!(s.breaker.consecutive_failures, 1);
            }
        }
    }

    #[tokio::test]
    async fn recompute_with_current_cache_prunes_disabled_assets_and_clears_tgju_etag() {
        let client_res = crate::sources::build_http_client(None);
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            return;
        };

        let mut settings = PollerSettings::default();
        let TestPollerHarness {
            poller,
            snap_rx,
            settings_tx,
            ..
        } = build_test_poller(client, settings.clone());

        {
            let mut inner = poller.inner.lock().await;
            if let Some(tgju_st) = inner.sources.get_mut(&SourceId::TgjuMarket) {
                tgju_st.etag = Some("\"etag-v1\"".to_owned());
            }
            inner.last_ton_toman = Some(900_000);
            inner.last_good_crypto = Arc::from([
                mk_crypto("BTC", 90_000.0, 27_000_000_000),
                mk_crypto("ETH", 3_000.0, 900_000_000),
                mk_crypto("TON", 3.0, 900_000),
            ]);
            inner.last_good_gold = Arc::from([TgjuAsset {
                key: "geram18".to_owned(),
                symbol: "GERAM18".to_owned(),
                name_en: "18K Gold Gram".to_owned(),
                name_fa: "طلای ۱۸ عیار".to_owned(),
                category: crate::domain::AssetCategory::Gold,
                price_toman: Some(26_000_000),
                price_micro_toman: Some(26_000_000_000_000),
                price_rial: Some(260_000_000),
                price_usd: None,
                unit_multiplier: 1,
                change_val: 0,
                change_pct: 0.0,
                updated_time: "19:00".to_owned(),
            }]);
            inner.last_good_fiat = Arc::from([TgjuAsset {
                key: "price_dollar_rl".to_owned(),
                symbol: "USD".to_owned(),
                name_en: "US Dollar".to_owned(),
                name_fa: "دلار آمریکا".to_owned(),
                category: crate::domain::AssetCategory::Fiat,
                price_toman: Some(300_000),
                price_micro_toman: Some(300_000_000_000),
                price_rial: Some(3_000_000),
                price_usd: None,
                unit_multiplier: 1,
                change_val: 0,
                change_pct: 0.0,
                updated_time: "19:00".to_owned(),
            }]);
        }

        // Disable TON, BTC, and USD and trigger recompute_with_current_cache().
        settings.assets.disabled = vec!["TON".to_owned(), "BTC".to_owned(), "USD".to_owned()];
        let _ = settings_tx.send(Arc::new(settings));
        poller.recompute_with_current_cache().await;

        let snap = snap_rx.borrow().clone();
        assert!(!snap.crypto.iter().any(|c| c.symbol == "TON"));
        assert!(!snap.crypto.iter().any(|c| c.symbol == "BTC"));
        assert!(snap.crypto.iter().any(|c| c.symbol == "ETH"));
        assert!(snap.gold.iter().any(|g| g.symbol == "GERAM18"));
        assert!(!snap.fiat.iter().any(|f| f.symbol == "USD"));

        let inner = poller.inner.lock().await;
        assert_eq!(
            inner
                .sources
                .get(&SourceId::TgjuMarket)
                .and_then(|s| s.etag.as_deref()),
            None,
            "TgjuMarket ETag must be cleared on config recompute"
        );
    }

    #[tokio::test]
    async fn stale_inflight_tgju_poll_cannot_reintroduce_disabled_asset_or_restore_etag() {
        let client_res = crate::sources::build_http_client(None);
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            return;
        };

        let mut settings = PollerSettings::default();
        let TestPollerHarness {
            poller,
            settings_tx,
            ..
        } = build_test_poller(client, settings.clone());

        // Capture generation before an admin config patch runs concurrently.
        let captured_gen = poller.inner.lock().await.asset_config_gen;

        // Admin disables USD and recompute_with_current_cache() bumps asset_config_gen & clears etag.
        settings.assets.disabled = vec!["USD".to_owned()];
        let _ = settings_tx.send(Arc::new(settings.clone()));
        poller.recompute_with_current_cache().await;

        // Now the outdated in-flight TgjuMarket poll completes with USD, EUR, and a stale ETag.
        let stale_fiat = vec![
            TgjuAsset {
                key: "price_dollar_rl".to_owned(),
                symbol: "USD".to_owned(),
                name_en: "US Dollar".to_owned(),
                name_fa: "دلار آمریکا".to_owned(),
                category: crate::domain::AssetCategory::Fiat,
                price_toman: Some(300_000),
                price_micro_toman: Some(300_000_000_000),
                price_rial: Some(3_000_000),
                price_usd: None,
                unit_multiplier: 1,
                change_val: 0,
                change_pct: 0.0,
                updated_time: "19:00".to_owned(),
            },
            TgjuAsset {
                key: "price_eur".to_owned(),
                symbol: "EUR".to_owned(),
                name_en: "Euro".to_owned(),
                name_fa: "یورو".to_owned(),
                category: crate::domain::AssetCategory::Fiat,
                price_toman: Some(325_000),
                price_micro_toman: Some(325_000_000_000),
                price_rial: Some(3_250_000),
                price_usd: None,
                unit_multiplier: 1,
                change_val: 0,
                change_pct: 0.0,
                updated_time: "19:00".to_owned(),
            },
        ];

        {
            let mut inner = poller.inner.lock().await;
            inner.apply_tgju_fetch(
                Vec::new(),
                stale_fiat,
                Some("\"stale-etag-v1\"".to_owned()),
                captured_gen,
                &settings.assets,
                1_796_760_000,
                50,
            );
            assert!(
                !inner.last_good_fiat.iter().any(|f| f.symbol == "USD"),
                "disabled USD must not be reintroduced by stale in-flight TgjuMarket poll"
            );
            assert!(inner.last_good_fiat.iter().any(|f| f.symbol == "EUR"));
            assert_eq!(
                inner
                    .sources
                    .get(&SourceId::TgjuMarket)
                    .and_then(|s| s.etag.as_deref()),
                None,
                "stale in-flight TgjuMarket poll must NOT restore ETag after config change"
            );
        }
    }

    #[tokio::test]
    async fn poller_snapshot_preserves_tgju_timestamp_independently_of_later_ticks() {
        let client_res = crate::sources::build_http_client(None);
        assert!(client_res.is_ok());
        let Ok(client) = client_res else {
            return;
        };

        let settings = PollerSettings::default();
        let TestPollerHarness { poller, .. } = build_test_poller(client, settings.clone());

        let t_tgju_ok = 1_796_760_000i64;
        let fiat = vec![TgjuAsset {
            key: "price_dollar_rl".to_owned(),
            symbol: "USD".to_owned(),
            name_en: "US Dollar".to_owned(),
            name_fa: "دلار آمریکا".to_owned(),
            category: crate::domain::AssetCategory::Fiat,
            price_toman: Some(291_000),
            price_micro_toman: Some(291_000_000_000),
            price_rial: Some(2_910_000),
            price_usd: None,
            unit_multiplier: 1,
            change_val: 0,
            change_pct: 0.0,
            updated_time: "19:00".to_owned(),
        }];

        let mut inner = poller.inner.lock().await;
        let gen0 = inner.asset_config_gen;
        inner.apply_tgju_fetch(
            Vec::new(),
            fiat,
            Some("\"etag-1\"".to_owned()),
            gen0,
            &settings.assets,
            t_tgju_ok,
            120,
        );
        let (snap_fresh, _) = inner.build_snapshot(&settings, t_tgju_ok + 30);
        assert_eq!(snap_fresh.tgju_fetched_at_unix, Some(t_tgju_ok));
        assert_eq!(
            snap_fresh.domain_freshness(crate::domain::SnapshotDomain::Tgju, t_tgju_ok + 30, 180),
            crate::domain::DataFreshness::Fresh
        );

        // Simulate subsequent TGJU failure while outer snapshot advances 10 minutes later.
        if let Some(st) = inner.sources.get_mut(&SourceId::TgjuMarket) {
            st.breaker.record_failure(t_tgju_ok + 600);
            st.last_error = Some("simulated timeout".to_owned());
        }
        let (snap_stale, _) = inner.build_snapshot(&settings, t_tgju_ok + 600);
        assert_eq!(snap_stale.fetched_at_unix, t_tgju_ok + 600);
        assert_eq!(snap_stale.tgju_fetched_at_unix, Some(t_tgju_ok));
        assert_eq!(
            snap_stale.domain_freshness(crate::domain::SnapshotDomain::Tgju, t_tgju_ok + 600, 180),
            crate::domain::DataFreshness::Stale
        );
        assert_eq!(
            snap_stale.domain_source_status(crate::domain::SnapshotDomain::Tgju),
            "degraded"
        );
    }
}
