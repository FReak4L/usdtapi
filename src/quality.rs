//! Hardened **10-Stage Composable Exchange Validator Pipeline** for Iranian USDT quotes.
//!
//! ### Pipeline Stages (`ValidatorStageStats` telemetry emitted per tick)
//! 1. `v1_blocklist` (Pre-Filter) — runtime exchange blocklist (unless allowlisted).
//! 2. `v2_quote_sanity` (Pre-Filter) — rejects `ask <= 0` or extreme corridor breaches `[10_000..=50_000_000]` IRT.
//! 3. `v3_freshness_clock` (Pre-Filter) — pre-dedup future-skew clamp, missing Tier-2 ts rejection, and max stale age.
//! 4. `v4_unit_rescale_10x` (Normalize) — safe 10×/0.1× Rial↔Toman rescaling strictly against `all_median` BEFORE flash-volatility.
//! 5. `v5_frozen_quote` (Temporal) — detects stuck caches with identical `(ask, bid, high, low)` over `N` consecutive polls while Orderbook peers moved `>= 50 bps`.
//! 6. `v6_tick_velocity` (Temporal) — rejects unilateral single-exchange jump spikes `> max_velocity_bps` within `<= 60s` when `< 50%` of Orderbook peers moved in the same direction.
//! 7. `v7_weighted_mad_z` (Cross-Sectional) — liquidity-weighted median (`Orderbook=100`, `OtcBroker=40`, `Aggregator=25`), bounded MAD, symmetric `ln(P/M)` bps, Modified Z-score, and Orderbook-only flash-volatility majority override.
//! 8. `v8_book_integrity` (Cross-Sectional) — drops inverted bids (`bid > ask`), excessive spreads, and phantom bids (`> 2.5%` off peer median bids); flags zero-spread orderbooks & 24h H/L corridor violations (`±2%`).
//! 9. `v9_quorum_drift` (Post-Score) — flags median shifts `> 100 bps` caused purely by exchange set-membership churn.
//! 10. `v10_trust_and_arb` (Post-Score) — updates per-exchange EWMA `trust_score` (`0..100`) and scans net-of-fee cross-exchange arbitrage opportunities.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::domain::{
    ArbitrageOpportunity, BadBidExchange, ExchangeKind, ExcludedExchange, ExclusionReason,
    QuorumTier, QuoteFlag, RawExchangeQuote, SourceId, SourceTier, TrustedExchange, UsdtSnapshot,
    UsdtStats, ValidatorStageStats, div10_half_up,
};
use crate::jalali::{format_jalali_tehran, format_rfc3339_utc, normalize_exchange_slug};

/// Constant `Phi^{-1}(0.75) = 0.67448975...` scaling MAD to match normal sigma.
pub const MODIFIED_Z_SCALE: f64 = 0.674_489_750_196_081_7;

const MIN_SANE_USDT_TOMAN: i64 = 10_000;
const MAX_SANE_USDT_TOMAN: i64 = 50_000_000;
const FROZEN_PEER_MOVE_BPS: f64 = 50.0;
const PHANTOM_BID_TOLERANCE_PCT: f64 = 2.5;
const QUORUM_DRIFT_JUMP_BPS: f64 = 100.0;
const QUORUM_DRIFT_SURVIVOR_MAX_BPS: f64 = 20.0;

/// Runtime-tunable quality parameters with compile-time safety bounds enforced in `config.rs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct QualityParams {
    pub dev_tolerance_pct: f64,
    pub mad_multiplier: f64,
    pub max_band_pct: f64,
    pub max_stale_minutes: i64,
    pub stale_warn_minutes: i64,
    pub max_future_skew_minutes: i64,
    pub max_spread_pct: f64,
    pub min_trusted: usize,
    pub blocklist: Vec<String>,
    pub allowlist: Vec<String>,
    /// Consecutive unchanged polls (while Orderbook peers move >= 50 bps) before excluding as `FROZEN_QUOTE`.
    pub max_frozen_polls: u32,
    /// Unilateral tick-to-tick jump threshold (bps within <= 60s) before excluding as `VELOCITY_SPIKE`.
    pub max_velocity_bps: f64,
    /// Default round-trip taker fee (bps) deducted by the arbitrage scanner.
    pub default_arb_fee_bps: f64,
}

impl Default for QualityParams {
    fn default() -> Self {
        Self {
            dev_tolerance_pct: 2.5,
            mad_multiplier: 3.5,
            max_band_pct: 12.0,
            max_stale_minutes: 360,
            stale_warn_minutes: 90,
            max_future_skew_minutes: 15,
            max_spread_pct: 5.0,
            min_trusted: 3,
            blocklist: vec!["پول نو".to_owned()],
            allowlist: Vec::new(),
            max_frozen_polls: 10,
            max_velocity_bps: 300.0,
            default_arb_fee_bps: 35.0,
        }
    }
}

/// Compact inline tick record stored in a fixed-size ring per exchange (zero heap churn).
#[derive(Debug, Clone, Copy, Default)]
struct TickRecord {
    ts_unix: i64,
    ask_toman: i64,
    bid_toman: i64,
    high_toman: Option<i64>,
    low_toman: Option<i64>,
}

/// Per-exchange temporal history & EWMA reliability state retained across poll ticks.
#[derive(Debug, Clone)]
struct ExchangeMemoryEntry {
    ring: [TickRecord; 12],
    len: usize,
    head: usize,
    unchanged_streak: u32,
    peer_median_at_change: i64,
    ewma_trust: f64,
    trust_initialized: bool,
    velocity_rejected_quote_ts: Option<i64>,
    velocity_rejected_until_unix: Option<i64>,
    velocity_rejected_detail: Option<String>,
}

impl Default for ExchangeMemoryEntry {
    fn default() -> Self {
        Self {
            ring: [TickRecord::default(); 12],
            len: 0,
            head: 0,
            unchanged_streak: 0,
            peer_median_at_change: 0,
            ewma_trust: 85.0,
            trust_initialized: false,
            velocity_rejected_quote_ts: None,
            velocity_rejected_until_unix: None,
            velocity_rejected_detail: None,
        }
    }
}

impl ExchangeMemoryEntry {
    fn latest(&self) -> Option<TickRecord> {
        if self.len == 0 {
            None
        } else {
            let idx = (self.head + self.ring.len() - 1) % self.ring.len();
            Some(self.ring[idx])
        }
    }

    fn push(&mut self, rec: TickRecord, peer_median: i64) {
        let same = self.latest().is_some_and(|prev| {
            prev.ask_toman == rec.ask_toman
                && prev.bid_toman == rec.bid_toman
                && prev.high_toman == rec.high_toman
                && prev.low_toman == rec.low_toman
        });
        if same {
            self.unchanged_streak = self.unchanged_streak.saturating_add(1);
            if self.peer_median_at_change == 0 && peer_median > 0 {
                self.peer_median_at_change = peer_median;
            }
        } else {
            self.unchanged_streak = 0;
            self.peer_median_at_change = peer_median;
        }
        self.ring[self.head] = rec;
        self.head = (self.head + 1) % self.ring.len();
        if self.len < self.ring.len() {
            self.len += 1;
        }
    }

    fn update_trust(&mut self, observation: f64) -> f64 {
        // Exponentially weighted moving average (alpha = 0.25) clamped to [0, 100].
        self.ewma_trust = (0.75 * self.ewma_trust + 0.25 * observation).clamp(0.0, 100.0);
        self.trust_initialized = true;
        round2(self.ewma_trust)
    }

    fn clear_velocity_rejection(&mut self) {
        self.velocity_rejected_quote_ts = None;
        self.velocity_rejected_until_unix = None;
        self.velocity_rejected_detail = None;
    }
}

/// Cross-tick temporal memory owned by `PollerInner` enabling `V5_FrozenQuote`,
/// `V6_TickVelocity`, `V9_QuorumDrift`, and `V10_TrustScore` without heap churn.
#[derive(Debug, Default, Clone)]
pub struct QualityMemory {
    by_slug: HashMap<String, ExchangeMemoryEntry>,
    prev_trusted_asks: HashMap<String, i64>,
}

impl QualityMemory {
    pub fn new() -> Self {
        Self::default()
    }
}

#[derive(Debug)]
struct DedupEntry {
    quote: RawExchangeQuote,
    clamped_ts: Option<i64>,
    was_future_clamped: bool,
}

/// Deduplicate raw quotes across Tier-1 direct connectors and Tier-2 aggregators
/// **after** clamping future-skewed timestamps so a broken Tier-2 clock cannot evict
/// a live Tier-1 direct quote.
pub fn deduplicate_quotes(
    raw_quotes: Vec<RawExchangeQuote>,
    now_unix: i64,
    max_future_secs: i64,
) -> Vec<RawExchangeQuote> {
    deduplicate_entries(
        raw_quotes,
        now_unix,
        max_future_secs,
        QualityParams::default().max_stale_minutes,
    )
    .into_iter()
    .map(|e| e.quote)
    .collect()
}

fn deduplicate_entries(
    raw_quotes: Vec<RawExchangeQuote>,
    now_unix: i64,
    max_future_secs: i64,
    max_stale_min: i64,
) -> Vec<DedupEntry> {
    let mut best_by_slug: HashMap<String, DedupEntry> = HashMap::with_capacity(raw_quotes.len());
    for mut q in raw_quotes {
        let slug = if q.slug.is_empty() {
            normalize_exchange_slug(&q.name)
        } else {
            normalize_exchange_slug(&q.slug)
        };
        if slug.is_empty() {
            continue;
        }
        q.slug.clone_from(&slug);

        let (clamped_ts, was_future_clamped) = match q.quoted_at_unix {
            Some(ts) if ts > now_unix + max_future_secs => (Some(now_unix), true),
            other => (other, false),
        };
        let incoming = DedupEntry {
            quote: q,
            clamped_ts,
            was_future_clamped,
        };

        match best_by_slug.get(&slug) {
            None => {
                best_by_slug.insert(slug, incoming);
            }
            Some(existing) => {
                if is_better_dedup_candidate(&incoming, existing, now_unix, max_stale_min) {
                    best_by_slug.insert(slug, incoming);
                }
            }
        }
    }
    best_by_slug.into_values().collect()
}

fn is_dedup_entry_fresh(entry: &DedupEntry, now_unix: i64, max_stale_min: i64) -> bool {
    match entry.clamped_ts {
        Some(ts) => now_unix.saturating_sub(ts).max(0) / 60 <= max_stale_min,
        None => entry.quote.tier == SourceTier::Tier1Direct,
    }
}

fn is_better_dedup_candidate(
    incoming: &DedupEntry,
    existing: &DedupEntry,
    now_unix: i64,
    max_stale_min: i64,
) -> bool {
    let inc_valid = incoming.quote.ask_toman > 0;
    let ext_valid = existing.quote.ask_toman > 0;
    if inc_valid != ext_valid {
        return inc_valid;
    }

    let inc_fresh = is_dedup_entry_fresh(incoming, now_unix, max_stale_min);
    let ext_fresh = is_dedup_entry_fresh(existing, now_unix, max_stale_min);
    if inc_fresh != ext_fresh {
        return inc_fresh;
    }

    // When both candidates are fresh, direct Tier-1 connectors always beat Tier-2 scrapes.
    if inc_fresh && incoming.quote.tier != existing.quote.tier {
        return incoming.quote.tier < existing.quote.tier;
    }

    let inc_ts = incoming.clamped_ts.map_or(i64::MIN, |ts| ts.min(now_unix));
    let ext_ts = existing.clamped_ts.map_or(i64::MIN, |ts| ts.min(now_unix));
    if inc_ts != ext_ts {
        return inc_ts > ext_ts;
    }

    if incoming.quote.tier != existing.quote.tier {
        return incoming.quote.tier < existing.quote.tier;
    }

    incoming.quote.bid_toman > existing.quote.bid_toman
}

#[derive(Debug)]
struct Candidate {
    quote: RawExchangeQuote,
    ask: i64,
    bid: i64,
    stale_min: i64,
    clamped_ts: Option<i64>,
    flags: Vec<QuoteFlag>,
    allowlisted: bool,
    kind: ExchangeKind,
    source_updated: bool,
}

fn make_stage(id: &str, phase: &str) -> ValidatorStageStats {
    ValidatorStageStats {
        id: id.to_owned(),
        phase: phase.to_owned(),
        inspected: 0,
        passed: 0,
        flagged: 0,
        rejected: 0,
    }
}

/// Stateless entrypoint running the full 10-stage validator pipeline (backwards compatible).
pub fn evaluate_usdt_quotes(
    raw_quotes: Vec<RawExchangeQuote>,
    params: &QualityParams,
    now_unix: i64,
    previous_median_toman: Option<i64>,
) -> UsdtSnapshot {
    let mut ephemeral = QualityMemory::new();
    evaluate_usdt_quotes_with_memory(
        raw_quotes,
        params,
        now_unix,
        previous_median_toman,
        &mut ephemeral,
    )
}

/// Stateful entrypoint running all 10 composable validators with cross-tick temporal memory.
pub fn evaluate_usdt_quotes_with_memory(
    raw_quotes: Vec<RawExchangeQuote>,
    params: &QualityParams,
    now_unix: i64,
    previous_median_toman: Option<i64>,
    memory: &mut QualityMemory,
) -> UsdtSnapshot {
    evaluate_usdt_quotes_with_memory_and_updates(
        raw_quotes,
        params,
        now_unix,
        previous_median_toman,
        memory,
        None,
    )
}

/// Stateful entrypoint aware of which `SourceId`s actually delivered fresh data on this tick.
///
/// When `updated_sources` is `Some(ids)`, quotes belonging to sources NOT in `ids` are treated as
/// carried-over cache entries: their temporal `unchanged_streak` and `TickRecord.ts_unix` are NOT
/// mutated on un-polled ticks, preventing false `FROZEN_QUOTE` and `VELOCITY_SPIKE` exclusions on
/// slower-cadence sources across faster peer ticks.
pub fn evaluate_usdt_quotes_with_memory_and_updates(
    raw_quotes: Vec<RawExchangeQuote>,
    params: &QualityParams,
    now_unix: i64,
    previous_median_toman: Option<i64>,
    memory: &mut QualityMemory,
    updated_sources: Option<&[SourceId]>,
) -> UsdtSnapshot {
    let max_future_secs = params.max_future_skew_minutes.clamp(1, 120) * 60;
    let max_stale_min = params.max_stale_minutes.clamp(1, 4320);
    let warn_stale_min = params.stale_warn_minutes.clamp(1, max_stale_min);
    let max_frozen_polls = params.max_frozen_polls.clamp(3, 100);
    let max_velocity_bps = if params.max_velocity_bps.is_finite() {
        params.max_velocity_bps.clamp(50.0, 5000.0)
    } else {
        300.0
    };
    let arb_fee_bps = if params.default_arb_fee_bps.is_finite() {
        params.default_arb_fee_bps.clamp(0.0, 500.0)
    } else {
        35.0
    };

    let deduped = deduplicate_entries(raw_quotes, now_unix, max_future_secs, max_stale_min);

    let blocked_slugs: HashSet<String> = params
        .blocklist
        .iter()
        .map(|s| normalize_exchange_slug(s))
        .filter(|s| !s.is_empty())
        .collect();
    let allowed_slugs: HashSet<String> = params
        .allowlist
        .iter()
        .map(|s| normalize_exchange_slug(s))
        .filter(|s| !s.is_empty())
        .collect();

    let mut s1_blocklist = make_stage("v1_blocklist", "pre_filter");
    let mut s2_sanity = make_stage("v2_quote_sanity", "pre_filter");
    let mut s3_freshness = make_stage("v3_freshness_clock", "pre_filter");
    let mut s4_rescale = make_stage("v4_unit_rescale_10x", "normalize");
    let mut s5_frozen = make_stage("v5_frozen_quote", "temporal");
    let mut s6_velocity = make_stage("v6_tick_velocity", "temporal");
    let mut s7_weighted_mad = make_stage("v7_weighted_mad_z", "cross_sectional");
    let mut s8_book = make_stage("v8_book_integrity", "cross_sectional");
    let mut s9_drift = make_stage("v9_quorum_drift", "post_score");
    let mut s10_trust_arb = make_stage("v10_trust_and_arb", "post_score");

    let mut excluded: Vec<ExcludedExchange> = Vec::new();
    let mut bad_bids: Vec<BadBidExchange> = Vec::new();
    let mut fresh_candidates: Vec<Candidate> = Vec::with_capacity(deduped.len());

    // Stages 1-3: Blocklist, Quote Sanity, Clock Skew & Staleness
    for entry in deduped {
        let q = entry.quote;
        let is_allowed = allowed_slugs.contains(&q.slug);
        s1_blocklist.inspected += 1;
        if !is_allowed && blocked_slugs.contains(&q.slug) {
            s1_blocklist.rejected += 1;
            excluded.push(ExcludedExchange {
                slug: q.slug,
                name: q.name,
                source: q.source,
                raw_ask_toman: q.ask_toman,
                raw_bid_toman: q.bid_toman,
                reason: ExclusionReason::Blocked,
                detail: "Matched runtime exchange blocklist".to_owned(),
                stale_minutes: None,
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }
        s1_blocklist.passed += 1;

        s2_sanity.inspected += 1;
        if q.ask_toman <= 0 {
            s2_sanity.rejected += 1;
            excluded.push(ExcludedExchange {
                slug: q.slug,
                name: q.name,
                source: q.source,
                raw_ask_toman: q.ask_toman,
                raw_bid_toman: q.bid_toman,
                reason: ExclusionReason::NoQuote,
                detail: "Exchange returned empty or non-positive ask quote".to_owned(),
                stale_minutes: None,
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }
        s2_sanity.passed += 1;

        let mut flags = Vec::new();
        if is_allowed {
            flags.push(QuoteFlag::Allowlisted);
        }
        let kind = q.source.kind();
        if kind == ExchangeKind::OtcBroker {
            flags.push(QuoteFlag::OtcWeighted);
        }

        s3_freshness.inspected += 1;
        if entry.was_future_clamped {
            flags.push(QuoteFlag::FutureSkewClamped);
            s3_freshness.flagged += 1;
        }

        let stale_min = if let Some(ts) = entry.clamped_ts {
            now_unix.saturating_sub(ts).max(0) / 60
        } else {
            if !is_allowed && q.tier == SourceTier::Tier2Aggregator {
                s3_freshness.rejected += 1;
                excluded.push(ExcludedExchange {
                    slug: q.slug,
                    name: q.name,
                    source: q.source,
                    raw_ask_toman: q.ask_toman,
                    raw_bid_toman: q.bid_toman,
                    reason: ExclusionReason::Stale,
                    detail: "Tier-2 quote missing parseable timestamp".to_owned(),
                    stale_minutes: None,
                    dev_pct: None,
                    modified_z_score: None,
                });
                continue;
            }
            0
        };

        if !is_allowed && stale_min > max_stale_min {
            s3_freshness.rejected += 1;
            excluded.push(ExcludedExchange {
                slug: q.slug,
                name: q.name,
                source: q.source,
                raw_ask_toman: q.ask_toman,
                raw_bid_toman: q.bid_toman,
                reason: ExclusionReason::Stale,
                detail: format!(
                    "Quote is {stale_min}m old (exceeds max_stale_minutes={max_stale_min})"
                ),
                stale_minutes: Some(stale_min),
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }

        if stale_min >= warn_stale_min {
            flags.push(QuoteFlag::Delayed);
            s3_freshness.flagged += 1;
        }
        s3_freshness.passed += 1;

        let ask = q.ask_toman;
        let bid = q.bid_toman;
        let source_updated = updated_sources.is_none_or(|srcs| srcs.contains(&q.source));
        fresh_candidates.push(Candidate {
            quote: q,
            ask,
            bid,
            stale_min,
            clamped_ts: entry.clamped_ts,
            flags,
            allowlisted: is_allowed,
            kind,
            source_updated,
        });
    }

    if fresh_candidates.is_empty() {
        return empty_usdt_snapshot(
            now_unix,
            params,
            excluded,
            bad_bids,
            vec![
                s1_blocklist,
                s2_sanity,
                s3_freshness,
                s4_rescale,
                s5_frozen,
                s6_velocity,
                s7_weighted_mad,
                s8_book,
                s9_drift,
                s10_trust_arb,
            ],
        );
    }

    // Stage 4: Safe 10x / 0.1x Rial-Toman unit rescaling against rough all_median BEFORE flash-volatility.
    let mut rough_asks: Vec<i64> = fresh_candidates.iter().map(|c| c.ask).collect();
    let all_rough = median_i64(&mut rough_asks);
    let rough_ref = match previous_median_toman {
        Some(prev) if prev > 0 && fresh_candidates.len() <= 2 => prev,
        _ => all_rough,
    };

    let mut post_rescale: Vec<Candidate> = Vec::with_capacity(fresh_candidates.len());
    for mut cand in fresh_candidates {
        s4_rescale.inspected += 1;
        let mut rescaled = false;
        if let Some(fixed) = maybe_rescale_unit(cand.ask, rough_ref) {
            cand.ask = fixed;
            cand.flags.push(QuoteFlag::UnitRescaledAsk);
            rescaled = true;
        }
        if cand.bid > 0
            && let Some(fixed_bid) = maybe_rescale_unit(cand.bid, rough_ref)
        {
            cand.bid = fixed_bid;
            cand.flags.push(QuoteFlag::UnitRescaledBid);
            rescaled = true;
        }
        if rescaled {
            s4_rescale.flagged += 1;
        }
        // Post-rescale corridor sanity check (after 10x fix has had its chance).
        if !cand.allowlisted && (cand.ask < MIN_SANE_USDT_TOMAN || cand.ask > MAX_SANE_USDT_TOMAN) {
            s2_sanity.rejected += 1;
            excluded.push(ExcludedExchange {
                slug: cand.quote.slug,
                name: cand.quote.name,
                source: cand.quote.source,
                raw_ask_toman: cand.ask,
                raw_bid_toman: cand.bid,
                reason: ExclusionReason::NoQuote,
                detail: format!(
                    "Ask {} IRT outside sane corridor [{MIN_SANE_USDT_TOMAN}..={MAX_SANE_USDT_TOMAN}]",
                    cand.ask
                ),
                stale_minutes: Some(cand.stale_min),
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }
        s4_rescale.passed += 1;
        post_rescale.push(cand);
    }

    if post_rescale.is_empty() {
        return empty_usdt_snapshot(
            now_unix,
            params,
            excluded,
            bad_bids,
            vec![
                s1_blocklist,
                s2_sanity,
                s3_freshness,
                s4_rescale,
                s5_frozen,
                s6_velocity,
                s7_weighted_mad,
                s8_book,
                s9_drift,
                s10_trust_arb,
            ],
        );
    }

    // Compute current Orderbook Tier-1 peer median for temporal validators (V5 & V6).
    let mut ob_asks: Vec<i64> = post_rescale
        .iter()
        .filter(|c| c.kind == ExchangeKind::Orderbook)
        .map(|c| c.ask)
        .collect();
    let peer_ob_median = if ob_asks.is_empty() {
        let mut all: Vec<i64> = post_rescale.iter().map(|c| c.ask).collect();
        median_i64(&mut all)
    } else {
        median_i64(&mut ob_asks)
    };

    // Count how many Orderbook peers jumped up/down > max_velocity_bps within <= 60s
    // so genuine market-wide flash moves are NOT falsely flagged as unilateral velocity glitches.
    let mut ob_vel_up = 0usize;
    let mut ob_vel_down = 0usize;
    let mut ob_vel_eligible = 0usize;
    for cand in &post_rescale {
        let obs_ts = cand.clamped_ts.unwrap_or(now_unix);
        if cand.source_updated
            && cand.kind == ExchangeKind::Orderbook
            && let Some(mem) = memory.by_slug.get(&cand.quote.slug)
            && let Some(prev) = mem.latest()
            && prev.ask_toman > 0
            && (0..=60).contains(&obs_ts.saturating_sub(prev.ts_unix))
        {
            ob_vel_eligible += 1;
            let bps = ((cand.ask as f64) / (prev.ask_toman as f64)).ln() * 10_000.0;
            if bps > max_velocity_bps {
                ob_vel_up += 1;
            } else if bps < -max_velocity_bps {
                ob_vel_down += 1;
            }
        }
    }

    // Stages 5 & 6: Temporal Validators (V5 Frozen Quote + V6 Tick Velocity)
    let mut temporal_candidates: Vec<Candidate> = Vec::with_capacity(post_rescale.len());
    for mut cand in post_rescale {
        let slug = cand.quote.slug.clone();
        let obs_ts = cand.clamped_ts.unwrap_or(now_unix);
        let entry = memory.by_slug.entry(slug.clone()).or_default();

        // Check V6 Tick Velocity:
        // - Freshly updated sources clear prior rejection state and re-evaluate against history.
        // - Un-polled cached quotes previously rejected by V6 stay excluded across cached ticks
        //   and recomputes until their source is polled again or the 60s window expires.
        s6_velocity.inspected += 1;
        if cand.source_updated {
            entry.clear_velocity_rejection();
            if !cand.allowlisted
                && let Some(prev) = entry.latest()
                && prev.ask_toman > 0
            {
                let dt = obs_ts.saturating_sub(prev.ts_unix);
                if (0..=60).contains(&dt) {
                    let signed_bps = ((cand.ask as f64) / (prev.ask_toman as f64)).ln() * 10_000.0;
                    if signed_bps.abs() > max_velocity_bps {
                        let same_dir_peers = if signed_bps > 0.0 {
                            ob_vel_up
                        } else {
                            ob_vel_down
                        };
                        let peer_confirmed =
                            ob_vel_eligible >= 2 && same_dir_peers * 2 >= ob_vel_eligible;
                        if !peer_confirmed {
                            let detail = format!(
                                "Unilateral tick jump {signed_bps:+.1} bps in {dt}s exceeds max_velocity_bps={max_velocity_bps:.0}"
                            );
                            s6_velocity.rejected += 1;
                            entry.update_trust(20.0);
                            entry.velocity_rejected_quote_ts = Some(obs_ts);
                            entry.velocity_rejected_until_unix =
                                Some(now_unix.max(obs_ts).saturating_add(60));
                            entry.velocity_rejected_detail = Some(detail.clone());
                            excluded.push(ExcludedExchange {
                                slug: cand.quote.slug,
                                name: cand.quote.name,
                                source: cand.quote.source,
                                raw_ask_toman: cand.ask,
                                raw_bid_toman: cand.bid,
                                reason: ExclusionReason::VelocitySpike,
                                detail,
                                stale_minutes: Some(cand.stale_min),
                                dev_pct: None,
                                modified_z_score: None,
                            });
                            continue;
                        }
                    }
                }
            }
        } else if !cand.allowlisted
            && entry.velocity_rejected_quote_ts == Some(obs_ts)
            && entry
                .velocity_rejected_until_unix
                .is_some_and(|until| now_unix <= until)
        {
            s6_velocity.rejected += 1;
            let detail = entry.velocity_rejected_detail.clone().unwrap_or_else(|| {
                "Cached quote remains quarantined by V6 velocity gate".to_owned()
            });
            excluded.push(ExcludedExchange {
                slug: cand.quote.slug,
                name: cand.quote.name,
                source: cand.quote.source,
                raw_ask_toman: cand.ask,
                raw_bid_toman: cand.bid,
                reason: ExclusionReason::VelocitySpike,
                detail,
                stale_minutes: Some(cand.stale_min),
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }
        s6_velocity.passed += 1;

        // Push tick ONLY when source was actually polled on this tick (or seeding first observation).
        // Un-polled cached quotes must NOT increment `unchanged_streak` or overwrite `ts_unix`.
        if cand.source_updated || entry.latest().is_none() {
            entry.push(
                TickRecord {
                    ts_unix: obs_ts,
                    ask_toman: cand.ask,
                    bid_toman: cand.bid,
                    high_toman: cand.quote.high_toman,
                    low_toman: cand.quote.low_toman,
                },
                peer_ob_median,
            );
        }

        s5_frozen.inspected += 1;
        let peer_drift_bps = if entry.peer_median_at_change > 0 && peer_ob_median > 0 {
            (((peer_ob_median as f64) / (entry.peer_median_at_change as f64)).ln() * 10_000.0).abs()
        } else {
            0.0
        };
        if !cand.allowlisted
            && entry.unchanged_streak >= max_frozen_polls
            && peer_drift_bps >= FROZEN_PEER_MOVE_BPS
        {
            s5_frozen.rejected += 1;
            entry.update_trust(15.0);
            excluded.push(ExcludedExchange {
                slug: cand.quote.slug,
                name: cand.quote.name,
                source: cand.quote.source,
                raw_ask_toman: cand.ask,
                raw_bid_toman: cand.bid,
                reason: ExclusionReason::FrozenQuote,
                detail: format!(
                    "Unchanged for {} consecutive polls while peer orderbooks moved {peer_drift_bps:.1} bps",
                    entry.unchanged_streak
                ),
                stale_minutes: Some(cand.stale_min),
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }
        if entry.unchanged_streak >= (max_frozen_polls / 2).max(2)
            && peer_drift_bps >= FROZEN_PEER_MOVE_BPS * 0.5
        {
            cand.flags.push(QuoteFlag::FrozenWarning);
            s5_frozen.flagged += 1;
        }
        s5_frozen.passed += 1;
        temporal_candidates.push(cand);
    }

    if temporal_candidates.is_empty() {
        return empty_usdt_snapshot(
            now_unix,
            params,
            excluded,
            bad_bids,
            vec![
                s1_blocklist,
                s2_sanity,
                s3_freshness,
                s4_rescale,
                s5_frozen,
                s6_velocity,
                s7_weighted_mad,
                s8_book,
                s9_drift,
                s10_trust_arb,
            ],
        );
    }

    // Stage 7: Weighted Median + Bounded MAD + Log-Return + Modified Z-Score
    // + Orderbook-ONLY flash-volatility majority override (OTC brokers can NEVER outvote orderbooks!).
    let (ref_median, volatile) =
        compute_post_rescale_reference(&temporal_candidates, previous_median_toman);

    let ref_f = ref_median as f64;
    // When Orderbook flash-volatility triggers, compute MAD strictly over fresh Orderbook Tier-1
    // quotes so lagging Tier-2/OTC quotes cannot inflate MAD and sneak past the outlier band!
    let mut abs_pct_devs: Vec<f64> = temporal_candidates
        .iter()
        .filter(|c| {
            !volatile
                || (c.quote.tier == SourceTier::Tier1Direct && c.kind == ExchangeKind::Orderbook)
        })
        .map(|c| ((c.ask as f64 - ref_f).abs() / ref_f) * 100.0)
        .collect();
    let mad_pct = median_f64(&mut abs_pct_devs);

    let floor_pct = if params.dev_tolerance_pct.is_finite() {
        params.dev_tolerance_pct.clamp(0.1, 25.0)
    } else {
        2.5
    };
    let mult = if params.mad_multiplier.is_finite() {
        params.mad_multiplier.clamp(1.5, 10.0)
    } else {
        3.5
    };
    let cap_pct = if params.max_band_pct.is_finite() {
        params.max_band_pct.clamp(floor_pct, 50.0)
    } else {
        12.0_f64.max(floor_pct)
    };
    let band_pct = (mad_pct * mult).clamp(floor_pct, cap_pct);

    let max_spread = if params.max_spread_pct.is_finite() {
        params.max_spread_pct.clamp(0.5, 25.0)
    } else {
        5.0
    };

    let mut survivors: Vec<(Candidate, f64, f64, f64)> =
        Vec::with_capacity(temporal_candidates.len());
    for cand in temporal_candidates {
        s7_weighted_mad.inspected += 1;
        let ask_f = cand.ask as f64;
        let dev_pct = ((ask_f - ref_f) / ref_f) * 100.0;
        let log_dev_bps = (ask_f / ref_f).ln() * 10_000.0;
        let modified_z = if mad_pct > 1e-9 {
            MODIFIED_Z_SCALE * dev_pct / mad_pct
        } else {
            0.0
        };

        if !cand.allowlisted && dev_pct.abs() > band_pct {
            s7_weighted_mad.rejected += 1;
            if let Some(mem) = memory.by_slug.get_mut(&cand.quote.slug) {
                mem.update_trust(25.0);
            }
            excluded.push(ExcludedExchange {
                slug: cand.quote.slug,
                name: cand.quote.name,
                source: cand.quote.source,
                raw_ask_toman: cand.ask,
                raw_bid_toman: cand.bid,
                reason: ExclusionReason::Outlier,
                detail: format!(
                    "Deviation {dev_pct:+.2}% ({log_dev_bps:+.0} bps, Z={modified_z:+.2}) exceeds band +/-{band_pct:.2}%"
                ),
                stale_minutes: Some(cand.stale_min),
                dev_pct: Some(round2(dev_pct)),
                modified_z_score: Some(round2(modified_z)),
            });
            continue;
        }
        s7_weighted_mad.passed += 1;
        survivors.push((cand, dev_pct, log_dev_bps, modified_z));
    }

    if survivors.is_empty() {
        return empty_usdt_snapshot(
            now_unix,
            params,
            excluded,
            bad_bids,
            vec![
                s1_blocklist,
                s2_sanity,
                s3_freshness,
                s4_rescale,
                s5_frozen,
                s6_velocity,
                s7_weighted_mad,
                s8_book,
                s9_drift,
                s10_trust_arb,
            ],
        );
    }

    // Compute peer median valid bid for V8 Phantom Bid detection, excluding wide-spread corrupted bids.
    let mut peer_bids: Vec<i64> = survivors
        .iter()
        .filter(|(c, ..)| {
            c.bid > 0
                && c.bid <= c.ask
                && (((c.ask - c.bid) as f64 / (c.ask as f64)) * 100.0) <= max_spread
        })
        .map(|(c, ..)| c.bid)
        .collect();
    let peer_bid_median = if peer_bids.len() >= 2 {
        Some(median_i64(&mut peer_bids))
    } else {
        None
    };

    // Stage 8: Book Integrity (inverted bid, excessive spread, phantom bid, zero-spread OB, 24h H/L corridor)
    let mut trusted: Vec<TrustedExchange> = Vec::with_capacity(survivors.len());
    for (mut cand, dev_pct, log_dev_bps, modified_z) in survivors {
        s8_book.inspected += 1;
        let ask_f = cand.ask as f64;
        let mut book_flagged = false;

        // 24h H/L corridor sanity flag (±2% tolerance).
        if let Some(high) = cand.quote.high_toman
            && high > 0
            && (cand.ask as f64) > (high as f64) * 1.02
        {
            cand.flags.push(QuoteFlag::OutOf24hRange);
            book_flagged = true;
        } else if let Some(low) = cand.quote.low_toman
            && low > 0
            && (cand.ask as f64) < (low as f64) * 0.98
        {
            cand.flags.push(QuoteFlag::OutOf24hRange);
            book_flagged = true;
        }

        let valid_bid = if cand.bid > 0 {
            let spread_pct = ((cand.ask - cand.bid) as f64 / ask_f) * 100.0;
            let phantom_dev = peer_bid_median.map_or(0.0, |pm| {
                if pm > 0 {
                    ((cand.bid as f64 - pm as f64).abs() / (pm as f64)) * 100.0
                } else {
                    0.0
                }
            });

            if cand.bid > cand.ask || spread_pct > max_spread || spread_pct < 0.0 {
                cand.flags.push(QuoteFlag::BadBidDropped);
                s8_book.rejected += 1;
                bad_bids.push(BadBidExchange {
                    slug: cand.quote.slug.clone(),
                    name: cand.quote.name.clone(),
                    source: cand.quote.source,
                    ask_toman: cand.ask,
                    raw_bid_toman: cand.bid,
                    spread_pct: round2(spread_pct),
                    detail: if cand.bid > cand.ask {
                        "Bid exceeds ask (inverted book)".to_owned()
                    } else {
                        format!("Spread {spread_pct:.2}% exceeds max_spread_pct={max_spread:.2}%")
                    },
                });
                None
            } else if phantom_dev > PHANTOM_BID_TOLERANCE_PCT {
                cand.flags.push(QuoteFlag::PhantomBidDropped);
                s8_book.rejected += 1;
                bad_bids.push(BadBidExchange {
                    slug: cand.quote.slug.clone(),
                    name: cand.quote.name.clone(),
                    source: cand.quote.source,
                    ask_toman: cand.ask,
                    raw_bid_toman: cand.bid,
                    spread_pct: round2(spread_pct),
                    detail: format!(
                        "Phantom bid deviates {phantom_dev:.2}% from peer median bid (>{PHANTOM_BID_TOLERANCE_PCT:.1}%)"
                    ),
                });
                None
            } else {
                if cand.kind == ExchangeKind::Orderbook && cand.bid == cand.ask {
                    cand.flags.push(QuoteFlag::ZeroSpread);
                    book_flagged = true;
                }
                Some((cand.bid, cand.ask - cand.bid, round2(spread_pct)))
            }
        } else {
            None
        };

        if book_flagged {
            s8_book.flagged += 1;
        }
        s8_book.passed += 1;

        let (bid_toman, spread_toman, spread_pct) = match valid_bid {
            Some((b, st, sp)) => (Some(b), Some(st), Some(sp)),
            None => (None, None, None),
        };

        // Stage 10a: Compute instant reliability observation & update EWMA trust_score (0..100).
        let mut obs_score = match cand.kind {
            ExchangeKind::Orderbook => 96.0,
            ExchangeKind::OtcBroker => 82.0,
            ExchangeKind::Aggregator | ExchangeKind::MarketFeed => 72.0,
        };
        if bid_toman.is_none() {
            obs_score -= 6.0;
        }
        if cand.flags.contains(&QuoteFlag::Delayed) {
            obs_score -= 10.0;
        }
        if cand.flags.contains(&QuoteFlag::FrozenWarning) {
            obs_score -= 15.0;
        }
        if cand.flags.contains(&QuoteFlag::BadBidDropped)
            || cand.flags.contains(&QuoteFlag::PhantomBidDropped)
        {
            obs_score -= 12.0;
        }
        obs_score -= (dev_pct.abs() * 4.0).min(20.0);

        let trust_score = {
            let mem = memory.by_slug.entry(cand.quote.slug.clone()).or_default();
            if cand.source_updated || !mem.trust_initialized {
                mem.update_trust(obs_score.clamp(0.0, 100.0))
            } else {
                round2(mem.ewma_trust)
            }
        };

        trusted.push(TrustedExchange {
            slug: cand.quote.slug,
            name: cand.quote.name,
            source: cand.quote.source,
            tier: cand.quote.tier,
            exchange_kind: cand.kind,
            trust_score,
            ask_toman: cand.ask,
            ask_rial: cand.ask.saturating_mul(10),
            bid_toman,
            bid_rial: bid_toman.map(|b| b.saturating_mul(10)),
            spread_toman,
            spread_pct,
            high_toman: cand.quote.high_toman,
            low_toman: cand.quote.low_toman,
            change_24h_pct: cand.quote.change_24h_pct,
            dev_pct: round2(dev_pct),
            log_dev_bps: round2(log_dev_bps),
            modified_z_score: round2(modified_z),
            stale_minutes: cand.stale_min,
            quoted_at_utc: cand.clamped_ts.map(format_rfc3339_utc),
            quoted_at_jalali: cand.clamped_ts.map(format_jalali_tehran),
            flags: cand.flags,
            url: cand.quote.url,
        });
    }

    trusted.sort_by(|a, b| {
        a.ask_toman
            .cmp(&b.ask_toman)
            .then_with(|| a.slug.cmp(&b.slug))
    });

    // Aggregate final liquidity-weighted median & statistics strictly over trusted quotes.
    let mut weighted_pairs: Vec<(i64, u16)> = trusted
        .iter()
        .map(|t| (t.ask_toman, t.exchange_kind.base_weight().max(1)))
        .collect();
    let final_median = weighted_median_i64(&mut weighted_pairs);
    let sum_ask: i128 = trusted.iter().map(|t| i128::from(t.ask_toman)).sum();
    let avg_toman = (sum_ask / (trusted.len() as i128)) as i64;
    let min_ask = trusted.first().map_or(0, |t| t.ask_toman);
    let max_ask = trusted.last().map_or(0, |t| t.ask_toman);
    let best_buy_exchange = trusted.first().map_or_else(String::new, |t| t.name.clone());

    let best_sell = trusted
        .iter()
        .filter_map(|t| t.bid_toman.map(|b| (b, t.name.as_str())))
        .max_by_key(|(b, _)| *b);

    let (best_sell_toman, best_sell_exchange) = match best_sell {
        Some((b, n)) => (Some(b), Some(n.to_owned())),
        None => (None, None),
    };

    let (spread_toman, spread_pct) = match best_sell_toman {
        Some(bs) if min_ask > 0 => {
            let sp = min_ask - bs;
            let pct = (sp as f64 / min_ask as f64) * 100.0;
            (Some(sp), Some(round2(pct)))
        }
        _ => (None, None),
    };

    // Stage 9: Quorum Drift Guard (detect median jump caused purely by set-membership churn).
    s9_drift.inspected = 1;
    let mut quorum_drift = false;
    if let Some(prev_med) = previous_median_toman
        && prev_med > 0
        && final_median > 0
        && !memory.prev_trusted_asks.is_empty()
    {
        let med_jump_bps = (((final_median as f64) / (prev_med as f64)).ln() * 10_000.0).abs();
        if med_jump_bps > QUORUM_DRIFT_JUMP_BPS {
            let mut survivor_moves: Vec<f64> = trusted
                .iter()
                .filter_map(|t| {
                    let prev_a = *memory.prev_trusted_asks.get(&t.slug)?;
                    if prev_a > 0 {
                        Some((((t.ask_toman as f64) / (prev_a as f64)).ln() * 10_000.0).abs())
                    } else {
                        None
                    }
                })
                .collect();
            if !survivor_moves.is_empty()
                && median_f64(&mut survivor_moves) < QUORUM_DRIFT_SURVIVOR_MAX_BPS
            {
                quorum_drift = true;
                s9_drift.flagged = 1;
            }
        }
    }
    s9_drift.passed = 1;

    // Update surviving ask cache for next tick's V9 quorum drift check.
    memory.prev_trusted_asks.clear();
    for t in &trusted {
        memory.prev_trusted_asks.insert(t.slug.clone(), t.ask_toman);
    }

    // Stage 10b: Cross-Exchange Net-of-Fee Arbitrage Scanner.
    s10_trust_arb.inspected = trusted.len();
    let arbitrage = scan_arbitrage(&trusted, arb_fee_bps, 0.0);
    s10_trust_arb.passed = trusted.len();
    s10_trust_arb.flagged = arbitrage.len();

    let tier1_count = trusted
        .iter()
        .filter(|t| t.tier == SourceTier::Tier1Direct)
        .count();
    let tier2_count = trusted
        .iter()
        .filter(|t| t.tier == SourceTier::Tier2Aggregator)
        .count();
    let delayed_count = trusted
        .iter()
        .filter(|t| t.flags.contains(&QuoteFlag::Delayed))
        .count();

    let quorum_ok = trusted.len() >= params.min_trusted;
    let quorum_tier = if !quorum_ok {
        QuorumTier::Degraded
    } else if tier1_count > 0 && tier2_count > 0 {
        QuorumTier::Full
    } else if tier1_count > 0 {
        QuorumTier::Tier1Only
    } else {
        QuorumTier::Tier2Only
    };

    let rms_log_bps = {
        let fm = final_median as f64;
        let sq_sum: f64 = trusted
            .iter()
            .map(|t| {
                let r = (t.ask_toman as f64 / fm).ln() * 10_000.0;
                r * r
            })
            .sum();
        round2((sq_sum / trusted.len() as f64).sqrt())
    };

    let min_stale_min = trusted.iter().map(|t| t.stale_minutes).min().unwrap_or(0);
    let effective_fetched_unix = now_unix.saturating_sub(min_stale_min.saturating_mul(60));

    let stats = UsdtStats {
        quorum_ok,
        quorum_tier,
        volatile,
        trusted_count: trusted.len(),
        tier1_count,
        tier2_count,
        excluded_count: excluded.len(),
        bad_bid_count: bad_bids.len(),
        delayed_count,
        min_trusted_required: params.min_trusted,
        median_toman: final_median,
        median_rial: final_median.saturating_mul(10),
        avg_toman,
        min_ask_toman: min_ask,
        max_ask_toman: max_ask,
        best_buy_toman: min_ask,
        best_buy_exchange,
        best_sell_toman,
        best_sell_exchange,
        spread_toman,
        spread_pct,
        mad_pct: round2(mad_pct),
        band_pct: round2(band_pct),
        log_dispersion_bps: rms_log_bps,
        quorum_drift,
    };

    UsdtSnapshot {
        fetched_at_unix: effective_fetched_unix,
        fetched_at_utc: format_rfc3339_utc(effective_fetched_unix),
        fetched_at_jalali: format_jalali_tehran(effective_fetched_unix),
        stats,
        trusted,
        excluded,
        bad_bids,
        validators: vec![
            s1_blocklist,
            s2_sanity,
            s3_freshness,
            s4_rescale,
            s5_frozen,
            s6_velocity,
            s7_weighted_mad,
            s8_book,
            s9_drift,
            s10_trust_arb,
        ],
        arbitrage,
    }
}

/// Scan trusted, non-delayed, non-frozen exchanges for cross-exchange arbitrage
/// where `buy.ask_toman < sell.bid_toman` and `net_bps >= min_net_bps`.
pub fn scan_arbitrage(
    trusted: &[TrustedExchange],
    fee_bps: f64,
    min_net_bps: f64,
) -> Vec<ArbitrageOpportunity> {
    let eligible: Vec<&TrustedExchange> = trusted
        .iter()
        .filter(|t| {
            !t.flags.contains(&QuoteFlag::Delayed) && !t.flags.contains(&QuoteFlag::FrozenWarning)
        })
        .collect();

    let mut opps = Vec::new();
    for buy in &eligible {
        if buy.ask_toman <= 0 {
            continue;
        }
        for sell in &eligible {
            if buy.slug == sell.slug {
                continue;
            }
            let Some(sell_bid) = sell.bid_toman else {
                continue;
            };
            if sell_bid <= buy.ask_toman {
                continue;
            }
            let spread = sell_bid - buy.ask_toman;
            let gross_bps = ((sell_bid as f64) / (buy.ask_toman as f64) - 1.0) * 10_000.0;
            let net_bps = gross_bps - fee_bps;
            if net_bps >= min_net_bps {
                opps.push(ArbitrageOpportunity {
                    buy_slug: buy.slug.clone(),
                    buy_exchange: buy.name.clone(),
                    buy_ask_toman: buy.ask_toman,
                    sell_slug: sell.slug.clone(),
                    sell_exchange: sell.name.clone(),
                    sell_bid_toman: sell_bid,
                    gross_spread_toman: spread,
                    gross_bps: round2(gross_bps),
                    net_bps: round2(net_bps),
                    assumed_fee_bps: round2(fee_bps),
                });
            }
        }
    }

    opps.sort_by(|a, b| b.net_bps.total_cmp(&a.net_bps));
    opps.truncate(20);
    opps
}

/// Liquidity-weighted median + Orderbook-ONLY flash-volatility majority override.
///
/// OTC brokers (`OtcBroker`, weight 40) and Tier-2 aggregators (weight 25) can NEVER
/// outvote spot orderbooks (`Orderbook`, weight 100) during fast market moves.
fn compute_post_rescale_reference(
    candidates: &[Candidate],
    previous_median_toman: Option<i64>,
) -> (i64, bool) {
    let mut weighted: Vec<(i64, u16)> = candidates
        .iter()
        .map(|c| (c.ask, c.kind.base_weight().max(1)))
        .collect();
    let weighted_median = weighted_median_i64(&mut weighted);
    let mut unweighted_asks: Vec<i64> = candidates.iter().map(|c| c.ask).collect();
    let unweighted_median = median_i64(&mut unweighted_asks);

    // Restrict flash-volatility voting strictly to Orderbook Tier-1 connectors!
    let mut ob_asks: Vec<i64> = candidates
        .iter()
        .filter(|c| c.quote.tier == SourceTier::Tier1Direct && c.kind == ExchangeKind::Orderbook)
        .map(|c| c.ask)
        .collect();

    if ob_asks.len() >= 2
        && let Some(prev) = previous_median_toman
        && prev > 0
    {
        let prev_f = prev as f64;
        let ob_median = median_i64(&mut ob_asks);
        let up_count = ob_asks
            .iter()
            .filter(|&&p| {
                let rel = (p as f64 - prev_f) / prev_f;
                rel > 0.03 && rel <= 0.40
            })
            .count();
        let down_count = ob_asks
            .iter()
            .filter(|&&p| {
                let rel = (p as f64 - prev_f) / prev_f;
                (-0.40..-0.03).contains(&rel)
            })
            .count();
        let aligned = up_count.max(down_count);
        let quorum_met = if ob_asks.len() == 2 {
            aligned == 2
        } else {
            aligned * 2 > ob_asks.len()
        };
        let ob_vs_unweighted_pct = if unweighted_median > 0 {
            ((ob_median as f64 - unweighted_median as f64) / (unweighted_median as f64)).abs()
        } else {
            0.0
        };
        if quorum_met && ob_vs_unweighted_pct > 0.025 {
            return (ob_median, true);
        }
    }

    (weighted_median, false)
}

fn maybe_rescale_unit(price: i64, reference: i64) -> Option<i64> {
    if price <= 0 || reference <= 0 {
        return None;
    }
    let ratio = price as f64 / reference as f64;
    if (5.0..=20.0).contains(&ratio) {
        Some(div10_half_up(price))
    } else if (0.05..=0.20).contains(&ratio) {
        price.checked_mul(10)
    } else {
        None
    }
}

fn empty_usdt_snapshot(
    now_unix: i64,
    params: &QualityParams,
    excluded: Vec<ExcludedExchange>,
    bad_bids: Vec<BadBidExchange>,
    validators: Vec<ValidatorStageStats>,
) -> UsdtSnapshot {
    UsdtSnapshot {
        fetched_at_unix: now_unix,
        fetched_at_utc: format_rfc3339_utc(now_unix),
        fetched_at_jalali: format_jalali_tehran(now_unix),
        stats: UsdtStats {
            quorum_ok: false,
            quorum_tier: QuorumTier::Degraded,
            volatile: false,
            trusted_count: 0,
            tier1_count: 0,
            tier2_count: 0,
            excluded_count: excluded.len(),
            bad_bid_count: bad_bids.len(),
            delayed_count: 0,
            min_trusted_required: params.min_trusted,
            median_toman: 0,
            median_rial: 0,
            avg_toman: 0,
            min_ask_toman: 0,
            max_ask_toman: 0,
            best_buy_toman: 0,
            best_buy_exchange: String::new(),
            best_sell_toman: None,
            best_sell_exchange: None,
            spread_toman: None,
            spread_pct: None,
            mad_pct: 0.0,
            band_pct: params.dev_tolerance_pct,
            log_dispersion_bps: 0.0,
            quorum_drift: false,
        },
        trusted: Vec::new(),
        excluded,
        bad_bids,
        validators,
        arbitrage: Vec::new(),
    }
}

/// Exact integer median (lower-upper average on even length) in O(N log N).
pub fn median_i64(values: &mut [i64]) -> i64 {
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        i64::midpoint(values[mid - 1], values[mid])
    }
}

/// Exact liquidity-weighted median over `(price, weight)` pairs in O(N log N).
pub fn weighted_median_i64(pairs: &mut [(i64, u16)]) -> i64 {
    if pairs.is_empty() {
        return 0;
    }
    pairs.sort_unstable_by_key(|(price, _)| *price);
    let total_weight: u64 = pairs.iter().map(|(_, w)| u64::from((*w).max(1))).sum();
    let half = total_weight / 2;
    let mut acc = 0u64;
    for (idx, &(price, w)) in pairs.iter().enumerate() {
        acc += u64::from(w.max(1));
        if acc > half {
            return price;
        }
        if acc == half && total_weight.is_multiple_of(2) {
            if let Some(&(next_price, _)) = pairs.get(idx + 1) {
                return i64::midpoint(price, next_price);
            }
            return price;
        }
    }
    pairs.last().map_or(0, |(p, _)| *p)
}

/// Floating-point median in O(N log N) ignoring NaN ordering panics.
pub fn median_f64(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        f64::midpoint(values[mid - 1], values[mid])
    }
}

fn round2(v: f64) -> f64 {
    if v.is_finite() {
        (v * 100.0).round() / 100.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::SourceId;

    fn mk_quote(
        slug: &str,
        source: SourceId,
        tier: SourceTier,
        ask: i64,
        bid: i64,
        ts: Option<i64>,
    ) -> RawExchangeQuote {
        RawExchangeQuote {
            slug: slug.to_owned(),
            name: slug.to_owned(),
            source,
            tier,
            ask_toman: ask,
            bid_toman: bid,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: ts,
            url: String::new(),
        }
    }

    #[test]
    fn stale_majority_cannot_hijack_median_or_mad() {
        let now = 1_796_760_000i64;
        let old = now - (10 * 3600);
        let mut quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now - 10),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                299_000,
                298_800,
                Some(now - 10),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                298_500,
                298_200,
                Some(now - 10),
            ),
        ];
        for i in 0..10 {
            quotes.push(mk_quote(
                &format!("stale_{i}"),
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                250_000,
                249_000,
                Some(old),
            ));
        }

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert!(snap.stats.quorum_ok);
        assert_eq!(snap.stats.trusted_count, 3);
        assert_eq!(snap.stats.excluded_count, 10);
        assert_eq!(snap.stats.median_toman, 298_500);
        assert_eq!(snap.stats.quorum_tier, QuorumTier::Tier1Only);
        assert_eq!(snap.validators.len(), 10);
    }

    #[test]
    fn ten_x_unit_error_is_rescaled_and_flagged() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                299_000,
                298_800,
                Some(now),
            ),
            mk_quote(
                "ompfinex",
                SourceId::Ompfinex,
                SourceTier::Tier1Direct,
                2_985_000,
                2_982_000,
                Some(now),
            ),
        ];

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 3);
        let omp = snap.trusted.iter().find(|t| t.slug == "ompfinex");
        assert!(omp.is_some());
        if let Some(o) = omp {
            assert_eq!(o.ask_toman, 298_500);
            assert!(o.flags.contains(&QuoteFlag::UnitRescaledAsk));
            assert!(o.flags.contains(&QuoteFlag::UnitRescaledBid));
        }
    }

    #[test]
    fn single_10x_tier1_glitch_cannot_multiply_healthy_market_10x() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                2_985_000,
                2_980_000,
                Some(now),
            ),
            mk_quote(
                "tgju_a",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                298_200,
                297_900,
                Some(now - 30),
            ),
            mk_quote(
                "tgju_b",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                298_400,
                298_000,
                Some(now - 30),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, Some(298_000));
        assert!(snap.stats.quorum_ok);
        assert_eq!(snap.stats.median_toman, 298_300);
        assert!(!snap.stats.volatile);
    }

    #[test]
    fn future_skew_timestamp_is_clamped_and_tier2_cannot_evict_tier1() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now),
            ),
            mk_quote(
                "nobitex",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                250_000,
                249_000,
                Some(now + 7200),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                298_500,
                298_200,
                Some(now),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                298_300,
                298_000,
                Some(now),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        let nob = snap.trusted.iter().find(|t| t.slug == "nobitex");
        assert!(nob.is_some());
        if let Some(n) = nob {
            assert_eq!(n.source, SourceId::Nobitex);
            assert_eq!(n.ask_toman, 298_000);
        }
    }

    #[test]
    fn missing_tier2_timestamp_is_rejected_as_stale() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                298_500,
                298_200,
                Some(now),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                298_300,
                298_000,
                Some(now),
            ),
            mk_quote(
                "mystery_ex",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                298_100,
                297_900,
                None,
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 3);
        assert!(
            snap.excluded
                .iter()
                .any(|e| e.slug == "mysteryex" && e.reason == ExclusionReason::Stale)
        );
    }

    #[test]
    fn flash_volatility_prefers_fresh_tier1_over_lagging_tier2() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                315_000,
                314_500,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                315_500,
                315_000,
                Some(now),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                315_200,
                314_800,
                Some(now),
            ),
            mk_quote(
                "tgju_a",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                300_000,
                299_500,
                Some(now - 600),
            ),
            mk_quote(
                "tgju_b",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                300_200,
                299_700,
                Some(now - 600),
            ),
            mk_quote(
                "tgju_c",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                300_100,
                299_600,
                Some(now - 600),
            ),
            mk_quote(
                "tgju_d",
                SourceId::TgjuUsdt,
                SourceTier::Tier2Aggregator,
                299_900,
                299_400,
                Some(now - 600),
            ),
        ];

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, Some(300_000));
        assert!(snap.stats.volatile);
        assert_eq!(snap.stats.median_toman, 315_200);
        assert_eq!(snap.stats.trusted_count, 3);
    }

    #[test]
    fn bad_bid_is_dropped_while_keeping_valid_ask() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                310_000,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                298_200,
                298_000,
                Some(now),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                298_100,
                297_900,
                Some(now),
            ),
        ];

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 3);
        assert_eq!(snap.stats.bad_bid_count, 1);
        let nob = snap.trusted.iter().find(|t| t.slug == "nobitex");
        assert!(nob.is_some());
        if let Some(n) = nob {
            assert_eq!(n.ask_toman, 298_000);
            assert_eq!(n.bid_toman, None);
            assert!(n.flags.contains(&QuoteFlag::BadBidDropped));
        }
    }

    #[test]
    fn frozen_quote_validator_excludes_stuck_connector_when_peers_move() {
        let mut memory = QualityMemory::new();
        let params = QualityParams {
            max_frozen_polls: 3,
            ..QualityParams::default()
        };
        let base = 1_796_760_000i64;

        // Tick 0: all 4 agree at 300,000
        let q0 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(base),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(base),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(base),
            ),
            mk_quote(
                "tabdeal",
                SourceId::Tabdeal,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(base),
            ),
        ];
        let _ = evaluate_usdt_quotes_with_memory(q0, &params, base, None, &mut memory);

        // Ticks 1..=3: peers move up +1% (+100 bps) to 303,000 while tabdeal stays frozen at 300,000
        let mut last = None;
        for step in 1..=3i64 {
            let ts = base + step * 90;
            let q = vec![
                mk_quote(
                    "nobitex",
                    SourceId::Nobitex,
                    SourceTier::Tier1Direct,
                    303_000,
                    302_800,
                    Some(ts),
                ),
                mk_quote(
                    "wallex",
                    SourceId::Wallex,
                    SourceTier::Tier1Direct,
                    303_100,
                    302_900,
                    Some(ts),
                ),
                mk_quote(
                    "bitpin",
                    SourceId::Bitpin,
                    SourceTier::Tier1Direct,
                    302_900,
                    302_700,
                    Some(ts),
                ),
                mk_quote(
                    "tabdeal",
                    SourceId::Tabdeal,
                    SourceTier::Tier1Direct,
                    300_000,
                    299_800,
                    Some(ts),
                ),
            ];
            last = Some(evaluate_usdt_quotes_with_memory(
                q,
                &params,
                ts,
                Some(300_000),
                &mut memory,
            ));
        }

        if let Some(snap) = last {
            assert!(
                snap.excluded
                    .iter()
                    .any(|e| e.slug == "tabdeal" && e.reason == ExclusionReason::FrozenQuote),
                "expected tabdeal to be excluded as FROZEN_QUOTE"
            );
            assert_eq!(snap.stats.trusted_count, 3);
        }
    }

    #[test]
    fn tick_velocity_validator_excludes_unilateral_glitch_spike() {
        let mut memory = QualityMemory::new();
        let params = QualityParams::default();
        let t0 = 1_796_760_000i64;

        let q0 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "exir",
                SourceId::Exir,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
        ];
        let _ = evaluate_usdt_quotes_with_memory(q0, &params, t0, None, &mut memory);

        // 20s later: ONLY exir spikes +4.5% (+440 bps > 300 bps) while peers stay at 300,000
        let t1 = t0 + 20;
        let q1 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t1),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_050,
                299_850,
                Some(t1),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                299_950,
                299_750,
                Some(t1),
            ),
            mk_quote(
                "exir",
                SourceId::Exir,
                SourceTier::Tier1Direct,
                313_500,
                313_000,
                Some(t1),
            ),
        ];
        let snap = evaluate_usdt_quotes_with_memory(q1, &params, t1, Some(300_000), &mut memory);
        assert!(
            snap.excluded
                .iter()
                .any(|e| e.slug == "exir" && e.reason == ExclusionReason::VelocitySpike),
            "expected unilateral spike to be excluded as VELOCITY_SPIKE"
        );
        assert_eq!(snap.stats.trusted_count, 3);
    }

    #[test]
    fn otc_majority_cannot_outvote_orderbooks_or_hijack_median() {
        let now = 1_796_760_000i64;
        // 3 Orderbooks (weight 300) at 298,000 vs 4 OTC brokers (weight 160) with +1.5% markup at 302,500
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                298_000,
                297_800,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                298_100,
                297_900,
                Some(now),
            ),
            mk_quote(
                "tabdeal",
                SourceId::Tabdeal,
                SourceTier::Tier1Direct,
                298_050,
                297_950,
                Some(now),
            ),
            mk_quote(
                "tetherland",
                SourceId::Tetherland,
                SourceTier::Tier1Direct,
                302_500,
                300_000,
                Some(now),
            ),
            mk_quote(
                "abantether",
                SourceId::Abantether,
                SourceTier::Tier1Direct,
                302_600,
                300_100,
                Some(now),
            ),
            mk_quote(
                "okex",
                SourceId::Okex,
                SourceTier::Tier1Direct,
                302_400,
                300_200,
                Some(now),
            ),
            mk_quote(
                "sarmayex",
                SourceId::Sarmayex,
                SourceTier::Tier1Direct,
                302_700,
                300_300,
                Some(now),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, Some(298_000));
        // Unweighted median would have been 302,400 (OTC wins 4 vs 3!); weighted median keeps Orderbook consensus 298,100!
        assert!(snap.stats.median_toman <= 298_100);
    }

    #[test]
    fn book_integrity_drops_phantom_bid_and_arbitrage_computes_net_bps() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            // Buy cheap on tabdeal at 296,000 ask, sell high on wallex at 298,500 bid (~84.46 gross bps -> ~49.46 net bps at 35 bps fee)
            mk_quote(
                "tabdeal",
                SourceId::Tabdeal,
                SourceTier::Tier1Direct,
                296_000,
                295_900,
                Some(now),
            ),
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                297_800,
                297_600,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                298_700,
                298_500,
                Some(now),
            ),
            // Phantom bid on bitpin: valid ask 297_900, but bid 285_000 (>4% below peer bids!)
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                297_900,
                285_000,
                Some(now),
            ),
        ];

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        let bp = snap.trusted.iter().find(|t| t.slug == "bitpin");
        assert!(bp.is_some());
        if let Some(b) = bp {
            assert_eq!(b.bid_toman, None);
            assert!(b.flags.contains(&QuoteFlag::PhantomBidDropped));
        }

        assert!(
            !snap.arbitrage.is_empty(),
            "expected net-positive arbitrage opportunity"
        );
        assert_eq!(snap.arbitrage[0].buy_slug, "tabdeal");
        assert_eq!(snap.arbitrage[0].sell_slug, "wallex");
        assert!(snap.arbitrage[0].net_bps > 45.0);
    }

    #[test]
    fn dedup_prefers_fresh_tier1_over_newer_tier2_scrape() {
        let now = 1_796_760_000i64;
        for tgju_ts in [now, now + 60] {
            let quotes = vec![
                mk_quote(
                    "nobitex",
                    SourceId::Nobitex,
                    SourceTier::Tier1Direct,
                    298_000,
                    297_800,
                    Some(now - 10),
                ),
                mk_quote(
                    "nobitex",
                    SourceId::TgjuUsdt,
                    SourceTier::Tier2Aggregator,
                    295_000,
                    294_000,
                    Some(tgju_ts),
                ),
                mk_quote(
                    "wallex",
                    SourceId::Wallex,
                    SourceTier::Tier1Direct,
                    298_200,
                    298_000,
                    Some(now - 5),
                ),
                mk_quote(
                    "bitpin",
                    SourceId::Bitpin,
                    SourceTier::Tier1Direct,
                    298_100,
                    297_900,
                    Some(now - 5),
                ),
            ];
            let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
            let nob = snap.trusted.iter().find(|t| t.slug == "nobitex");
            assert!(nob.is_some());
            if let Some(n) = nob {
                assert_eq!(n.source, SourceId::Nobitex);
                assert_eq!(n.ask_toman, 298_000);
            }
        }
    }

    #[test]
    fn unpolled_cached_slower_source_not_falsely_excluded_as_frozen_or_velocity_spike() {
        let mut memory = QualityMemory::new();
        let params = QualityParams {
            max_frozen_polls: 3,
            max_velocity_bps: 300.0,
            ..QualityParams::default()
        };
        let t0 = 1_796_760_000i64;

        // Initial poll at t0: all 4 sources freshly updated at 300,000.
        let initial = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "sarmayex",
                SourceId::Sarmayex,
                SourceTier::Tier1Direct,
                300_000,
                299_500,
                Some(t0),
            ),
        ];
        let _ = evaluate_usdt_quotes_with_memory_and_updates(
            initial,
            &params,
            t0,
            None,
            &mut memory,
            Some(&[
                SourceId::Nobitex,
                SourceId::Wallex,
                SourceId::Bitpin,
                SourceId::Sarmayex,
            ]),
        );

        // 5 fast peer ticks (every 20s up to t0 + 100s) where orderbooks gradually climb +3.4%
        // while slower sarmayex is carried over from cache (NOT in updated_sources).
        let fast_only = [SourceId::Nobitex, SourceId::Wallex, SourceId::Bitpin];
        let mut prev_med = 300_000i64;
        for step in 1..=5i64 {
            let ts = t0 + step * 20;
            let peer_price = 300_000 + step * 2_000;
            let q = vec![
                mk_quote(
                    "nobitex",
                    SourceId::Nobitex,
                    SourceTier::Tier1Direct,
                    peer_price,
                    peer_price - 200,
                    Some(ts),
                ),
                mk_quote(
                    "wallex",
                    SourceId::Wallex,
                    SourceTier::Tier1Direct,
                    peer_price + 100,
                    peer_price - 100,
                    Some(ts),
                ),
                mk_quote(
                    "bitpin",
                    SourceId::Bitpin,
                    SourceTier::Tier1Direct,
                    peer_price - 100,
                    peer_price - 300,
                    Some(ts),
                ),
                mk_quote(
                    "sarmayex",
                    SourceId::Sarmayex,
                    SourceTier::Tier1Direct,
                    300_000,
                    299_500,
                    Some(t0),
                ),
            ];
            let snap = evaluate_usdt_quotes_with_memory_and_updates(
                q,
                &params,
                ts,
                Some(prev_med),
                &mut memory,
                Some(&fast_only),
            );
            assert!(
                !snap
                    .excluded
                    .iter()
                    .any(|e| e.slug == "sarmayex" && e.reason == ExclusionReason::FrozenQuote),
                "unpolled cached sarmayex must NOT be excluded as FROZEN_QUOTE on step {step}"
            );
            prev_med = snap.stats.median_toman;
        }

        // At t0 + 120s, sarmayex is finally re-polled and catches up +3.4% (+334 bps > 300 bps)
        // over the 120s interval since its real previous observation at t0.
        let t_catchup = t0 + 120;
        let q_catchup = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                310_200,
                310_000,
                Some(t_catchup),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                310_300,
                310_100,
                Some(t_catchup),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                310_100,
                309_900,
                Some(t_catchup),
            ),
            mk_quote(
                "sarmayex",
                SourceId::Sarmayex,
                SourceTier::Tier1Direct,
                310_200,
                309_700,
                Some(t_catchup),
            ),
        ];
        let snap = evaluate_usdt_quotes_with_memory_and_updates(
            q_catchup,
            &params,
            t_catchup,
            Some(prev_med),
            &mut memory,
            Some(&[
                SourceId::Nobitex,
                SourceId::Wallex,
                SourceId::Bitpin,
                SourceId::Sarmayex,
            ]),
        );
        assert!(
            !snap
                .excluded
                .iter()
                .any(|e| e.slug == "sarmayex" && e.reason == ExclusionReason::VelocitySpike),
            "120s catch-up on slower source must NOT trigger false VELOCITY_SPIKE"
        );
        assert!(snap.trusted.iter().any(|t| t.slug == "sarmayex"));
    }

    #[test]
    fn wide_spread_corrupted_bid_cannot_poison_peer_bid_median() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_500,
                Some(now),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                100_000,
                Some(now),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                0,
                Some(now),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.best_sell_toman, Some(299_500));
        let nob = snap.trusted.iter().find(|t| t.slug == "nobitex");
        assert!(nob.is_some());
        if let Some(n) = nob {
            assert_eq!(n.bid_toman, Some(299_500));
            assert!(!n.flags.contains(&QuoteFlag::PhantomBidDropped));
        }
        let wal = snap.trusted.iter().find(|t| t.slug == "wallex");
        assert!(wal.is_some());
        if let Some(w) = wal {
            assert_eq!(w.bid_toman, None);
            assert!(w.flags.contains(&QuoteFlag::BadBidDropped));
        }
    }

    #[test]
    fn velocity_rejected_cached_quote_stays_excluded_until_repolled_or_window_expires() {
        let mut memory = QualityMemory::new();
        let params = QualityParams::default();
        let t0 = 1_796_760_000i64;

        let q0 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "exir",
                SourceId::Exir,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
        ];
        let _ = evaluate_usdt_quotes_with_memory_and_updates(
            q0,
            &params,
            t0,
            None,
            &mut memory,
            Some(&[
                SourceId::Nobitex,
                SourceId::Wallex,
                SourceId::Bitpin,
                SourceId::Exir,
            ]),
        );

        // At t0 + 20: Exir spikes +3.5% (+344 bps > 300 bps) -> rejected as VelocitySpike.
        let t1 = t0 + 20;
        let spiked_exir = mk_quote(
            "exir",
            SourceId::Exir,
            SourceTier::Tier1Direct,
            310_500,
            310_000,
            Some(t1),
        );
        let q1 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t1),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_050,
                299_850,
                Some(t1),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                299_950,
                299_750,
                Some(t1),
            ),
            spiked_exir.clone(),
        ];
        let snap1 = evaluate_usdt_quotes_with_memory_and_updates(
            q1,
            &params,
            t1,
            Some(300_000),
            &mut memory,
            Some(&[
                SourceId::Nobitex,
                SourceId::Wallex,
                SourceId::Bitpin,
                SourceId::Exir,
            ]),
        );
        assert!(
            snap1
                .excluded
                .iter()
                .any(|e| e.slug == "exir" && e.reason == ExclusionReason::VelocitySpike)
        );
        let trust_after_reject = memory.by_slug.get("exir").map(|e| e.ewma_trust);

        // At t0 + 35: cached recompute (`updated_sources = Some(&[])`) carrying the same spiked quote.
        // MUST NOT readmit the rejected spike and MUST NOT re-penalize EWMA trust.
        let t2 = t0 + 35;
        let q2 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t1),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_050,
                299_850,
                Some(t1),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                299_950,
                299_750,
                Some(t1),
            ),
            spiked_exir,
        ];
        let snap2 = evaluate_usdt_quotes_with_memory_and_updates(
            q2,
            &params,
            t2,
            Some(300_000),
            &mut memory,
            Some(&[]),
        );
        assert!(
            snap2
                .excluded
                .iter()
                .any(|e| e.slug == "exir" && e.reason == ExclusionReason::VelocitySpike),
            "cached spiked quote must remain excluded during 60s velocity window"
        );
        assert!(!snap2.trusted.iter().any(|t| t.slug == "exir"));
        assert_eq!(
            memory.by_slug.get("exir").map(|e| e.ewma_trust),
            trust_after_reject
        );

        // Once Exir is freshly polled back at normal price, rejection state clears and it is admitted.
        let t3 = t0 + 45;
        let q3 = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t3),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_050,
                299_850,
                Some(t3),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                299_950,
                299_750,
                Some(t3),
            ),
            mk_quote(
                "exir",
                SourceId::Exir,
                SourceTier::Tier1Direct,
                300_100,
                299_900,
                Some(t3),
            ),
        ];
        let snap3 = evaluate_usdt_quotes_with_memory_and_updates(
            q3,
            &params,
            t3,
            Some(300_000),
            &mut memory,
            Some(&[SourceId::Exir]),
        );
        assert!(snap3.trusted.iter().any(|t| t.slug == "exir"));
    }

    #[test]
    fn ewma_trust_initializes_once_and_stays_constant_across_cached_ticks() {
        let mut memory = QualityMemory::new();
        let params = QualityParams::default();
        let t0 = 1_796_760_000i64;

        let base_quotes = vec![
            mk_quote(
                "nobitex",
                SourceId::Nobitex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "wallex",
                SourceId::Wallex,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "bitpin",
                SourceId::Bitpin,
                SourceTier::Tier1Direct,
                300_000,
                299_800,
                Some(t0),
            ),
            mk_quote(
                "sarmayex",
                SourceId::Sarmayex,
                SourceTier::Tier1Direct,
                300_000,
                299_500,
                Some(t0),
            ),
        ];

        // First evaluation initializes sarmayex trust once (mem.len == 1).
        let snap0 = evaluate_usdt_quotes_with_memory_and_updates(
            base_quotes.clone(),
            &params,
            t0,
            None,
            &mut memory,
            Some(&[
                SourceId::Nobitex,
                SourceId::Wallex,
                SourceId::Bitpin,
                SourceId::Sarmayex,
            ]),
        );
        let initial_trust = snap0
            .trusted
            .iter()
            .find(|t| t.slug == "sarmayex")
            .map(|t| t.trust_score);
        assert!(initial_trust.is_some());

        // Subsequent cached ticks (sarmayex NOT in updated_sources, mem.len still 1) MUST NOT drift EWMA.
        for step in 1..=5i64 {
            let snap = evaluate_usdt_quotes_with_memory_and_updates(
                base_quotes.clone(),
                &params,
                t0 + step * 15,
                Some(300_000),
                &mut memory,
                Some(&[SourceId::Nobitex, SourceId::Wallex, SourceId::Bitpin]),
            );
            let cur_trust = snap
                .trusted
                .iter()
                .find(|t| t.slug == "sarmayex")
                .map(|t| t.trust_score);
            assert_eq!(
                cur_trust, initial_trust,
                "cached tick {step} must not mutate initialized EWMA trust"
            );
        }
    }
}
