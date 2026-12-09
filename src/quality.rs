//! Hardened multi-stage statistical data-quality engine for Iranian USDT quotes.
//!
//! Fixes every audited bug in `tetherify/lib/quality.js`:
//! 1. **Pre-filter staleness & blocklist BEFORE median/MAD:** prevents a stale majority
//!    (e.g., 53/55 stale TGJU rows) from hijacking the reference median.
//! 2. **Future timestamp clamping:** `min(quoted_at, now + max_future_skew)` prevents a
//!    single misconfigured exchange clock from marking all healthy exchanges `STALE`.
//! 3. **Independent 10x / 0.1x unit-error rescaling** on `ask` and `bid`.
//! 4. **Bounded adaptive MAD band + symmetric log-return diagnostics:**
//!    `band_pct = clamp(mad_multiplier * mad_pct, dev_tolerance_pct, max_band_pct)`
//!    plus Modified Z-Score (`0.67448975 * (P_i - M) / MAD`) and `ln(P_i / M)` in bps.
//! 5. **Flash-volatility quorum guard:** when fresh Tier-1 direct exchanges agree on a
//!    sharp move (`> 3%`) while slower aggregators lag, prefer Tier-1 fresh median instead
//!    of discarding live exchanges as outliers.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::domain::{
    BadBidExchange, ExcludedExchange, ExclusionReason, QuorumTier, QuoteFlag, RawExchangeQuote,
    SourceTier, TrustedExchange, UsdtSnapshot, UsdtStats,
};
use crate::jalali::{format_jalali_tehran, format_rfc3339_utc, normalize_exchange_slug};

/// Constant `Phi^{-1}(0.75) = 0.67448975...` scaling MAD to match normal sigma.
pub const MODIFIED_Z_SCALE: f64 = 0.674_489_750_196_081_7;

/// Runtime-tunable quality parameters with compile-time safety bounds enforced in `config.rs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
        }
    }
}

/// Deduplicate raw quotes across Tier-1 direct connectors and Tier-2 aggregators.
///
/// For any canonical exchange slug present in multiple sources:
/// - Prefer the fresher quote when timestamps differ by more than 60s.
/// - On ties (or within 60s), prefer `Tier1Direct` over `Tier2Aggregator`.
pub fn deduplicate_quotes(raw_quotes: Vec<RawExchangeQuote>) -> Vec<RawExchangeQuote> {
    let mut best_by_slug: HashMap<String, RawExchangeQuote> =
        HashMap::with_capacity(raw_quotes.len());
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

        match best_by_slug.get(&slug) {
            None => {
                best_by_slug.insert(slug, q);
            }
            Some(existing) => {
                let replace = should_replace_quote(existing, &q);
                if replace {
                    best_by_slug.insert(slug, q);
                }
            }
        }
    }

    let mut out: Vec<RawExchangeQuote> = best_by_slug.into_values().collect();
    out.sort_by(|a, b| a.slug.cmp(&b.slug));
    out
}

fn should_replace_quote(existing: &RawExchangeQuote, candidate: &RawExchangeQuote) -> bool {
    if existing.ask_toman <= 0 && candidate.ask_toman > 0 {
        return true;
    }
    if candidate.ask_toman <= 0 {
        return false;
    }
    match (existing.quoted_at_unix, candidate.quoted_at_unix) {
        (Some(et), Some(ct)) => {
            if ct > et + 60 {
                true
            } else if et > ct + 60 {
                false
            } else {
                candidate.tier < existing.tier
            }
        }
        (None, Some(_)) => true,
        (_, None) => candidate.tier < existing.tier,
    }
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
}

impl CandidateView for Candidate {
    fn ask(&self) -> i64 {
        self.ask
    }
    fn tier(&self) -> SourceTier {
        self.quote.tier
    }
}

/// Run the full multi-stage hardened quality filter over raw exchange quotes.
pub fn evaluate_usdt_quotes(
    raw_quotes: Vec<RawExchangeQuote>,
    params: &QualityParams,
    now_unix: i64,
    previous_median_toman: Option<i64>,
) -> UsdtSnapshot {
    let deduped = deduplicate_quotes(raw_quotes);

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

    let max_future_secs = params.max_future_skew_minutes * 60;
    let max_stale_secs = params.max_stale_minutes * 60;

    let mut excluded: Vec<ExcludedExchange> = Vec::new();
    let mut bad_bids: Vec<BadBidExchange> = Vec::new();

    // Stage 1-3: Blocklist, NO_QUOTE, Future-Skew Clamp, and STALE removal BEFORE median/MAD!
    let mut fresh_candidates: Vec<Candidate> = Vec::with_capacity(deduped.len());

    for q in deduped {
        let is_allowed = allowed_slugs.contains(&q.slug);
        if !is_allowed && blocked_slugs.contains(&q.slug) {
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

        if q.ask_toman <= 0 {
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

        let mut flags = Vec::new();
        if is_allowed {
            flags.push(QuoteFlag::Allowlisted);
        }

        // Clamp future-skewed clocks so one broken upstream cannot poison the reference clock.
        let (clamped_ts, stale_min) = match q.quoted_at_unix {
            Some(ts) => {
                let effective_ts = if ts > now_unix + max_future_secs {
                    flags.push(QuoteFlag::FutureSkewClamped);
                    now_unix
                } else {
                    ts
                };
                let age_secs = now_unix.saturating_sub(effective_ts).max(0);
                (Some(effective_ts), age_secs / 60)
            }
            None => (None, 0),
        };

        if !is_allowed && stale_min > (max_stale_secs / 60) {
            excluded.push(ExcludedExchange {
                slug: q.slug,
                name: q.name,
                source: q.source,
                raw_ask_toman: q.ask_toman,
                raw_bid_toman: q.bid_toman,
                reason: ExclusionReason::Stale,
                detail: format!(
                    "Quote is {stale_min}m old (exceeds max_stale_minutes={})",
                    params.max_stale_minutes
                ),
                stale_minutes: Some(stale_min),
                dev_pct: None,
                modified_z_score: None,
            });
            continue;
        }

        if stale_min >= params.stale_warn_minutes {
            flags.push(QuoteFlag::Delayed);
        }

        let ask = q.ask_toman;
        let bid = q.bid_toman;
        fresh_candidates.push(Candidate {
            quote: q,
            ask,
            bid,
            stale_min,
            clamped_ts,
            flags,
            allowlisted: is_allowed,
        });
    }

    if fresh_candidates.is_empty() {
        return empty_usdt_snapshot(now_unix, params, excluded, bad_bids);
    }

    // Stage 4: Compute rough reference median ONLY over fresh candidates (preferring Tier-1 if flash-move).
    let (rough_ref, volatile) = compute_reference_median(&fresh_candidates, previous_median_toman);

    // Auto-rescale 10x / 0.1x Rial-Toman unit anomalies independently for ask and bid.
    for cand in &mut fresh_candidates {
        if let Some(fixed_ask) = maybe_rescale_unit(cand.ask, rough_ref) {
            cand.ask = fixed_ask;
            cand.flags.push(QuoteFlag::UnitRescaledAsk);
        }
        if cand.bid > 0
            && let Some(fixed_bid) = maybe_rescale_unit(cand.bid, rough_ref)
        {
            cand.bid = fixed_bid;
            cand.flags.push(QuoteFlag::UnitRescaledBid);
        }
    }

    // Stage 5: Compute refined Median, MAD, and clamped adaptive band over rescaled fresh asks.
    // During flash-volatility (`volatile == true`), compute MAD strictly over fresh Tier-1 quotes
    // so lagging Tier-2 aggregators cannot inflate MAD and sneak back into the trusted set.
    let (ref_median, is_volatile) =
        compute_reference_median(&fresh_candidates, previous_median_toman);
    let volatile = volatile || is_volatile;
    let ref_f = ref_median as f64;

    let mut abs_devs: Vec<f64> = if volatile {
        fresh_candidates
            .iter()
            .filter(|c| c.quote.tier == SourceTier::Tier1Direct)
            .map(|c| (c.ask as f64 - ref_f).abs())
            .collect()
    } else {
        fresh_candidates
            .iter()
            .map(|c| (c.ask as f64 - ref_f).abs())
            .collect()
    };
    let mad_toman = median_f64(&mut abs_devs);
    let mad_pct = if ref_f > 0.0 {
        (mad_toman / ref_f) * 100.0
    } else {
        0.0
    };

    let raw_band = mad_pct * params.mad_multiplier;
    let band_pct = raw_band.clamp(params.dev_tolerance_pct, params.max_band_pct);

    // Stage 6: Outlier filtering + independent BAD_BID check + log-return & Modified Z-score.
    let mut trusted: Vec<TrustedExchange> = Vec::with_capacity(fresh_candidates.len());

    for mut cand in fresh_candidates {
        let ask_f = cand.ask as f64;
        let dev_pct = ((ask_f - ref_f) / ref_f) * 100.0;
        let log_dev_bps = if ask_f > 0.0 && ref_f > 0.0 {
            (ask_f / ref_f).ln() * 10_000.0
        } else {
            0.0
        };
        let modified_z = if mad_toman > 0.0 {
            MODIFIED_Z_SCALE * (ask_f - ref_f) / mad_toman
        } else if (ask_f - ref_f).abs() < f64::EPSILON {
            0.0
        } else {
            dev_pct
        };

        if !cand.allowlisted && dev_pct.abs() > band_pct {
            excluded.push(ExcludedExchange {
                slug: cand.quote.slug,
                name: cand.quote.name,
                source: cand.quote.source,
                raw_ask_toman: cand.quote.ask_toman,
                raw_bid_toman: cand.quote.bid_toman,
                reason: ExclusionReason::Outlier,
                detail: format!(
                    "Deviation {dev_pct:+.2}% exceeds adaptive MAD band ±{band_pct:.2}% (MAD={mad_pct:.2}%, z={modified_z:+.2})",
                ),
                stale_minutes: Some(cand.stale_min),
                dev_pct: Some(round2(dev_pct)),
                modified_z_score: Some(round2(modified_z)),
            });
            continue;
        }

        // Validate bid independently: reject negative/zero, inverted (bid > ask), or excessive spread.
        let valid_bid = if cand.bid > 0 {
            let spread_pct = ((cand.ask - cand.bid) as f64 / ask_f) * 100.0;
            if cand.bid > cand.ask || spread_pct > params.max_spread_pct || spread_pct < 0.0 {
                cand.flags.push(QuoteFlag::BadBidDropped);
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
                        format!(
                            "Spread {spread_pct:.2}% exceeds max_spread_pct={:.2}%",
                            params.max_spread_pct
                        )
                    },
                });
                None
            } else {
                Some((cand.bid, cand.ask - cand.bid, round2(spread_pct)))
            }
        } else {
            None
        };

        let (bid_toman, spread_toman, spread_pct) = match valid_bid {
            Some((b, st, sp)) => (Some(b), Some(st), Some(sp)),
            None => (None, None, None),
        };

        trusted.push(TrustedExchange {
            slug: cand.quote.slug,
            name: cand.quote.name,
            source: cand.quote.source,
            tier: cand.quote.tier,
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

    // Sort trusted ascending by ask (cheapest buy first) with deterministic slug tie-breaker.
    trusted.sort_by(|a, b| {
        a.ask_toman
            .cmp(&b.ask_toman)
            .then_with(|| a.slug.cmp(&b.slug))
    });

    // Stage 7: Aggregate final statistics strictly over trusted quotes.
    if trusted.is_empty() {
        return empty_usdt_snapshot(now_unix, params, excluded, bad_bids);
    }

    let mut trusted_asks: Vec<i64> = trusted.iter().map(|t| t.ask_toman).collect();
    let final_median = median_i64(&mut trusted_asks);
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
    } else if tier2_count == 0 {
        QuorumTier::Tier1Only
    } else {
        QuorumTier::Full
    };

    // Root-mean-square logarithmic price dispersion in basis points.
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
    };

    UsdtSnapshot {
        fetched_at_unix: now_unix,
        fetched_at_utc: format_rfc3339_utc(now_unix),
        fetched_at_jalali: format_jalali_tehran(now_unix),
        stats,
        trusted,
        excluded,
        bad_bids,
    }
}

/// Detect flash volatility where fresh Tier-1 direct exchanges move sharply (`>3%`)
/// while Tier-2 aggregators lag; return `(reference_median, is_volatile)`.
fn compute_reference_median<T>(candidates: &[T], previous_median_toman: Option<i64>) -> (i64, bool)
where
    T: CandidateView,
{
    let mut all_asks: Vec<i64> = candidates.iter().map(CandidateView::ask).collect();
    let all_median = median_i64(&mut all_asks);

    let mut t1_asks: Vec<i64> = candidates
        .iter()
        .filter(|c| c.tier() == SourceTier::Tier1Direct)
        .map(CandidateView::ask)
        .collect();

    if t1_asks.len() >= 2 {
        let t1_median = median_i64(&mut t1_asks);
        if let Some(prev) = previous_median_toman
            && prev > 0
        {
            let moved_count = t1_asks
                .iter()
                .filter(|&&p| (((p - prev) as f64) / (prev as f64)).abs() > 0.03)
                .count();
            let t1_vs_all_pct = (((t1_median - all_median) as f64) / (all_median as f64)).abs();
            // >= 40% of Tier-1 exchanges agree on a >3% jump and diverge from lagging Tier-2
            if moved_count * 10 >= t1_asks.len() * 4 && t1_vs_all_pct > 0.025 {
                return (t1_median, true);
            }
        }
    }

    (all_median, false)
}

trait CandidateView {
    fn ask(&self) -> i64;
    fn tier(&self) -> SourceTier;
}

impl CandidateView for RawExchangeQuote {
    fn ask(&self) -> i64 {
        self.ask_toman
    }
    fn tier(&self) -> SourceTier {
        self.tier
    }
}

// Local helper trait implementation via wrapper closure inside `evaluate_usdt_quotes` isn't needed;
// implement for the concrete tuple-style view by keeping `Candidate` private at module scope.
fn maybe_rescale_unit(price: i64, reference: i64) -> Option<i64> {
    if price <= 0 || reference <= 0 {
        return None;
    }
    let ratio = price as f64 / reference as f64;
    if (5.0..=20.0).contains(&ratio) {
        Some((price + 5) / 10)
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
        },
        trusted: Vec::new(),
        excluded,
        bad_bids,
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
    (v * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::SourceId;

    fn make_quote(
        slug: &str,
        source: SourceId,
        ask: i64,
        bid: i64,
        quoted_at_unix: Option<i64>,
    ) -> RawExchangeQuote {
        RawExchangeQuote {
            slug: slug.to_owned(),
            name: slug.to_owned(),
            source,
            tier: source.tier(),
            ask_toman: ask,
            bid_toman: bid,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix,
            url: format!("https://example.invalid/{slug}"),
        }
    }

    #[test]
    fn stale_majority_cannot_hijack_median_or_mad() {
        let now = 1_796_760_000i64;
        let stale_ts = now - 8 * 86_400; // 8 days stale (live TGJU collapse scenario)
        let mut quotes = Vec::new();
        for i in 0..50 {
            quotes.push(make_quote(
                &format!("stale_{i}"),
                SourceId::TgjuUsdt,
                260_000,
                259_000,
                Some(stale_ts),
            ));
        }
        // 4 fresh Tier-1 direct quotes around 298,000 Toman
        quotes.push(make_quote(
            "nobitex",
            SourceId::Nobitex,
            297_654,
            297_610,
            Some(now - 30),
        ));
        quotes.push(make_quote(
            "wallex",
            SourceId::Wallex,
            299_066,
            298_922,
            Some(now - 20),
        ));
        quotes.push(make_quote(
            "bitpin",
            SourceId::Bitpin,
            297_832,
            0,
            Some(now - 10),
        ));
        quotes.push(make_quote(
            "ompfinex",
            SourceId::Ompfinex,
            298_540,
            0,
            Some(now - 15),
        ));

        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert!(snap.stats.quorum_ok);
        assert_eq!(snap.stats.quorum_tier, QuorumTier::Tier1Only);
        assert_eq!(snap.stats.trusted_count, 4);
        assert_eq!(snap.stats.excluded_count, 50);
        assert!((297_600..=299_100).contains(&snap.stats.median_toman));
    }

    #[test]
    fn future_skew_timestamp_is_clamped_not_poisoning() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote(
                "nobitex",
                SourceId::Nobitex,
                298_000,
                297_900,
                Some(now - 60),
            ),
            make_quote("wallex", SourceId::Wallex, 298_200, 298_100, Some(now - 60)),
            make_quote(
                "bitpin",
                SourceId::Bitpin,
                298_100,
                298_000,
                Some(now + 86_400),
            ), // +24h future clock!
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert!(snap.stats.quorum_ok);
        assert_eq!(snap.stats.trusted_count, 3);
        let bp = snap.trusted.iter().find(|x| x.slug == "bitpin");
        assert!(bp.is_some());
        if let Some(b) = bp {
            assert!(b.flags.contains(&QuoteFlag::FutureSkewClamped));
            assert_eq!(b.stale_minutes, 0);
        }
    }

    #[test]
    fn ten_x_unit_error_is_rescaled_and_flagged() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 298_000, 297_800, Some(now)),
            make_quote("wallex", SourceId::Wallex, 298_500, 298_300, Some(now)),
            make_quote("bitpin", SourceId::Bitpin, 298_200, 298_000, Some(now)),
            // Accidentally reported in Rials (10x)
            make_quote(
                "ompfinex",
                SourceId::Ompfinex,
                2_984_000,
                2_982_000,
                Some(now),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 4);
        let omp = snap.trusted.iter().find(|x| x.slug == "ompfinex");
        assert!(omp.is_some());
        if let Some(o) = omp {
            assert_eq!(o.ask_toman, 298_400);
            assert_eq!(o.bid_toman, Some(298_200));
            assert!(o.flags.contains(&QuoteFlag::UnitRescaledAsk));
            assert!(o.flags.contains(&QuoteFlag::UnitRescaledBid));
        }
    }

    #[test]
    fn flash_volatility_prefers_fresh_tier1_over_lagging_tier2() {
        let now = 1_796_760_000i64;
        let prev = 290_000i64;
        let mut quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 305_000, 304_800, Some(now)),
            make_quote("wallex", SourceId::Wallex, 305_500, 305_200, Some(now)),
            make_quote("bitpin", SourceId::Bitpin, 305_200, 305_000, Some(now)),
        ];
        // 5 lagging TGJU exchanges still sitting at 290,000
        for i in 0..5 {
            quotes.push(make_quote(
                &format!("lag_{i}"),
                SourceId::TgjuUsdt,
                290_000,
                289_500,
                Some(now - 1200),
            ));
        }
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, Some(prev));
        assert!(snap.stats.volatile);
        assert!(snap.stats.quorum_ok);
        assert!((304_500..=306_000).contains(&snap.stats.median_toman));
    }

    #[test]
    fn bad_bid_is_dropped_while_keeping_valid_ask() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 298_000, 297_900, Some(now)),
            make_quote("wallex", SourceId::Wallex, 298_200, 298_100, Some(now)),
            // Corrupted bid 20% below ask
            make_quote("bitpin", SourceId::Bitpin, 298_100, 230_000, Some(now)),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 3);
        assert_eq!(snap.stats.bad_bid_count, 1);
        let bp = snap.trusted.iter().find(|x| x.slug == "bitpin");
        assert!(bp.is_some());
        if let Some(b) = bp {
            assert_eq!(b.bid_toman, None);
            assert!(b.flags.contains(&QuoteFlag::BadBidDropped));
        }
    }
}
