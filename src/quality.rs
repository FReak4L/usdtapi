//! Hardened multi-stage statistical data-quality engine for Iranian USDT quotes.
//!
//! Guarantees (v0.2.0 hardened):
//! 1. **Future-skew clamping BEFORE deduplication:** prevents a future-skewed Tier-2
//!    quote from evicting a live Tier-1 direct quote during dedup.
//! 2. **Strict symmetric dedup & missing-timestamp rejection:** unknown-age Tier-2 quotes
//!    (`quoted_at_unix: None`) are rejected as `STALE` rather than treated as 0-minute fresh.
//! 3. **Pre-filter blocklist, `NO_QUOTE`, and `STALE` BEFORE median/MAD.**
//! 4. **Safe 10x / 0.1x unit rescaling against `all_median` BEFORE flash-volatility detection:**
//!    prevents a single 10x Tier-1 unit glitch from amplifying healthy quotes 10x upward.
//! 5. **Post-rescale flash-volatility guard** requiring strict same-direction Tier-1 majority
//!    (`> 50%`, unanimous if 2) within `3% < |move| <= 40%`.
//! 6. **Bounded adaptive MAD band + symmetric log-return (`bps`) + Modified Z-Score**
//!    with sanitized clamp bounds and exact `QuorumTier` classification.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::domain::{
    BadBidExchange, ExcludedExchange, ExclusionReason, QuorumTier, QuoteFlag, RawExchangeQuote,
    SourceTier, TrustedExchange, UsdtSnapshot, UsdtStats, div10_half_up,
};
use crate::jalali::{format_jalali_tehran, format_rfc3339_utc, normalize_exchange_slug};

/// Constant `Phi^{-1}(0.75) = 0.67448975...` scaling MAD to match normal sigma.
pub const MODIFIED_Z_SCALE: f64 = 0.674_489_750_196_081_7;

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
    deduplicate_entries(raw_quotes, now_unix, max_future_secs)
        .into_iter()
        .map(|e| e.quote)
        .collect()
}

fn deduplicate_entries(
    raw_quotes: Vec<RawExchangeQuote>,
    now_unix: i64,
    max_future_secs: i64,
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
            Some(ts) if ts > now_unix.saturating_add(max_future_secs) => (Some(now_unix), true),
            Some(ts) => (Some(ts), false),
            None => (None, false),
        };
        let entry = DedupEntry {
            quote: q,
            clamped_ts,
            was_future_clamped,
        };

        match best_by_slug.get(&slug) {
            None => {
                best_by_slug.insert(slug, entry);
            }
            Some(existing) => {
                if should_replace_entry(existing, &entry) {
                    best_by_slug.insert(slug, entry);
                }
            }
        }
    }

    let mut out: Vec<DedupEntry> = best_by_slug.into_values().collect();
    out.sort_by(|a, b| a.quote.slug.cmp(&b.quote.slug));
    out
}

/// Strict symmetric preference order between two quotes for the same canonical exchange slug:
/// 1. Positive ask beats non-positive ask.
/// 2. If both have clamped timestamps differing by `> 60s`, the fresher quote wins (unless the
///    challenger was future-clamped and loses tier priority).
/// 3. Otherwise `Tier1Direct` strictly beats `Tier2Aggregator`.
/// 4. If tiers match, `Some(ts)` beats `None`.
fn should_replace_entry(existing: &DedupEntry, candidate: &DedupEntry) -> bool {
    let e_pos = existing.quote.ask_toman > 0;
    let c_pos = candidate.quote.ask_toman > 0;
    if !e_pos && c_pos {
        return true;
    }
    if !c_pos {
        return false;
    }

    // Never allow a future-clamped Tier-2 aggregator quote to evict a Tier-1 direct quote.
    if candidate.was_future_clamped && candidate.quote.tier > existing.quote.tier {
        return false;
    }
    if existing.was_future_clamped && candidate.quote.tier < existing.quote.tier {
        return true;
    }

    match (existing.clamped_ts, candidate.clamped_ts) {
        (Some(et), Some(ct)) => {
            if ct > et + 60 {
                true
            } else if et > ct + 60 {
                false
            } else {
                candidate.quote.tier < existing.quote.tier
            }
        }
        (None, Some(_)) => candidate.quote.tier <= existing.quote.tier,
        (_, None) => candidate.quote.tier < existing.quote.tier,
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

/// Run the full multi-stage hardened quality filter over raw exchange quotes.
pub fn evaluate_usdt_quotes(
    raw_quotes: Vec<RawExchangeQuote>,
    params: &QualityParams,
    now_unix: i64,
    previous_median_toman: Option<i64>,
) -> UsdtSnapshot {
    let max_future_secs = params.max_future_skew_minutes.clamp(1, 120) * 60;
    let max_stale_min = params.max_stale_minutes.clamp(1, 4320);
    let warn_stale_min = params.stale_warn_minutes.clamp(1, max_stale_min);

    let deduped = deduplicate_entries(raw_quotes, now_unix, max_future_secs);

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

    let mut excluded: Vec<ExcludedExchange> = Vec::new();
    let mut bad_bids: Vec<BadBidExchange> = Vec::new();

    // Stage 1-3: Blocklist, NO_QUOTE, Future-Skew Clamp, and STALE removal BEFORE median/MAD!
    let mut fresh_candidates: Vec<Candidate> = Vec::with_capacity(deduped.len());

    for entry in deduped {
        let q = entry.quote;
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
        if entry.was_future_clamped {
            flags.push(QuoteFlag::FutureSkewClamped);
        }

        // Missing/unparseable timestamp on Tier-2 aggregator MUST NOT bypass staleness checks.
        let stale_min = if let Some(ts) = entry.clamped_ts {
            now_unix.saturating_sub(ts).max(0) / 60
        } else {
            if !is_allowed && q.tier == SourceTier::Tier2Aggregator {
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
        }

        let ask = q.ask_toman;
        let bid = q.bid_toman;
        fresh_candidates.push(Candidate {
            quote: q,
            ask,
            bid,
            stale_min,
            clamped_ts: entry.clamped_ts,
            flags,
            allowlisted: is_allowed,
        });
    }

    if fresh_candidates.is_empty() {
        return empty_usdt_snapshot(now_unix, params, excluded, bad_bids);
    }

    // Stage 4: Compute rough reference strictly from ALL fresh asks (or previous healthy median)
    // BEFORE auto-rescaling 10x / 0.1x Rial-Toman unit errors. Never run flash-volatility
    // detection before unit rescaling, or a single 10x Tier-1 glitch could amplify the market 10x.
    let mut rough_asks: Vec<i64> = fresh_candidates.iter().map(|c| c.ask).collect();
    let all_rough = median_i64(&mut rough_asks);
    let rough_ref = match previous_median_toman {
        Some(prev) if prev > 0 && fresh_candidates.len() <= 2 => prev,
        _ => all_rough,
    };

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

    // Stage 5: Post-rescale Median, flash-volatility guard, MAD, and safely clamped adaptive band.
    let (ref_median, volatile) =
        compute_post_rescale_reference(&fresh_candidates, previous_median_toman);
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

    // Guard clamp bounds against unvalidated/NaN QualityParams so clamp never panics.
    let dev_floor = if params.dev_tolerance_pct.is_finite() {
        params.dev_tolerance_pct.clamp(0.1, 25.0)
    } else {
        2.5
    };
    let max_band = if params.max_band_pct.is_finite() {
        params.max_band_pct.clamp(dev_floor, 50.0)
    } else {
        12.0_f64.max(dev_floor)
    };
    let mad_mult = if params.mad_multiplier.is_finite() {
        params.mad_multiplier.clamp(1.0, 20.0)
    } else {
        3.5
    };
    let band_pct = (mad_pct * mad_mult).clamp(dev_floor, max_band);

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

        let max_spread = if params.max_spread_pct.is_finite() {
            params.max_spread_pct.clamp(0.1, 50.0)
        } else {
            5.0
        };

        // Validate bid independently: reject inverted (bid > ask) or excessive spread.
        let valid_bid = if cand.bid > 0 {
            let spread_pct = ((cand.ask - cand.bid) as f64 / ask_f) * 100.0;
            if cand.bid > cand.ask || spread_pct > max_spread || spread_pct < 0.0 {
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
                        format!("Spread {spread_pct:.2}% exceeds max_spread_pct={max_spread:.2}%")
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

    trusted.sort_by(|a, b| {
        a.ask_toman
            .cmp(&b.ask_toman)
            .then_with(|| a.slug.cmp(&b.slug))
    });

    if trusted.is_empty() {
        return empty_usdt_snapshot(now_unix, params, excluded, bad_bids);
    }

    // Stage 7: Aggregate final statistics strictly over trusted quotes.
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
    } else if tier1_count > 0 && tier2_count > 0 {
        QuorumTier::Full
    } else if tier1_count > 0 {
        QuorumTier::Tier1Only
    } else {
        QuorumTier::Tier2Only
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

    // Derive snapshot freshness timestamp from the freshest actual trusted quote age
    // so frozen quotes naturally age into `stale` rather than stamping wall-clock `now`.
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
    };

    UsdtSnapshot {
        fetched_at_unix: effective_fetched_unix,
        fetched_at_utc: format_rfc3339_utc(effective_fetched_unix),
        fetched_at_jalali: format_jalali_tehran(effective_fetched_unix),
        stats,
        trusted,
        excluded,
        bad_bids,
    }
}

/// Detect genuine post-rescale flash volatility where a strict majority of fresh Tier-1 direct
/// exchanges move in the **same direction** by `(3%, 40%]` while Tier-2 aggregators lag.
fn compute_post_rescale_reference(
    candidates: &[Candidate],
    previous_median_toman: Option<i64>,
) -> (i64, bool) {
    let mut all_asks: Vec<i64> = candidates.iter().map(|c| c.ask).collect();
    let all_median = median_i64(&mut all_asks);

    let mut t1_asks: Vec<i64> = candidates
        .iter()
        .filter(|c| c.quote.tier == SourceTier::Tier1Direct)
        .map(|c| c.ask)
        .collect();

    if t1_asks.len() >= 2
        && let Some(prev) = previous_median_toman
        && prev > 0
    {
        let prev_f = prev as f64;
        let t1_median = median_i64(&mut t1_asks);
        let up_count = t1_asks
            .iter()
            .filter(|&&p| {
                let rel = (p as f64 - prev_f) / prev_f;
                rel > 0.03 && rel <= 0.40
            })
            .count();
        let down_count = t1_asks
            .iter()
            .filter(|&&p| {
                let rel = (p as f64 - prev_f) / prev_f;
                (-0.40..-0.03).contains(&rel)
            })
            .count();
        let aligned = up_count.max(down_count);
        // Require strict majority (>50%, and unanimous when only 2 Tier-1 exchanges exist).
        let quorum_met = if t1_asks.len() == 2 {
            aligned == 2
        } else {
            aligned * 2 > t1_asks.len()
        };
        let t1_vs_all_pct = if all_median > 0 {
            ((t1_median as f64 - all_median as f64) / (all_median as f64)).abs()
        } else {
            0.0
        };
        if quorum_met && t1_vs_all_pct > 0.025 {
            return (t1_median, true);
        }
    }

    (all_median, false)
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
        let stale_ts = now - 8 * 86_400;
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
    fn future_skew_timestamp_is_clamped_and_tier2_cannot_evict_tier1() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote(
                "nobitex",
                SourceId::Nobitex,
                298_000,
                297_900,
                Some(now - 30),
            ),
            // Future-skewed Tier-2 TGJU quote for nobitex MUST NOT evict live Tier-1 nobitex!
            make_quote(
                "nobitex",
                SourceId::TgjuUsdt,
                270_000,
                269_000,
                Some(now + 86_400),
            ),
            make_quote("wallex", SourceId::Wallex, 298_200, 298_100, Some(now - 30)),
            make_quote(
                "bitpin",
                SourceId::Bitpin,
                298_100,
                298_000,
                Some(now + 86_400),
            ),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert!(snap.stats.quorum_ok);
        assert_eq!(snap.stats.trusted_count, 3);
        let nob = snap.trusted.iter().find(|x| x.slug == "nobitex");
        assert!(nob.is_some());
        if let Some(n) = nob {
            assert_eq!(n.source, SourceId::Nobitex);
            assert_eq!(n.ask_toman, 298_000);
        }
        let bp = snap.trusted.iter().find(|x| x.slug == "bitpin");
        assert!(bp.is_some());
        if let Some(b) = bp {
            assert!(b.flags.contains(&QuoteFlag::FutureSkewClamped));
            assert_eq!(b.stale_minutes, 0);
        }
    }

    #[test]
    fn single_10x_tier1_glitch_cannot_multiply_healthy_market_10x() {
        // Regression test for CR-C3
        let now = 1_796_760_000i64;
        let prev = 300_000i64;
        let mut quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 300_000, 299_500, Some(now)),
            // 10x Rial glitch on Wallex
            make_quote("wallex", SourceId::Wallex, 3_000_000, 2_995_000, Some(now)),
        ];
        for i in 0..5 {
            quotes.push(make_quote(
                &format!("tgju_{i}"),
                SourceId::TgjuUsdt,
                300_000,
                299_500,
                Some(now),
            ));
        }
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, Some(prev));
        assert!(snap.stats.quorum_ok);
        assert!(!snap.stats.volatile);
        assert_eq!(snap.stats.median_toman, 300_000);
        assert_eq!(snap.stats.trusted_count, 7);
    }

    #[test]
    fn missing_tier2_timestamp_is_rejected_as_stale() {
        // Regression test for CR-H10
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 298_000, 297_800, Some(now)),
            make_quote("wallex", SourceId::Wallex, 298_500, 298_300, Some(now)),
            make_quote("bitpin", SourceId::Bitpin, 298_200, 298_000, Some(now)),
            make_quote("mystery_tgju", SourceId::TgjuUsdt, 250_000, 0, None),
        ];
        let snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        assert_eq!(snap.stats.trusted_count, 3);
        assert_eq!(snap.stats.excluded_count, 1);
        assert_eq!(snap.excluded[0].reason, ExclusionReason::Stale);
    }

    #[test]
    fn ten_x_unit_error_is_rescaled_and_flagged() {
        let now = 1_796_760_000i64;
        let quotes = vec![
            make_quote("nobitex", SourceId::Nobitex, 298_000, 297_800, Some(now)),
            make_quote("wallex", SourceId::Wallex, 298_500, 298_300, Some(now)),
            make_quote("bitpin", SourceId::Bitpin, 298_200, 298_000, Some(now)),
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
