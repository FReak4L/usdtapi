//! Table-driven multi-asset exact currency & market conversion calculator.
//!
//! Supports `IRT` (Toman), `IRR` (Rial), `USDT`, all 41+ crypto assets, all 31+
//! TGJU gold/coin/silver/bubble assets, all 36+ TGJU fiat currencies (using exact
//! `price_micro_toman` for sub-Toman precision on `JPY`/`IQD`/`KRW`), and any
//! custom runtime watchlist assets.

use serde::{Deserialize, Serialize};

use crate::catalog::{builtin_requires_usdt, resolve_builtin_symbol};
use crate::domain::{MarketSnapshot, UsdtStats};

/// Which USDT/IRT metric to anchor conversions against.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversionMetric {
    #[default]
    Median,
    BestBuy,
    BestSell,
    Avg,
}

impl ConversionMetric {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "median" => Some(Self::Median),
            "best_buy" => Some(Self::BestBuy),
            "best_sell" => Some(Self::BestSell),
            "avg" => Some(Self::Avg),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Median => "median",
            Self::BestBuy => "best_buy",
            Self::BestSell => "best_sell",
            Self::Avg => "avg",
        }
    }
}

/// Errors returned by [`convert_assets`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConvertError {
    #[error("amount must be finite and strictly positive")]
    InvalidAmount,
    #[error("unsupported asset symbol: {0}")]
    UnsupportedAsset(String),
    #[error("market data unavailable for asset: {0}")]
    MarketDataUnavailable(String),
}

/// Conversion result payload returned by `GET /api/v1/convert` and `POST /api/v1/convert/batch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConversionResult {
    pub amount: f64,
    pub from: String,
    pub to: String,
    pub result: f64,
    pub result_rounded_toman: Option<i64>,
    pub unit_rate: f64,
    pub usdt_metric: ConversionMetric,
    pub usdt_reference_toman: Option<i64>,
    pub snapshot_fetched_at_utc: String,
}

/// Canonicalize a built-in asset code or Persian/English alias.
pub fn canonical_asset_code(raw: &str) -> Option<&'static str> {
    resolve_builtin_symbol(raw)
}

/// Resolve either a built-in catalog asset or a dynamic runtime-watchlist asset present in `snapshot`.
fn resolve_symbol_in_snapshot(snapshot: &MarketSnapshot, raw: &str) -> Option<String> {
    if let Some(builtin) = resolve_builtin_symbol(raw) {
        return Some(builtin.to_owned());
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(c) = snapshot
        .crypto
        .iter()
        .find(|c| c.symbol.eq_ignore_ascii_case(trimmed))
    {
        return Some(c.symbol.clone());
    }
    if let Some(t) = snapshot
        .gold
        .iter()
        .chain(snapshot.fiat.iter())
        .find(|a| a.symbol.eq_ignore_ascii_case(trimmed) || a.key.eq_ignore_ascii_case(trimmed))
    {
        return Some(t.symbol.clone());
    }
    None
}

fn is_direct_toman_crypto(asset: &crate::domain::CryptoAsset) -> bool {
    asset.price_toman > 0
        && (asset.symbol.eq_ignore_ascii_case("TON")
            || (asset.price_micro_usd <= 0
                && (!asset.price_usd.is_finite() || asset.price_usd <= 0.0)))
}

fn asset_requires_usdt(snapshot: &MarketSnapshot, code: &str) -> bool {
    if let Some(c) = snapshot
        .crypto
        .iter()
        .find(|c| c.symbol.eq_ignore_ascii_case(code))
    {
        return !is_direct_toman_crypto(c);
    }
    if builtin_requires_usdt(code) {
        return true;
    }
    snapshot.gold.iter().chain(snapshot.fiat.iter()).any(|a| {
        a.symbol.eq_ignore_ascii_case(code) && a.price_toman.is_none() && a.price_usd.is_some()
    })
}

/// Convert `amount` units of `from` into `to` using the current [`MarketSnapshot`].
///
/// Pure Iranian/fiat/gold conversions (`IRT <-> IRR`, `EUR <-> IRT`, `GERAM18 <-> USD`,
/// `JPY <-> IRT`) succeed without requiring USDT. When USDT is required and
/// `metric == BestSell`, returns `MarketDataUnavailable` if no valid bid exists.
pub fn convert_assets(
    snapshot: &MarketSnapshot,
    amount: f64,
    from_raw: &str,
    to_raw: &str,
    metric: ConversionMetric,
) -> Result<ConversionResult, ConvertError> {
    if !amount.is_finite() || amount <= 0.0 || amount > 1e15 {
        return Err(ConvertError::InvalidAmount);
    }

    let from = resolve_symbol_in_snapshot(snapshot, from_raw)
        .ok_or_else(|| ConvertError::UnsupportedAsset(from_raw.to_owned()))?;
    let to = resolve_symbol_in_snapshot(snapshot, to_raw)
        .ok_or_else(|| ConvertError::UnsupportedAsset(to_raw.to_owned()))?;

    let usdt_toman = snapshot
        .usdt
        .as_ref()
        .and_then(|u| pick_usdt_toman(&u.stats, metric))
        .filter(|&v| v > 0);

    if (asset_requires_usdt(snapshot, &from) || asset_requires_usdt(snapshot, &to))
        && usdt_toman.is_none()
    {
        return Err(ConvertError::MarketDataUnavailable("USDT".to_owned()));
    }

    let from_toman = asset_unit_in_toman(snapshot, &from, usdt_toman)?;
    let to_toman = asset_unit_in_toman(snapshot, &to, usdt_toman)?;

    let unit_rate = from_toman / to_toman;
    let raw_result = amount * unit_rate;
    if !raw_result.is_finite() || !unit_rate.is_finite() {
        return Err(ConvertError::InvalidAmount);
    }
    let result = round_smart(raw_result, &to);
    let rounded_unit_rate = round_unit_rate(unit_rate, &to);

    let result_rounded_toman = if to == "IRT" {
        safe_f64_to_i64(raw_result.round())
    } else if to == "IRR" {
        safe_f64_to_i64((raw_result / 10.0).round())
    } else {
        None
    };

    Ok(ConversionResult {
        amount,
        from,
        to,
        result,
        result_rounded_toman,
        unit_rate: rounded_unit_rate,
        usdt_metric: metric,
        usdt_reference_toman: usdt_toman,
        snapshot_fetched_at_utc: snapshot.fetched_at_utc.clone(),
    })
}

fn safe_f64_to_i64(v: f64) -> Option<i64> {
    if v.is_finite() && v.abs() <= 9_007_199_254_740_992.0 {
        Some(v as i64)
    } else {
        None
    }
}

fn pick_usdt_toman(stats: &UsdtStats, metric: ConversionMetric) -> Option<i64> {
    match metric {
        ConversionMetric::Median => Some(stats.median_toman),
        ConversionMetric::BestBuy => Some(stats.best_buy_toman),
        ConversionMetric::BestSell => stats.best_sell_toman,
        ConversionMetric::Avg => Some(stats.avg_toman),
    }
}

fn asset_unit_in_toman(
    snapshot: &MarketSnapshot,
    code: &str,
    usdt_toman: Option<i64>,
) -> Result<f64, ConvertError> {
    match code {
        "IRT" => return Ok(1.0),
        "IRR" => return Ok(0.1),
        "USDT" => {
            let u =
                usdt_toman.ok_or_else(|| ConvertError::MarketDataUnavailable("USDT".to_owned()))?;
            return Ok(u as f64);
        }
        _ => {}
    }

    // 1. Check live crypto slice (direct Toman for TON, else full-precision USD * usdt_toman)
    if let Some(asset) = snapshot
        .crypto
        .iter()
        .find(|c| c.symbol.eq_ignore_ascii_case(code))
    {
        if is_direct_toman_crypto(asset) {
            return Ok(asset.price_toman as f64);
        }
        if let Some(u) = usdt_toman {
            let usd = if asset.price_usd.is_finite() && asset.price_usd > 0.0 {
                asset.price_usd
            } else if asset.price_micro_usd > 0 {
                (asset.price_micro_usd as f64) / 1_000_000.0
            } else {
                0.0
            };
            if usd > 0.0 {
                return Ok(usd * (u as f64));
            }
        }
        if asset.price_toman > 0 {
            return Ok(asset.price_toman as f64);
        }
        return Err(ConvertError::MarketDataUnavailable(code.to_owned()));
    }

    // 2. Check TGJU Gold/Coin/Silver/Bubble & Fiat slices (preferring exact price_micro_toman!)
    if let Some(asset) = snapshot
        .gold
        .iter()
        .chain(snapshot.fiat.iter())
        .find(|a| a.symbol.eq_ignore_ascii_case(code) || a.key.eq_ignore_ascii_case(code))
    {
        if let Some(micro_t) = asset.price_micro_toman.filter(|&v| v > 0) {
            return Ok((micro_t as f64) / 1_000_000.0);
        }
        if let Some(toman) = asset.price_toman.filter(|&v| v > 0) {
            return Ok(toman as f64);
        }
        if let Some(usd) = asset.price_usd.filter(|&v| v > 0.0) {
            let u =
                usdt_toman.ok_or_else(|| ConvertError::MarketDataUnavailable("USDT".to_owned()))?;
            return Ok(usd * (u as f64));
        }
    }

    Err(ConvertError::MarketDataUnavailable(code.to_owned()))
}

fn round_smart(val: f64, target_asset: &str) -> f64 {
    let factor = match target_asset {
        "IRT" | "IRR" => 100.0,
        "BTC" | "ETH" => 100_000_000.0,
        _ => 1_000_000.0,
    };
    if val.abs() > 0.0 && val.abs() < 1.0 / factor {
        val
    } else {
        (val * factor).round() / factor
    }
}

fn round_unit_rate(val: f64, target_asset: &str) -> f64 {
    let factor = match target_asset {
        "IRT" | "IRR" => 100.0,
        "BTC" | "ETH" => 100_000_000.0,
        _ => 1_000_000.0,
    };
    if val.abs() > 0.0 && val.abs() < 10.0 / factor {
        val
    } else {
        (val * factor).round() / factor
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{AssetCategory, CryptoAsset, QuorumTier, TgjuAsset, UsdtSnapshot};
    use std::sync::Arc;

    fn sample_snapshot() -> MarketSnapshot {
        let mut snap = MarketSnapshot::empty(1_796_760_000);
        snap.usdt = Some(Arc::new(UsdtSnapshot {
            fetched_at_unix: 1_796_760_000,
            fetched_at_utc: "2026-12-08T20:00:00Z".to_owned(),
            fetched_at_jalali: "1405/09/17 - 23:30".to_owned(),
            stats: UsdtStats {
                quorum_ok: true,
                quorum_tier: QuorumTier::Full,
                volatile: false,
                trusted_count: 4,
                tier1_count: 4,
                tier2_count: 0,
                excluded_count: 0,
                bad_bid_count: 0,
                delayed_count: 0,
                min_trusted_required: 3,
                median_toman: 300_000,
                median_rial: 3_000_000,
                avg_toman: 300_100,
                min_ask_toman: 299_000,
                max_ask_toman: 301_000,
                best_buy_toman: 299_000,
                best_buy_exchange: "Nobitex".to_owned(),
                best_sell_toman: Some(298_500),
                best_sell_exchange: Some("Wallex".to_owned()),
                spread_toman: Some(500),
                spread_pct: Some(0.17),
                mad_pct: 0.2,
                band_pct: 2.5,
                log_dispersion_bps: 15.0,
                quorum_drift: false,
            },
            trusted: Vec::new(),
            excluded: Vec::new(),
            bad_bids: Vec::new(),
            validators: Vec::new(),
            arbitrage: Vec::new(),
        }));
        snap.crypto = Arc::from([CryptoAsset {
            symbol: "BTC".to_owned(),
            name: "Bitcoin".to_owned(),
            name_fa: "بیت‌کوین".to_owned(),
            price_micro_usd: 50_000_000_000,
            price_usd: 50_000.0,
            price_toman: 15_000_000_000,
            price_rial: 150_000_000_000,
            change_24h_pct: 1.5,
            high_24h_usd: 51_000.0,
            low_24h_usd: 49_000.0,
        }]);
        snap.gold = Arc::from([TgjuAsset {
            key: "geram18".to_owned(),
            symbol: "GERAM18".to_owned(),
            name_en: "18K Gold Gram".to_owned(),
            name_fa: "طلای ۱۸ عیار".to_owned(),
            category: AssetCategory::Gold,
            price_toman: Some(26_000_000),
            price_micro_toman: Some(26_000_000_000_000),
            price_rial: Some(260_000_000),
            price_usd: None,
            unit_multiplier: 1,
            change_val: 0,
            change_pct: 0.0,
            updated_time: "19:00".to_owned(),
        }]);
        snap.fiat = Arc::from([TgjuAsset {
            key: "price_jpy".to_owned(),
            symbol: "JPY".to_owned(),
            name_en: "Japanese Yen".to_owned(),
            name_fa: "ین ژاپن".to_owned(),
            category: AssetCategory::Fiat,
            price_toman: Some(1_825),
            price_micro_toman: Some(1_825_090_000),
            price_rial: Some(18_251),
            price_usd: None,
            unit_multiplier: 100,
            change_val: 0,
            change_pct: 0.0,
            updated_time: "19:00".to_owned(),
        }]);
        snap
    }

    #[test]
    fn converts_usdt_to_toman_and_btc_using_metric() {
        let snap = sample_snapshot();
        let r1 = convert_assets(&snap, 100.0, "usdt", "irt", ConversionMetric::Median);
        assert!(r1.is_ok());
        if let Ok(res) = r1 {
            assert_eq!(res.result_rounded_toman, Some(30_000_000));
            assert_eq!(res.usdt_reference_toman, Some(300_000));
        }

        let r2 = convert_assets(&snap, 100.0, "usdt", "irt", ConversionMetric::BestBuy);
        assert!(r2.is_ok());
        if let Ok(res) = r2 {
            assert_eq!(res.result_rounded_toman, Some(29_900_000));
        }

        let r3 = convert_assets(&snap, 0.5, "btc", "usdt", ConversionMetric::Median);
        assert!(r3.is_ok());
        if let Ok(res) = r3 {
            assert!((res.result - 25_000.0).abs() < 1e-6);
        }

        // Exact micro-Toman precision on JPY (1000 JPY = 1,825,090 Toman, NOT 1,825,000!)
        let r4 = convert_assets(&snap, 1000.0, "jpy", "irt", ConversionMetric::Median);
        assert!(r4.is_ok());
        if let Ok(res) = r4 {
            assert_eq!(res.result_rounded_toman, Some(1_825_090));
        }
    }

    #[test]
    fn pure_fiat_pair_works_without_usdt_and_tiny_unit_rate_preserved() {
        let mut snap = sample_snapshot();
        let inv = convert_assets(&snap, 150_000_000.0, "irt", "btc", ConversionMetric::Median);
        assert!(inv.is_ok());
        if let Ok(r) = inv {
            assert!(r.unit_rate > 0.0);
        }

        snap.usdt = None;
        let pure = convert_assets(&snap, 1000.0, "irt", "irr", ConversionMetric::Median);
        assert!(pure.is_ok());
        if let Ok(r) = pure {
            assert!((r.result - 10_000.0).abs() < 1e-6);
            assert_eq!(r.usdt_reference_toman, None);
        }
    }

    #[test]
    fn rejects_invalid_amount_and_unknown_asset() {
        let snap = sample_snapshot();
        assert_eq!(
            convert_assets(&snap, -5.0, "usdt", "irt", ConversionMetric::Median),
            Err(ConvertError::InvalidAmount)
        );
        assert_eq!(
            convert_assets(&snap, 10.0, "FAKECOIN", "irt", ConversionMetric::Median),
            Err(ConvertError::UnsupportedAsset("FAKECOIN".to_owned()))
        );
    }

    #[test]
    fn ton_direct_toman_converts_without_usdt_and_is_exact_across_metrics() {
        let mut snap = sample_snapshot();
        snap.crypto = Arc::from([CryptoAsset {
            symbol: "TON".to_owned(),
            name: "Toncoin".to_owned(),
            name_fa: "تون‌کوین".to_owned(),
            price_micro_usd: 3_000_000,
            price_usd: 3.0,
            price_toman: 900_000,
            price_rial: 9_000_000,
            change_24h_pct: 0.0,
            high_24h_usd: 3.0,
            low_24h_usd: 3.0,
        }]);

        // Exact direct-Toman conversion across all USDT metrics (BestBuy/BestSell must not distort TON->IRT).
        for metric in [
            ConversionMetric::Median,
            ConversionMetric::BestBuy,
            ConversionMetric::BestSell,
            ConversionMetric::Avg,
        ] {
            let res = convert_assets(&snap, 2.0, "ton", "irt", metric);
            assert!(res.is_ok(), "metric {metric:?} failed: {res:?}");
            if let Ok(r) = res {
                assert_eq!(r.result_rounded_toman, Some(1_800_000));
                assert!((r.unit_rate - 900_000.0).abs() < 1e-6);
            }
        }

        // Works even when USDT snapshot is completely absent and price_micro_usd == 0.
        snap.usdt = None;
        snap.crypto = Arc::from([CryptoAsset {
            symbol: "TON".to_owned(),
            name: "Toncoin".to_owned(),
            name_fa: "تون‌کوین".to_owned(),
            price_micro_usd: 0,
            price_usd: 0.0,
            price_toman: 912_500,
            price_rial: 9_125_000,
            change_24h_pct: 0.0,
            high_24h_usd: 0.0,
            low_24h_usd: 0.0,
        }]);
        let no_usdt = convert_assets(&snap, 1.0, "TON", "IRT", ConversionMetric::Median);
        assert!(no_usdt.is_ok());
        if let Ok(r) = no_usdt {
            assert_eq!(r.result_rounded_toman, Some(912_500));
            assert_eq!(r.usdt_reference_toman, None);
        }
    }

    #[test]
    fn sub_cent_crypto_uses_full_precision_price_usd() {
        let mut snap = sample_snapshot();
        snap.crypto = Arc::from([
            CryptoAsset {
                symbol: "PEPE".to_owned(),
                name: "Pepe".to_owned(),
                name_fa: "پپه".to_owned(),
                price_micro_usd: 6,
                price_usd: 0.000_006_49,
                price_toman: 2,
                price_rial: 20,
                change_24h_pct: 0.0,
                high_24h_usd: 0.000_007,
                low_24h_usd: 0.000_006,
            },
            CryptoAsset {
                symbol: "MICRO".to_owned(),
                name: "Micro".to_owned(),
                name_fa: "میکرو".to_owned(),
                price_micro_usd: 0,
                price_usd: 0.000_000_49,
                price_toman: 0,
                price_rial: 0,
                change_24h_pct: 0.0,
                high_24h_usd: 0.0,
                low_24h_usd: 0.0,
            },
        ]);

        // 1,000,000 PEPE * $0.00000649 * 300,000 IRT = 1,947,000 IRT (NOT 1,800,000 from truncated micro_usd=6).
        let pepe = convert_assets(&snap, 1_000_000.0, "PEPE", "IRT", ConversionMetric::Median);
        assert!(pepe.is_ok());
        if let Ok(r) = pepe {
            assert_eq!(r.result_rounded_toman, Some(1_947_000));
        }

        // Sub-micro coin ($0.00000049, micro_usd=0) still converts cleanly via full-precision price_usd.
        let micro = convert_assets(
            &snap,
            10_000_000.0,
            "MICRO",
            "IRT",
            ConversionMetric::Median,
        );
        assert!(micro.is_ok());
        if let Ok(r) = micro {
            assert_eq!(r.result_rounded_toman, Some(1_470_000));
        }
    }
}
