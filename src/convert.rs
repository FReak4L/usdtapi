//! Multi-asset exact currency & market conversion calculator.
//!
//! Supports `IRT` (Toman), `IRR` (Rial), `USDT`, all 9 Binance Vision cryptos,
//! all 8 TGJU gold/coin assets, and all 7 TGJU fiat currencies using a selectable
//! USDT reference metric (`median | best_buy | best_sell | avg`).

use serde::{Deserialize, Serialize};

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

/// Conversion result payload returned by `GET /api/v1/convert`.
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

/// Canonicalize an asset code or Persian/English alias.
pub fn canonical_asset_code(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "IRT" | "TOMAN" | "TMN" => Some("IRT"),
        "IRR" | "RIAL" | "RLS" => Some("IRR"),
        "USDT" | "TETHER" => Some("USDT"),
        "BTC" | "BITCOIN" => Some("BTC"),
        "ETH" | "ETHEREUM" => Some("ETH"),
        "TON" | "TONCOIN" => Some("TON"),
        "SOL" | "SOLANA" => Some("SOL"),
        "DOGE" | "DOGECOIN" => Some("DOGE"),
        "TRX" | "TRON" => Some("TRX"),
        "BNB" => Some("BNB"),
        "XRP" | "RIPPLE" => Some("XRP"),
        "ADA" | "CARDANO" => Some("ADA"),
        "USD" | "DOLLAR" | "PRICE_DOLLAR_RL" => Some("USD"),
        "EUR" | "EURO" | "PRICE_EUR" => Some("EUR"),
        "AED" | "DIRHAM" | "PRICE_AED" => Some("AED"),
        "GBP" | "POUND" | "PRICE_GBP" => Some("GBP"),
        "CAD" | "PRICE_CAD" => Some("CAD"),
        "AUD" | "PRICE_AUD" => Some("AUD"),
        "TRY" | "LIRA" | "PRICE_TRY" => Some("TRY"),
        "GERAM18" | "GOLD18" | "GOLD" => Some("GERAM18"),
        "MESGHAL" => Some("MESGHAL"),
        "ONS" | "XAU" => Some("ONS"),
        "SEKEE" | "EMAMI" => Some("SEKEE"),
        "SEKEB" | "BAHAR" => Some("SEKEB"),
        "NIM" => Some("NIM"),
        "ROB" => Some("ROB"),
        "GERAMI" => Some("GERAMI"),
        _ => None,
    }
}

fn asset_requires_usdt(code: &str) -> bool {
    matches!(
        code,
        "USDT" | "BTC" | "ETH" | "TON" | "SOL" | "DOGE" | "TRX" | "BNB" | "XRP" | "ADA" | "ONS"
    )
}

/// Convert `amount` units of `from` into `to` using the current [`MarketSnapshot`].
///
/// Pure Iranian/fiat/gold conversions (`IRT <-> IRR`, `EUR <-> IRT`, `GERAM18 <-> USD`)
/// succeed without requiring USDT. When USDT is required and `metric == BestSell`, returns
/// `MarketDataUnavailable` if no valid bid exists rather than silently substituting ask median.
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

    let from = canonical_asset_code(from_raw)
        .ok_or_else(|| ConvertError::UnsupportedAsset(from_raw.to_owned()))?;
    let to = canonical_asset_code(to_raw)
        .ok_or_else(|| ConvertError::UnsupportedAsset(to_raw.to_owned()))?;

    let usdt_toman = snapshot
        .usdt
        .as_ref()
        .and_then(|u| pick_usdt_toman(&u.stats, metric))
        .filter(|&v| v > 0);

    if (asset_requires_usdt(from) || asset_requires_usdt(to)) && usdt_toman.is_none() {
        return Err(ConvertError::MarketDataUnavailable("USDT".to_owned()));
    }

    let from_toman = asset_unit_in_toman(snapshot, from, usdt_toman)?;
    let to_toman = asset_unit_in_toman(snapshot, to, usdt_toman)?;

    let unit_rate = from_toman / to_toman;
    let raw_result = amount * unit_rate;
    if !raw_result.is_finite() || !unit_rate.is_finite() {
        return Err(ConvertError::InvalidAmount);
    }
    let result = round_smart(raw_result, to);
    let rounded_unit_rate = round_unit_rate(unit_rate, to);

    // Avoid silent i64::MAX saturation when raw_result exceeds safe exact-integer bounds (2^53).
    let result_rounded_toman = if to == "IRT" {
        safe_f64_to_i64(raw_result.round())
    } else if to == "IRR" {
        safe_f64_to_i64((raw_result / 10.0).round())
    } else {
        None
    };

    Ok(ConversionResult {
        amount,
        from: from.to_owned(),
        to: to.to_owned(),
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
        "IRT" => Ok(1.0),
        "IRR" => Ok(0.1),
        "USDT" => {
            let u =
                usdt_toman.ok_or_else(|| ConvertError::MarketDataUnavailable("USDT".to_owned()))?;
            Ok(u as f64)
        }
        "BTC" | "ETH" | "TON" | "SOL" | "DOGE" | "TRX" | "BNB" | "XRP" | "ADA" => {
            let u =
                usdt_toman.ok_or_else(|| ConvertError::MarketDataUnavailable("USDT".to_owned()))?;
            let asset = snapshot
                .crypto
                .iter()
                .find(|c| c.symbol.eq_ignore_ascii_case(code))
                .ok_or_else(|| ConvertError::MarketDataUnavailable(code.to_owned()))?;
            if asset.price_micro_usd <= 0 {
                return Err(ConvertError::MarketDataUnavailable(code.to_owned()));
            }
            let usd = (asset.price_micro_usd as f64) / 1_000_000.0;
            Ok(usd * (u as f64))
        }
        "ONS" => {
            let u =
                usdt_toman.ok_or_else(|| ConvertError::MarketDataUnavailable("USDT".to_owned()))?;
            let asset = snapshot
                .gold
                .iter()
                .find(|g| g.symbol.eq_ignore_ascii_case("ONS"))
                .ok_or_else(|| ConvertError::MarketDataUnavailable(code.to_owned()))?;
            let usd = asset
                .price_usd
                .filter(|&v| v > 0.0)
                .ok_or_else(|| ConvertError::MarketDataUnavailable(code.to_owned()))?;
            Ok(usd * (u as f64))
        }
        _ => {
            let found = snapshot
                .gold
                .iter()
                .chain(snapshot.fiat.iter())
                .find(|a| a.symbol.eq_ignore_ascii_case(code) || a.key.eq_ignore_ascii_case(code))
                .and_then(|a| a.price_toman)
                .filter(|&p| p > 0)
                .ok_or_else(|| ConvertError::MarketDataUnavailable(code.to_owned()))?;
            Ok(found as f64)
        }
    }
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
    // Preserve full precision for tiny inverse rates (e.g. 1 IRT -> BTC ~ 6.7e-11)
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
            },
            trusted: Vec::new(),
            excluded: Vec::new(),
            bad_bids: Vec::new(),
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
            price_rial: Some(260_000_000),
            price_usd: None,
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
    }

    #[test]
    fn pure_fiat_pair_works_without_usdt_and_tiny_unit_rate_preserved() {
        let mut snap = sample_snapshot();
        // Tiny inverse rate IRT -> BTC must NOT underflow to 0.0
        let inv = convert_assets(&snap, 150_000_000.0, "irt", "btc", ConversionMetric::Median);
        assert!(inv.is_ok());
        if let Ok(r) = inv {
            assert!(r.unit_rate > 0.0);
        }

        // Removing USDT still permits IRT <-> IRR and GERAM18 <-> IRT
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
}
