//! Tier-1 Direct Iranian Exchange JSON Connectors (all live-verified `HTTP 200`):
//! - **Nobitex** (`apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls`, Rials -> Toman)
//! - **Wallex** (`api.wallex.ir/v1/markets`, Tomans)
//! - **Bitpin** (`api.bitpin.ir/api/v1/mkt/tickers/`, Tomans — 18x smaller than `/markets/`)
//! - **`OMPFinex`** (`api.ompfinex.com/v1/market`, explicit `IRR` Rials -> Toman guard!)

use std::time::Duration;

use reqwest::Client;
use serde::Deserialize;

use crate::domain::{
    RawExchangeQuote, SourceId, SourceTier, parse_rial_str_to_toman, parse_whole_int_str,
};
use crate::sources::{MAX_UPSTREAM_JSON_BYTES, SourceError, read_bounded_text};

const NOBITEX_URL: &str = "https://apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls";
const WALLEX_URL: &str = "https://api.wallex.ir/v1/markets";
const BITPIN_URL: &str = "https://api.bitpin.ir/api/v1/mkt/tickers/";
const OMPFINEX_URL: &str = "https://api.ompfinex.com/v1/market";

// ---------------------------------------------------------------------------
// 1. Nobitex (Rials -> Toman)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct NobitexResponse {
    status: Option<String>,
    stats: Option<NobitexStatsMap>,
}

#[derive(Debug, Deserialize)]
struct NobitexStatsMap {
    #[serde(rename = "usdt-rls")]
    usdt_rls: Option<NobitexMarket>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NobitexMarket {
    is_closed: Option<bool>,
    best_sell: Option<String>,
    best_buy: Option<String>,
    latest: Option<String>,
    day_high: Option<String>,
    day_low: Option<String>,
    day_change: Option<String>,
}

/// Fetch live USDT/RLS quote from Nobitex and normalize Rials -> Tomans.
pub async fn fetch_nobitex(
    client: &Client,
    timeout: Duration,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let body = get_text(client, SourceId::Nobitex, NOBITEX_URL, timeout).await?;
    parse_nobitex_json(&body, now_unix)
}

/// Pure deterministic parser for Nobitex `/market/stats`.
pub fn parse_nobitex_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: NobitexResponse = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Nobitex,
        message: e.to_string(),
    })?;

    if parsed.status.as_deref() != Some("ok") {
        return Err(SourceError::Parse {
            source_id: SourceId::Nobitex,
            message: "status != ok".to_owned(),
        });
    }

    let m = parsed
        .stats
        .and_then(|s| s.usdt_rls)
        .ok_or(SourceError::Empty {
            source_id: SourceId::Nobitex,
        })?;

    if m.is_closed == Some(true) {
        return Err(SourceError::Empty {
            source_id: SourceId::Nobitex,
        });
    }

    // Nobitex: bestSell = lowest ask (user buys at), bestBuy = highest bid (user sells at)
    let ask = m
        .best_sell
        .as_deref()
        .and_then(parse_rial_str_to_toman)
        .or_else(|| m.latest.as_deref().and_then(parse_rial_str_to_toman))
        .unwrap_or(0);
    let bid = m
        .best_buy
        .as_deref()
        .and_then(parse_rial_str_to_toman)
        .unwrap_or(0);

    if ask <= 0 {
        return Err(SourceError::Empty {
            source_id: SourceId::Nobitex,
        });
    }

    Ok(vec![RawExchangeQuote {
        slug: "nobitex".to_owned(),
        name: "نوبیتکس".to_owned(),
        source: SourceId::Nobitex,
        tier: SourceTier::Tier1Direct,
        ask_toman: ask,
        bid_toman: bid,
        high_toman: m.day_high.as_deref().and_then(parse_rial_str_to_toman),
        low_toman: m.day_low.as_deref().and_then(parse_rial_str_to_toman),
        change_24h_pct: m
            .day_change
            .as_deref()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite()),
        quoted_at_unix: Some(now_unix),
        url: "https://nobitex.ir/usdt/".to_owned(),
    }])
}

// ---------------------------------------------------------------------------
// 2. Wallex (Tomans, USDTTMN)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct WallexResponse {
    result: Option<WallexResult>,
}

#[derive(Debug, Deserialize)]
struct WallexResult {
    symbols: Option<WallexSymbols>,
}

#[derive(Debug, Deserialize)]
struct WallexSymbols {
    #[serde(rename = "USDTTMN")]
    usdt_tmn: Option<WallexSymbol>,
}

#[derive(Debug, Deserialize)]
struct WallexSymbol {
    stats: Option<WallexStats>,
}

#[derive(Debug, Deserialize)]
struct WallexStats {
    #[serde(rename = "askPrice")]
    ask_price: Option<String>,
    #[serde(rename = "bidPrice")]
    bid_price: Option<String>,
    #[serde(rename = "lastPrice")]
    last_price: Option<String>,
    #[serde(rename = "24h_highPrice")]
    high_24h: Option<String>,
    #[serde(rename = "24h_lowPrice")]
    low_24h: Option<String>,
    #[serde(rename = "24h_ch")]
    change_24h: Option<f64>,
}

/// Fetch live `USDTTMN` quote from Wallex (already denominated in Tomans).
pub async fn fetch_wallex(
    client: &Client,
    timeout: Duration,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let body = get_text(client, SourceId::Wallex, WALLEX_URL, timeout).await?;
    parse_wallex_json(&body, now_unix)
}

/// Pure deterministic parser for Wallex `/v1/markets`.
pub fn parse_wallex_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: WallexResponse = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Wallex,
        message: e.to_string(),
    })?;

    let stats = parsed
        .result
        .and_then(|r| r.symbols)
        .and_then(|s| s.usdt_tmn)
        .and_then(|sym| sym.stats)
        .ok_or(SourceError::Empty {
            source_id: SourceId::Wallex,
        })?;

    let ask = stats
        .ask_price
        .as_deref()
        .and_then(parse_whole_int_str)
        .filter(|&v| v > 0)
        .or_else(|| {
            stats
                .last_price
                .as_deref()
                .and_then(parse_whole_int_str)
                .filter(|&v| v > 0)
        })
        .unwrap_or(0);
    let bid = stats
        .bid_price
        .as_deref()
        .and_then(parse_whole_int_str)
        .filter(|&v| v > 0)
        .unwrap_or(0);

    if ask <= 0 {
        return Err(SourceError::Empty {
            source_id: SourceId::Wallex,
        });
    }

    Ok(vec![RawExchangeQuote {
        slug: "wallex".to_owned(),
        name: "والکس".to_owned(),
        source: SourceId::Wallex,
        tier: SourceTier::Tier1Direct,
        ask_toman: ask,
        bid_toman: bid,
        high_toman: stats
            .high_24h
            .as_deref()
            .and_then(parse_whole_int_str)
            .filter(|&v| v > 0),
        low_toman: stats
            .low_24h
            .as_deref()
            .and_then(parse_whole_int_str)
            .filter(|&v| v > 0),
        change_24h_pct: stats.change_24h.filter(|v| v.is_finite()),
        quoted_at_unix: Some(now_unix),
        url: "https://wallex.ir/markets/usdt".to_owned(),
    }])
}

// ---------------------------------------------------------------------------
// 3. Bitpin (Tomans, `/api/v1/mkt/tickers/`)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct BitpinTicker {
    symbol: Option<String>,
    price: Option<String>,
    high: Option<String>,
    low: Option<String>,
    daily_change_price: Option<f64>,
    timestamp: Option<f64>,
}

/// Fetch live `USDT_IRT` ticker from Bitpin (`/api/v1/mkt/tickers/`).
pub async fn fetch_bitpin(
    client: &Client,
    timeout: Duration,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let body = get_text(client, SourceId::Bitpin, BITPIN_URL, timeout).await?;
    parse_bitpin_json(&body, now_unix)
}

/// Pure deterministic parser for Bitpin `/api/v1/mkt/tickers/`.
pub fn parse_bitpin_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let tickers: Vec<BitpinTicker> =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
            source_id: SourceId::Bitpin,
            message: e.to_string(),
        })?;

    let item = tickers
        .into_iter()
        .find(|t| t.symbol.as_deref() == Some("USDT_IRT"))
        .ok_or(SourceError::Empty {
            source_id: SourceId::Bitpin,
        })?;

    let ask = item
        .price
        .as_deref()
        .and_then(parse_whole_int_str)
        .unwrap_or(0);
    if ask <= 0 {
        return Err(SourceError::Empty {
            source_id: SourceId::Bitpin,
        });
    }

    let ts = item
        .timestamp
        .filter(|t| t.is_finite() && *t > 1_600_000_000.0)
        .map_or(now_unix, |t| t as i64);

    Ok(vec![RawExchangeQuote {
        slug: "bitpin".to_owned(),
        name: "بیت‌پین".to_owned(),
        source: SourceId::Bitpin,
        tier: SourceTier::Tier1Direct,
        ask_toman: ask,
        bid_toman: 0, // Tickers endpoint exposes unified last price without separate bid
        high_toman: item
            .high
            .as_deref()
            .and_then(parse_whole_int_str)
            .filter(|&v| v > 0),
        low_toman: item
            .low
            .as_deref()
            .and_then(parse_whole_int_str)
            .filter(|&v| v > 0),
        change_24h_pct: item.daily_change_price.filter(|v| v.is_finite()),
        quoted_at_unix: Some(ts),
        url: "https://bitpin.ir/coin/USDT/".to_owned(),
    }])
}

// ---------------------------------------------------------------------------
// 4. OMPFinex (Rials -> Toman; explicit IRR guard against misleading "تومان" label!)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct OmpResponse {
    data: Option<Vec<OmpMarket>>,
}

#[derive(Debug, Deserialize)]
struct OmpMarket {
    base_currency: Option<OmpCurrency>,
    quote_currency: Option<OmpCurrency>,
    last_price: Option<String>,
    max_price: Option<String>,
    min_price: Option<String>,
    day_change_percent: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct OmpCurrency {
    id: Option<String>,
}

/// Fetch live USDT/IRR market from `OMPFinex` with explicit Rial (`IRR`) -> Toman conversion.
pub async fn fetch_ompfinex(
    client: &Client,
    timeout: Duration,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let body = get_text(client, SourceId::Ompfinex, OMPFINEX_URL, timeout).await?;
    parse_ompfinex_json(&body, now_unix)
}

/// Pure deterministic parser for `OMPFinex` `/v1/market`.
///
/// Guards against the empirical live trap where `quote_currency.name` reads `"تومان"`
/// while `quote_currency.id == "IRR"` and `last_price` is denominated in Rials (10x).
pub fn parse_ompfinex_json(
    body: &str,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: OmpResponse = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Ompfinex,
        message: e.to_string(),
    })?;

    let item = parsed
        .data
        .unwrap_or_default()
        .into_iter()
        .find(|m| {
            m.base_currency.as_ref().and_then(|c| c.id.as_deref()) == Some("USDT")
                && matches!(
                    m.quote_currency.as_ref().and_then(|c| c.id.as_deref()),
                    Some("IRR" | "IRT")
                )
        })
        .ok_or(SourceError::Empty {
            source_id: SourceId::Ompfinex,
        })?;

    let is_rial = item.quote_currency.as_ref().and_then(|c| c.id.as_deref()) == Some("IRR");
    let parse_price = |raw: Option<&str>| -> Option<i64> {
        let s = raw?;
        if is_rial {
            parse_rial_str_to_toman(s)
        } else {
            parse_whole_int_str(s)
        }
    };

    let ask = parse_price(item.last_price.as_deref()).unwrap_or(0);
    if ask <= 0 {
        return Err(SourceError::Empty {
            source_id: SourceId::Ompfinex,
        });
    }

    Ok(vec![RawExchangeQuote {
        slug: "ompfinex".to_owned(),
        name: "اوام‌پی فینکس".to_owned(),
        source: SourceId::Ompfinex,
        tier: SourceTier::Tier1Direct,
        ask_toman: ask,
        bid_toman: 0,
        high_toman: parse_price(item.max_price.as_deref()).filter(|&v| v > 0),
        low_toman: parse_price(item.min_price.as_deref()).filter(|&v| v > 0),
        change_24h_pct: item
            .day_change_percent
            .as_ref()
            .and_then(|v| match v {
                serde_json::Value::Number(n) => n.as_f64(),
                serde_json::Value::String(s) => s.parse::<f64>().ok(),
                _ => None,
            })
            .filter(|v| v.is_finite()),
        quoted_at_unix: Some(now_unix),
        url: "https://ompfinex.com/markets/usdt-irr".to_owned(),
    }])
}

async fn get_text(
    client: &Client,
    source_id: SourceId,
    url: &str,
    timeout: Duration,
) -> Result<String, SourceError> {
    let res = client
        .get(url)
        .timeout(timeout)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| SourceError::Transport {
            source_id,
            message: e.to_string(),
        })?;

    let status = res.status().as_u16();
    if !res.status().is_success() {
        return Err(SourceError::HttpStatus { source_id, status });
    }

    read_bounded_text(res, source_id, MAX_UPSTREAM_JSON_BYTES).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_live_nobitex_fixture() {
        let json = r#"{"status":"ok","stats":{"usdt-rls":{"isClosed":false,"bestSell":"2976580","bestBuy":"2976100","latest":"2976630","dayHigh":"2999000","dayLow":"2966000","dayChange":"-0.68"}}}"#;
        let quotes = parse_nobitex_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q.len(), 1);
            assert_eq!(q[0].ask_toman, 297_658);
            assert_eq!(q[0].bid_toman, 297_610);
        }
    }

    #[test]
    fn parses_live_wallex_fixture() {
        let json = r#"{"result":{"symbols":{"USDTTMN":{"stats":{"bidPrice":"298922.0000","askPrice":"299066.0000","lastPrice":"298922.0000","24h_ch":-0.46,"24h_highPrice":"300900.0","24h_lowPrice":"296500.0"}}}}}"#;
        let quotes = parse_wallex_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q[0].ask_toman, 299_066);
            assert_eq!(q[0].bid_toman, 298_922);
        }
    }

    #[test]
    fn parses_live_bitpin_fixture() {
        let json = r#"[{"symbol":"USDT_IRT","price":"297832","daily_change_price":-0.45,"low":"296521","high":"299955","timestamp":1796760060.85}]"#;
        let quotes = parse_bitpin_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q[0].ask_toman, 297_832);
            assert_eq!(q[0].quoted_at_unix, Some(1_796_760_060));
        }
    }

    #[test]
    fn ompfinex_irr_guard_converts_rials_to_tomans() {
        let json = r#"{"data":[{"base_currency":{"id":"USDT"},"quote_currency":{"id":"IRR","name":"تومان"},"last_price":"2985400","max_price":"2990000","min_price":"0","day_change_percent":1.01}]}"#;
        let quotes = parse_ompfinex_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q[0].ask_toman, 298_540);
            assert_eq!(q[0].high_toman, Some(299_000));
            assert_eq!(q[0].low_toman, None);
            assert_eq!(q[0].change_24h_pct, Some(1.01));
        }
    }
}
