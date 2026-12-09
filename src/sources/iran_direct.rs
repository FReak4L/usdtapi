//! Tier-1 Direct Iranian Exchange JSON Connectors (**11 live VPS-verified exchanges**):
//!
//! ### Spot Orderbooks (`ExchangeKind::Orderbook`, consensus weight `100`)
//! 1. **Nobitex** (`apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls`, Rials -> Toman)
//! 2. **Wallex** (`api.wallex.ir/v1/markets`, Tomans)
//! 3. **Bitpin** (`api.bitpin.ir/api/v1/mth/orderbook/USDT_IRT/`, L2 Ask+Bid, Tomans)
//! 4. **`OMPFinex`** (`api.ompfinex.com/v1/orderbook`, L2 Ask+Bid with inverted-key guard, Rials -> Toman)
//! 5. **Tabdeal** (`api1.tabdeal.org/api/v1/depth?symbol=USDTIRT`, L2 Ask+Bid, Tomans)
//! 6. **Exir** (`api.exir.io/v2/orderbooks?symbol=usdt-irt`, L2 Ask+Bid + ISO timestamp, Tomans)
//! 7. **Bit24 Pro** (`pro.bit24.cash/api/v3/markets/USDT-IRT/order-books`, L2 Ask+Bid 24/7, Tomans)
//!
//! ### Weighted OTC Brokers (`ExchangeKind::OtcBroker`, consensus weight `40`)
//! 8. **`TetherLand`** (`api.tetherland.ir/currencies`, 321-byte payload, Tomans)
//! 9. **`AbanTether`** (`api.abantether.ir/api/v2/manager/coins`, `price_buy`=ask / `price_sell`=bid, Tomans)
//! 10. **`OK-EX`** (`azapi.ok-ex.io/api/v1/asset/otc/tickers`, Tomans)
//! 11. **Sarmayex** (`api.sarmayex.com/api/v1/public/currencies`, unix ts + comma strip, poll >= 60s, Tomans)

use std::collections::HashMap;
#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
use reqwest::Client;
use serde::Deserialize;

use crate::domain::{
    RawExchangeQuote, SourceId, SourceTier, parse_rial_str_to_toman, parse_whole_int_str,
};
use crate::jalali::parse_rfc3339_utc_to_unix;
use crate::sources::SourceError;
#[cfg(feature = "server")]
use crate::sources::{HttpTextOutcome, fetch_text_with_retry};

/// Output of a Tier-1 direct fetch: USDT/IRT quotes plus optional live `TON/IRT` Toman price
/// piggybacked from multi-pair responses (`Wallex` `TONTMN`, `Exir` `ton-irt`) at zero extra HTTP cost.
#[derive(Debug, Clone)]
pub struct Tier1FetchOutput {
    pub quotes: Vec<RawExchangeQuote>,
    pub ton_toman: Option<i64>,
}

/// Pure deterministic Tier-1 response parser dispatching on [`SourceId`].
///
/// Shared between the server HTTP poller (`fetch_tier1`) and serverless adapters
/// so all 11 direct Iranian exchange connectors stay strictly identical.
pub fn parse_tier1_body(
    source_id: SourceId,
    body: &str,
    now_unix: i64,
) -> Result<Tier1FetchOutput, SourceError> {
    let (quotes, ton_toman) = match source_id {
        SourceId::Nobitex => (parse_nobitex_json(body, now_unix)?, None),
        SourceId::Wallex => (
            parse_wallex_json(body, now_unix)?,
            extract_wallex_ton_toman(body),
        ),
        SourceId::Bitpin => (parse_bitpin_json(body, now_unix)?, None),
        SourceId::Ompfinex => (parse_ompfinex_json(body, now_unix)?, None),
        SourceId::Tabdeal => (parse_tabdeal_json(body, now_unix)?, None),
        SourceId::Exir => (
            parse_exir_json(body, now_unix)?,
            extract_exir_ton_toman(body),
        ),
        SourceId::Bit24 => (parse_bit24_json(body, now_unix)?, None),
        SourceId::Tetherland => (parse_tetherland_json(body, now_unix)?, None),
        SourceId::Abantether => (parse_abantether_json(body, now_unix)?, None),
        SourceId::Okex => (parse_okex_json(body, now_unix)?, None),
        SourceId::Sarmayex => (parse_sarmayex_json(body, now_unix)?, None),
        _ => return Err(SourceError::Empty { source_id }),
    };

    Ok(Tier1FetchOutput { quotes, ton_toman })
}

/// Unified Tier-1 direct exchange fetcher driven by [`SourceId::spec()`].
#[cfg(feature = "server")]
pub async fn fetch_tier1(
    client: &Client,
    source_id: SourceId,
    timeout: Duration,
    now_unix: i64,
) -> Result<Tier1FetchOutput, SourceError> {
    let spec = source_id.spec();
    let outcome = fetch_text_with_retry(
        client,
        source_id,
        spec.api_url,
        "application/json",
        None,
        timeout,
        spec.max_bytes,
    )
    .await?;

    let HttpTextOutcome::Ok { body, .. } = outcome else {
        return Err(SourceError::Empty { source_id });
    };

    parse_tier1_body(source_id, &body, now_unix)
}

/// Piggyback live `TON/IRT` Toman price from Wallex `/v1/markets` (`TONTMN`).
pub fn extract_wallex_ton_toman(body: &str) -> Option<i64> {
    #[derive(Deserialize)]
    struct Root {
        result: Option<Res>,
    }
    #[derive(Deserialize)]
    struct Res {
        symbols: Option<Syms>,
    }
    #[derive(Deserialize)]
    struct Syms {
        #[serde(rename = "TONTMN")]
        ton_tmn: Option<WallexSymbol>,
    }
    let stats = serde_json::from_str::<Root>(body)
        .ok()?
        .result?
        .symbols?
        .ton_tmn?
        .stats?;
    stats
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
}

/// Piggyback live `TON/IRT` Toman price from Exir `/v2/orderbooks` (`ton-irt`).
pub fn extract_exir_ton_toman(body: &str) -> Option<i64> {
    let mut map: HashMap<String, ExirOrderbook> = serde_json::from_str(body).ok()?;
    let book = map.remove("ton-irt")?;
    book.asks
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.first())
        .and_then(parse_toman_value)
        .filter(|&v| v > 0)
}

/// Shared builder ensuring consistent metadata from `SOURCE_SPECS` and non-zero `ask` guard.
fn build_quote(
    source_id: SourceId,
    ask_toman: i64,
    bid_toman: i64,
    high_toman: Option<i64>,
    low_toman: Option<i64>,
    change_24h_pct: Option<f64>,
    quoted_at_unix: Option<i64>,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    if ask_toman <= 0 {
        return Err(SourceError::Empty { source_id });
    }
    let spec = source_id.spec();
    Ok(vec![RawExchangeQuote {
        slug: spec.slug.to_owned(),
        name: spec.display_name.to_owned(),
        source: source_id,
        tier: SourceTier::Tier1Direct,
        ask_toman,
        bid_toman: bid_toman.max(0),
        high_toman: high_toman.filter(|&v| v > 0),
        low_toman: low_toman.filter(|&v| v > 0),
        change_24h_pct: change_24h_pct.filter(|v| v.is_finite()),
        quoted_at_unix,
        url: spec.reference_url.to_owned(),
    }])
}

fn parse_toman_value(val: &serde_json::Value) -> Option<i64> {
    match val {
        serde_json::Value::Number(n) => n.as_i64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite())
                .map(|f| f.round() as i64)
        }),
        serde_json::Value::String(s) => {
            let clean = s.replace(',', "");
            parse_whole_int_str(&clean)
        }
        _ => None,
    }
}

fn parse_f64_value(val: &serde_json::Value) -> Option<f64> {
    match val {
        serde_json::Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        serde_json::Value::String(s) => s
            .trim()
            .replace(',', "")
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite()),
        _ => None,
    }
}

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

    build_quote(
        SourceId::Nobitex,
        ask,
        bid,
        m.day_high.as_deref().and_then(parse_rial_str_to_toman),
        m.day_low.as_deref().and_then(parse_rial_str_to_toman),
        m.day_change.as_deref().and_then(|s| s.parse::<f64>().ok()),
        Some(now_unix),
    )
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

    build_quote(
        SourceId::Wallex,
        ask,
        bid,
        stats.high_24h.as_deref().and_then(parse_whole_int_str),
        stats.low_24h.as_deref().and_then(parse_whole_int_str),
        stats.change_24h,
        Some(now_unix),
    )
}

// ---------------------------------------------------------------------------
// 3. Bitpin (L2 Orderbook `/api/v1/mth/orderbook/USDT_IRT/` + Ticker fallback)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct DepthBookLevels {
    asks: Option<Vec<Vec<serde_json::Value>>>,
    bids: Option<Vec<Vec<serde_json::Value>>>,
}

#[derive(Debug, Deserialize)]
struct BitpinTicker {
    symbol: Option<String>,
    price: Option<String>,
    high: Option<String>,
    low: Option<String>,
    daily_change_price: Option<f64>,
    timestamp: Option<f64>,
}

/// Pure deterministic parser for Bitpin L2 orderbook (or legacy `/mkt/tickers/`).
pub fn parse_bitpin_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    if let Ok(book) = serde_json::from_str::<DepthBookLevels>(body)
        && (book.asks.is_some() || book.bids.is_some())
    {
        let ask = book
            .asks
            .as_deref()
            .and_then(|rows| rows.first())
            .and_then(|lvl| lvl.first())
            .and_then(parse_toman_value)
            .unwrap_or(0);
        let bid = book
            .bids
            .as_deref()
            .and_then(|rows| rows.first())
            .and_then(|lvl| lvl.first())
            .and_then(parse_toman_value)
            .unwrap_or(0);
        return build_quote(SourceId::Bitpin, ask, bid, None, None, None, Some(now_unix));
    }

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
    let ts = item
        .timestamp
        .filter(|t| t.is_finite() && *t > 1_600_000_000.0)
        .map_or(now_unix, |t| t as i64);

    build_quote(
        SourceId::Bitpin,
        ask,
        0,
        item.high.as_deref().and_then(parse_whole_int_str),
        item.low.as_deref().and_then(parse_whole_int_str),
        item.daily_change_price,
        Some(ts),
    )
}

// ---------------------------------------------------------------------------
// 4. OMPFinex (L2 Orderbook `/v1/orderbook` with inverted-key guard, Rials -> Toman)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct OmpOrderbookEnvelope {
    data: Option<HashMap<String, OmpOrderbookMarket>>,
}

#[derive(Debug, Deserialize)]
struct OmpOrderbookMarket {
    asks: Option<Vec<OmpOrderLevel>>,
    bids: Option<Vec<OmpOrderLevel>>,
}

#[derive(Debug, Deserialize)]
struct OmpOrderLevel {
    price: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OmpMarketListEnvelope {
    data: Option<Vec<OmpMarketItem>>,
}

#[derive(Debug, Deserialize)]
struct OmpMarketItem {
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

/// Pure deterministic parser for `OMPFinex` `/v1/orderbook` (or legacy `/v1/market`).
///
/// Guards against the empirical live quirk where `OMPFinex` `/v1/orderbook` swaps
/// `asks` (descending bids) and `bids` (ascending asks), and converts `IRR` Rials -> Tomans.
pub fn parse_ompfinex_json(
    body: &str,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    if let Ok(env) = serde_json::from_str::<OmpOrderbookEnvelope>(body)
        && let Some(mut map) = env.data
        && let Some(book) = map.remove("USDTIRR")
    {
        let top_a = book
            .asks
            .as_deref()
            .and_then(|v| v.first())
            .and_then(|l| l.price.as_deref())
            .and_then(parse_rial_str_to_toman)
            .filter(|&p| p > 0);
        let top_b = book
            .bids
            .as_deref()
            .and_then(|v| v.first())
            .and_then(|l| l.price.as_deref())
            .and_then(parse_rial_str_to_toman)
            .filter(|&p| p > 0);

        let (ask, bid) = match (top_a, top_b) {
            (Some(a), Some(b)) => (a.max(b), a.min(b)),
            (Some(p), None) | (None, Some(p)) => (p, 0),
            (None, None) => (0, 0),
        };
        return build_quote(
            SourceId::Ompfinex,
            ask,
            bid,
            None,
            None,
            None,
            Some(now_unix),
        );
    }

    // Legacy `/v1/market` fallback format
    let parsed: OmpMarketListEnvelope =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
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
    let parse_p = |raw: Option<&str>| -> Option<i64> {
        let s = raw?;
        if is_rial {
            parse_rial_str_to_toman(s)
        } else {
            parse_whole_int_str(s)
        }
    };
    let ask = parse_p(item.last_price.as_deref()).unwrap_or(0);

    build_quote(
        SourceId::Ompfinex,
        ask,
        0,
        parse_p(item.max_price.as_deref()),
        parse_p(item.min_price.as_deref()),
        item.day_change_percent.as_ref().and_then(parse_f64_value),
        Some(now_unix),
    )
}

// ---------------------------------------------------------------------------
// 5. Tabdeal (Spot L2 Depth `/api/v1/depth?symbol=USDTIRT`, Tomans)
// ---------------------------------------------------------------------------

/// Pure deterministic parser for Tabdeal `/api/v1/depth?symbol=USDTIRT`.
pub fn parse_tabdeal_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let book: DepthBookLevels = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Tabdeal,
        message: e.to_string(),
    })?;
    let ask = book
        .asks
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.first())
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = book
        .bids
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.first())
        .and_then(parse_toman_value)
        .unwrap_or(0);

    build_quote(
        SourceId::Tabdeal,
        ask,
        bid,
        None,
        None,
        None,
        Some(now_unix),
    )
}

// ---------------------------------------------------------------------------
// 6. Exir (Spot L2 Orderbook `/v2/orderbooks?symbol=usdt-irt`, ISO ts, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ExirOrderbook {
    asks: Option<Vec<Vec<serde_json::Value>>>,
    bids: Option<Vec<Vec<serde_json::Value>>>,
    timestamp: Option<String>,
}

/// Pure deterministic parser for Exir `/v2/orderbooks?symbol=usdt-irt`.
pub fn parse_exir_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let mut map: HashMap<String, ExirOrderbook> =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
            source_id: SourceId::Exir,
            message: e.to_string(),
        })?;
    let book = map.remove("usdt-irt").ok_or(SourceError::Empty {
        source_id: SourceId::Exir,
    })?;
    let ask = book
        .asks
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.first())
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = book
        .bids
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.first())
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let ts = book
        .timestamp
        .as_deref()
        .and_then(parse_rfc3339_utc_to_unix)
        .unwrap_or(now_unix);

    build_quote(SourceId::Exir, ask, bid, None, None, None, Some(ts))
}

// ---------------------------------------------------------------------------
// 7. Bit24 Pro (Spot L2 Orderbook `/api/v3/markets/USDT-IRT/order-books`, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct Bit24Envelope {
    data: Option<Bit24Orderbook>,
}

#[derive(Debug, Deserialize)]
struct Bit24Orderbook {
    sell_orders: Option<Vec<Bit24Level>>,
    buy_orders: Option<Vec<Bit24Level>>,
}

#[derive(Debug, Deserialize)]
struct Bit24Level {
    price: Option<serde_json::Value>,
}

/// Pure deterministic parser for Bit24 Pro `/api/v3/markets/USDT-IRT/order-books`.
pub fn parse_bit24_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: Bit24Envelope = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Bit24,
        message: e.to_string(),
    })?;
    let book = parsed.data.ok_or(SourceError::Empty {
        source_id: SourceId::Bit24,
    })?;
    let ask = book
        .sell_orders
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.price.as_ref())
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = book
        .buy_orders
        .as_deref()
        .and_then(|r| r.first())
        .and_then(|l| l.price.as_ref())
        .and_then(parse_toman_value)
        .unwrap_or(0);

    build_quote(SourceId::Bit24, ask, bid, None, None, None, Some(now_unix))
}

// ---------------------------------------------------------------------------
// 8. TetherLand (OTC `/currencies`, 321-byte payload, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct TetherlandEnvelope {
    data: Option<TetherlandData>,
}

#[derive(Debug, Deserialize)]
struct TetherlandData {
    currencies: Option<TetherlandCurrencies>,
}

#[derive(Debug, Deserialize)]
struct TetherlandCurrencies {
    #[serde(rename = "USDT")]
    usdt: Option<TetherlandUsdt>,
}

#[derive(Debug, Deserialize)]
struct TetherlandUsdt {
    price: Option<serde_json::Value>,
    sell_price: Option<serde_json::Value>,
    buy_price: Option<serde_json::Value>,
    #[serde(rename = "last24hMax")]
    max_24h: Option<serde_json::Value>,
    #[serde(rename = "last24hMin")]
    min_24h: Option<serde_json::Value>,
    #[serde(rename = "diff24d")]
    diff_24d: Option<serde_json::Value>,
}

/// Pure deterministic parser for `TetherLand` `/currencies`.
pub fn parse_tetherland_json(
    body: &str,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: TetherlandEnvelope =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
            source_id: SourceId::Tetherland,
            message: e.to_string(),
        })?;
    let usdt = parsed
        .data
        .and_then(|d| d.currencies)
        .and_then(|c| c.usdt)
        .ok_or(SourceError::Empty {
            source_id: SourceId::Tetherland,
        })?;
    let ask = usdt
        .price
        .as_ref()
        .and_then(parse_toman_value)
        .or_else(|| usdt.sell_price.as_ref().and_then(parse_toman_value))
        .unwrap_or(0);
    let bid = usdt
        .buy_price
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);

    build_quote(
        SourceId::Tetherland,
        ask,
        bid,
        usdt.max_24h.as_ref().and_then(parse_toman_value),
        usdt.min_24h.as_ref().and_then(parse_toman_value),
        usdt.diff_24d.as_ref().and_then(parse_f64_value),
        Some(now_unix),
    )
}

// ---------------------------------------------------------------------------
// 9. AbanTether (OTC `/api/v2/manager/coins`, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct AbanEnvelope {
    data: Option<Vec<AbanCoin>>,
}

#[derive(Debug, Deserialize)]
struct AbanCoin {
    symbol: Option<String>,
    price_buy: Option<serde_json::Value>,
    price_sell: Option<serde_json::Value>,
    is_active: Option<bool>,
    percent_change_24h: Option<serde_json::Value>,
}

/// Pure deterministic parser for `AbanTether` `/api/v2/manager/coins`.
pub fn parse_abantether_json(
    body: &str,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: AbanEnvelope = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Abantether,
        message: e.to_string(),
    })?;
    let coin = parsed
        .data
        .unwrap_or_default()
        .into_iter()
        .find(|c| c.symbol.as_deref() == Some("USDT") && c.is_active != Some(false))
        .ok_or(SourceError::Empty {
            source_id: SourceId::Abantether,
        })?;
    // User buys USDT at price_buy (= exchange ask); user sells at price_sell (= exchange bid).
    let ask = coin
        .price_buy
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = coin
        .price_sell
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);

    build_quote(
        SourceId::Abantether,
        ask,
        bid,
        None,
        None,
        coin.percent_change_24h.as_ref().and_then(parse_f64_value),
        Some(now_unix),
    )
}

// ---------------------------------------------------------------------------
// 10. OK-EX (OTC `/api/v1/asset/otc/tickers`, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct OkexTicker {
    asset: Option<String>,
    #[serde(rename = "buyAmt")]
    buy_amt: Option<serde_json::Value>,
    #[serde(rename = "sellAmt")]
    sell_amt: Option<serde_json::Value>,
    #[serde(rename = "allowBuy")]
    allow_buy: Option<bool>,
}

/// Pure deterministic parser for `OK-EX` `/api/v1/asset/otc/tickers`.
pub fn parse_okex_json(body: &str, now_unix: i64) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let items: Vec<OkexTicker> = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Okex,
        message: e.to_string(),
    })?;
    let item = items
        .into_iter()
        .find(|t| t.asset.as_deref() == Some("USDT") && t.allow_buy != Some(false))
        .ok_or(SourceError::Empty {
            source_id: SourceId::Okex,
        })?;
    let ask = item
        .buy_amt
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = item
        .sell_amt
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);

    build_quote(SourceId::Okex, ask, bid, None, None, None, Some(now_unix))
}

// ---------------------------------------------------------------------------
// 11. Sarmayex (OTC `/api/v1/public/currencies`, unix ts + comma strings, Tomans)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct SarmayexEnvelope {
    data: Option<SarmayexData>,
}

#[derive(Debug, Deserialize)]
struct SarmayexData {
    last_update: Option<i64>,
    currencies: Option<Vec<SarmayexCurrency>>,
}

#[derive(Debug, Deserialize)]
struct SarmayexCurrency {
    symbol: Option<String>,
    sell_price: Option<serde_json::Value>,
    buy_price: Option<serde_json::Value>,
    updated_at: Option<i64>,
}

/// Pure deterministic parser for Sarmayex `/api/v1/public/currencies`.
pub fn parse_sarmayex_json(
    body: &str,
    now_unix: i64,
) -> Result<Vec<RawExchangeQuote>, SourceError> {
    let parsed: SarmayexEnvelope = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::Sarmayex,
        message: e.to_string(),
    })?;
    let data = parsed.data.ok_or(SourceError::Empty {
        source_id: SourceId::Sarmayex,
    })?;
    let fallback_ts = data
        .last_update
        .filter(|&t| t > 1_600_000_000)
        .unwrap_or(now_unix);
    let item = data
        .currencies
        .unwrap_or_default()
        .into_iter()
        .find(|c| c.symbol.as_deref() == Some("USDT"))
        .ok_or(SourceError::Empty {
            source_id: SourceId::Sarmayex,
        })?;
    // Sarmayex: sell_price = exchange sells to user (ask); buy_price = exchange buys from user (bid).
    let ask = item
        .sell_price
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let bid = item
        .buy_price
        .as_ref()
        .and_then(parse_toman_value)
        .unwrap_or(0);
    let ts = item
        .updated_at
        .filter(|&t| t > 1_600_000_000)
        .unwrap_or(fallback_ts);

    build_quote(SourceId::Sarmayex, ask, bid, None, None, None, Some(ts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::SOURCE_SPECS;

    #[test]
    fn source_specs_index_invariant() {
        assert_eq!(SOURCE_SPECS.len(), SourceId::ALL.len());
        for id in SourceId::ALL {
            assert_eq!(SOURCE_SPECS[id as usize].id, id);
            assert_eq!(SourceId::parse(id.as_str()), Some(id));
        }
        assert_eq!(
            SOURCE_SPECS[SourceId::TgjuUsdt as usize].api_url,
            crate::sources::tgju_html::TGJU_USDT_URL
        );
        assert_eq!(
            SOURCE_SPECS[SourceId::TgjuMarket as usize].api_url,
            crate::sources::markets::TGJU_AJAX_URL
        );
    }

    #[test]
    fn parse_tier1_body_dispatches_sources_and_rejects_non_tier1() {
        let nobitex = r#"{"status":"ok","stats":{"usdt-rls":{"isClosed":false,"bestSell":"2976580","bestBuy":"2976100","latest":"2976630"}}}"#;
        let out = parse_tier1_body(SourceId::Nobitex, nobitex, 1_796_760_000);
        assert!(out.is_ok());
        if let Ok(parsed) = out {
            assert_eq!(parsed.quotes.len(), 1);
            assert_eq!(parsed.quotes[0].ask_toman, 297_658);
            assert_eq!(parsed.ton_toman, None);
        }

        let wallex = r#"{"result":{"symbols":{"USDTTMN":{"stats":{"askPrice":"299066.0","bidPrice":"298922.0","lastPrice":"298922.0"}},"TONTMN":{"stats":{"askPrice":"450000.0"}}}}}"#;
        let out_w = parse_tier1_body(SourceId::Wallex, wallex, 1_796_760_000);
        assert!(out_w.is_ok());
        if let Ok(parsed) = out_w {
            assert_eq!(parsed.quotes[0].ask_toman, 299_066);
            assert_eq!(parsed.ton_toman, Some(450_000));
        }

        assert!(matches!(
            parse_tier1_body(SourceId::TgjuMarket, "{}", 1_796_760_000),
            Err(SourceError::Empty {
                source_id: SourceId::TgjuMarket
            })
        ));
    }

    #[test]
    fn parses_live_nobitex_fixture() {
        let json = r#"{"status":"ok","stats":{"usdt-rls":{"isClosed":false,"bestSell":"2976580","bestBuy":"2976100","latest":"2976630","dayHigh":"2999000","dayLow":"2966000","dayChange":"-0.68"}}}"#;
        let quotes = parse_nobitex_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q[0].ask_toman, 297_658);
            assert_eq!(q[0].bid_toman, 297_610);
        }
    }

    #[test]
    fn parses_live_wallex_fixture() {
        let json = r#"{"result":{"symbols":{"USDTTMN":{"stats":{"askPrice":"299066.0","bidPrice":"298922.0","lastPrice":"298922.0","24h_highPrice":"300900.0","24h_lowPrice":"296500.0","24h_ch":-0.46}}}}}"#;
        let quotes = parse_wallex_json(json, 1_796_760_000);
        assert!(quotes.is_ok());
        if let Ok(q) = quotes {
            assert_eq!(q[0].ask_toman, 299_066);
            assert_eq!(q[0].bid_toman, 298_922);
        }
    }

    #[test]
    fn parses_live_bitpin_l2_orderbook_and_ticker_fixtures() {
        let ob = r#"{"asks":[["297832","33552.49"]],"bids":[["297676","269.56"]]}"#;
        let q_ob = parse_bitpin_json(ob, 1_796_760_000);
        assert!(q_ob.is_ok());
        if let Ok(q) = q_ob {
            assert_eq!(q[0].ask_toman, 297_832);
            assert_eq!(q[0].bid_toman, 297_676);
        }

        let ticker = r#"[{"symbol":"USDT_IRT","price":"297832","high":"299955","low":"296521","daily_change_price":-0.45,"timestamp":1796760060.8}]"#;
        let q_tk = parse_bitpin_json(ticker, 1_796_760_000);
        assert!(q_tk.is_ok());
        if let Ok(q) = q_tk {
            assert_eq!(q[0].ask_toman, 297_832);
        }
    }

    #[test]
    fn ompfinex_handles_inverted_orderbook_keys_and_irr_rial_guard() {
        // Empirical live OMPFinex /v1/orderbook swaps asks (lower bids) and bids (higher asks)!
        let ob = r#"{"data":{"USDTIRR":{"asks":[{"amount":"1150","price":"2984700"}],"bids":[{"amount":"2158","price":"2985400"}]}}}"#;
        let q_ob = parse_ompfinex_json(ob, 1_796_760_000);
        assert!(q_ob.is_ok());
        if let Ok(q) = q_ob {
            assert_eq!(q[0].ask_toman, 298_540);
            assert_eq!(q[0].bid_toman, 298_470);
        }

        let legacy = r#"{"data":[{"base_currency":{"id":"USDT"},"quote_currency":{"id":"IRR"},"last_price":"2985400","max_price":"3000000","min_price":"2960000","day_change_percent":"-0.4"}]}"#;
        let q_leg = parse_ompfinex_json(legacy, 1_796_760_000);
        assert!(q_leg.is_ok());
        if let Ok(q) = q_leg {
            assert_eq!(q[0].ask_toman, 298_540);
        }
    }

    #[test]
    fn parses_new_tier1_orderbook_connectors_tabdeal_exir_bit24() {
        let tabdeal =
            r#"{"asks":[["297109.00000000","15.17"]],"bids":[["297100.00000000","20.0"]]}"#;
        let q_tb = parse_tabdeal_json(tabdeal, 1_796_760_000);
        assert!(q_tb.is_ok());
        if let Ok(q) = q_tb {
            assert_eq!(q[0].ask_toman, 297_109);
            assert_eq!(q[0].bid_toman, 297_100);
        }

        let exir = r#"{"usdt-irt":{"bids":[[298500,100.4]],"asks":[[299011,99.8]],"timestamp":"2026-12-08T15:42:00.733Z"}}"#;
        let q_ex = parse_exir_json(exir, 1_796_760_000);
        assert!(q_ex.is_ok());
        if let Ok(q) = q_ex {
            assert_eq!(q[0].ask_toman, 299_011);
            assert_eq!(q[0].bid_toman, 298_500);
            assert_eq!(q[0].quoted_at_unix, Some(1_796_744_520));
        }

        let bit24 = r#"{"data":{"buy_orders":[{"price":"297924","amount":"14.3"}],"sell_orders":[{"price":"298838","amount":"1000"}]}}"#;
        let q_b24 = parse_bit24_json(bit24, 1_796_760_000);
        assert!(q_b24.is_ok());
        if let Ok(q) = q_b24 {
            assert_eq!(q[0].ask_toman, 298_838);
            assert_eq!(q[0].bid_toman, 297_924);
        }
    }

    #[test]
    fn parses_new_tier1_otc_connectors_tetherland_abantether_okex_sarmayex() {
        let tl = r#"{"data":{"currencies":{"USDT":{"price":298200,"sell_price":298200,"buy_price":298200,"diff24d":"-0.33","last24hMin":296900,"last24hMax":299850}}}}"#;
        let q_tl = parse_tetherland_json(tl, 1_796_760_000);
        assert!(q_tl.is_ok());
        if let Ok(q) = q_tl {
            assert_eq!(q[0].ask_toman, 298_200);
            assert_eq!(q[0].high_toman, Some(299_850));
        }

        let aban = r#"{"data":[{"symbol":"USDT","price_buy":"298038","price_sell":"296252","is_active":true,"percent_change_24h":"-0.65"}]}"#;
        let q_ab = parse_abantether_json(aban, 1_796_760_000);
        assert!(q_ab.is_ok());
        if let Ok(q) = q_ab {
            assert_eq!(q[0].ask_toman, 298_038);
            assert_eq!(q[0].bid_toman, 296_252);
        }

        let okex = r#"[{"asset":"USDT","buyAmt":"297600","sellAmt":"297600","allowBuy":true}]"#;
        let q_ok = parse_okex_json(okex, 1_796_760_000);
        assert!(q_ok.is_ok());
        if let Ok(q) = q_ok {
            assert_eq!(q[0].ask_toman, 297_600);
            assert_eq!(q[0].bid_toman, 297_600);
        }

        // Sarmayex uses thousand-separator commas and real unix updated_at!
        let sarm = r#"{"data":{"last_update":1796778329,"currencies":[{"symbol":"USDT","sell_price":"301,323","buy_price":"296,541","updated_at":1796778329}]}}"#;
        let q_sm = parse_sarmayex_json(sarm, 1_796_760_000);
        assert!(q_sm.is_ok());
        if let Ok(q) = q_sm {
            assert_eq!(q[0].ask_toman, 301_323);
            assert_eq!(q[0].bid_toman, 296_541);
            assert_eq!(q[0].quoted_at_unix, Some(1_796_778_329));
        }
    }

    #[test]
    fn parse_sarmayex_filters_zero_and_invalid_last_update_timestamps() {
        let now = 1_796_760_000i64;
        let sarm = r#"{"data":{"last_update":0,"currencies":[{"symbol":"USDT","sell_price":"301,323","buy_price":"296,541","updated_at":0}]}}"#;
        let res = parse_sarmayex_json(sarm, now);
        assert!(res.is_ok());
        if let Ok(q) = res {
            assert_eq!(q.len(), 1);
            assert_eq!(q[0].quoted_at_unix, Some(now));
        }
    }
}
