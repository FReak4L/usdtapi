//! Multi-market upstream feeds:
//! - `call.tgju.org/ajax.json` with conditional `If-None-Match` (`ETag -> 304 Not Modified`)
//!   for 8 Gold/Coin assets + 7 Forex currencies (100% parity with `tetherify`).
//! - `data-api.binance.vision/api/v3/ticker/24hr` for 9 major cryptocurrencies
//!   (bypassing `api.binance.com` HTTP 451 geo-blocks).

use std::collections::HashMap;
use std::time::Duration;

use reqwest::Client;
use serde::Deserialize;

use crate::domain::{
    AssetCategory, CryptoAsset, SourceId, TgjuAsset, parse_micro_usd, parse_rial_str_to_toman,
};
use crate::jalali::to_ascii_digits;
use crate::sources::{ConditionalFetch, MAX_UPSTREAM_JSON_BYTES, SourceError, read_bounded_text};

const TGJU_AJAX_URL: &str = "https://call.tgju.org/ajax.json";
const BINANCE_VISION_URL: &str = "https://data-api.binance.vision/api/v3/ticker/24hr?symbols=%5B%22BTCUSDT%22,%22ETHUSDT%22,%22TONUSDT%22,%22SOLUSDT%22,%22DOGEUSDT%22,%22TRXUSDT%22,%22BNBUSDT%22,%22XRPUSDT%22,%22ADAUSDT%22%5D";

const GOLD_DEFS: [(&str, &str, &str, &str, bool); 8] = [
    ("geram18", "GERAM18", "18K Gold Gram", "طلای ۱۸ عیار", true),
    ("mesghal", "MESGHAL", "Gold Mesghal", "مثقال طلا", true),
    ("ons", "ONS", "Global Gold Ounce", "انس طلا (جهانی)", false),
    ("sekee", "SEKEE", "Emami Coin", "سکه امامی", true),
    ("sekeb", "SEKEB", "Bahar Azadi Coin", "سکه بهار آزادی", true),
    ("nim", "NIM", "Half Coin", "نیم سکه", true),
    ("rob", "ROB", "Quarter Coin", "ربع سکه", true),
    ("gerami", "GERAMI", "Gram Coin", "سکه گرمی", true),
];

const FIAT_DEFS: [(&str, &str, &str, &str); 7] = [
    (
        "price_dollar_rl",
        "USD",
        "US Dollar (Free Market)",
        "دلار آمریکا (آزاد)",
    ),
    ("price_eur", "EUR", "Euro", "یورو اروپا"),
    ("price_aed", "AED", "UAE Dirham", "درهم امارات"),
    ("price_gbp", "GBP", "British Pound", "پوند انگلیس"),
    ("price_cad", "CAD", "Canadian Dollar", "دلار کانادا"),
    ("price_aud", "AUD", "Australian Dollar", "دلار استرالیا"),
    ("price_try", "TRY", "Turkish Lira", "لیر ترکیه"),
];

const CRYPTO_DEFS: [(&str, &str, &str, &str); 9] = [
    ("BTCUSDT", "BTC", "Bitcoin", "بیت‌کوین"),
    ("ETHUSDT", "ETH", "Ethereum", "اتریوم"),
    ("TONUSDT", "TON", "Toncoin", "تون‌کوین"),
    ("SOLUSDT", "SOL", "Solana", "سولانا"),
    ("DOGEUSDT", "DOGE", "Dogecoin", "دوج‌کوین"),
    ("TRXUSDT", "TRX", "TRON", "ترون"),
    ("BNBUSDT", "BNB", "BNB", "بایننس‌کوین"),
    ("XRPUSDT", "XRP", "XRP", "ریپل"),
    ("ADAUSDT", "ADA", "Cardano", "کاردانو"),
];

#[derive(Debug, Deserialize)]
struct TgjuAjaxPayload {
    current: Option<HashMap<String, TgjuAjaxItem>>,
}

#[derive(Debug, Deserialize)]
struct TgjuAjaxItem {
    p: Option<String>,
    d: Option<String>,
    dp: Option<f64>,
    dt: Option<String>,
    t: Option<String>,
}

/// Fetch TGJU Gold/Coin + Forex snapshot using conditional `If-None-Match` (`304 Not Modified`).
pub async fn fetch_tgju_markets(
    client: &Client,
    timeout: Duration,
    etag: Option<&str>,
) -> Result<ConditionalFetch<(Vec<TgjuAsset>, Vec<TgjuAsset>)>, SourceError> {
    let mut req = client
        .get(TGJU_AJAX_URL)
        .timeout(timeout)
        .header("Accept", "application/json");
    if let Some(tag) = etag {
        req = req.header("If-None-Match", tag);
    }

    let res = req.send().await.map_err(|e| SourceError::Transport {
        source_id: SourceId::TgjuMarket,
        message: e.to_string(),
    })?;

    if res.status().as_u16() == 304 {
        return Ok(ConditionalFetch::NotModified);
    }

    let status = res.status().as_u16();
    if !res.status().is_success() {
        return Err(SourceError::HttpStatus {
            source_id: SourceId::TgjuMarket,
            status,
        });
    }

    let new_etag = res
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);

    let body = read_bounded_text(res, SourceId::TgjuMarket, MAX_UPSTREAM_JSON_BYTES).await?;

    let data = parse_tgju_ajax_json(&body)?;
    Ok(ConditionalFetch::Modified {
        data,
        etag: new_etag,
    })
}

/// Pure deterministic parser for `call.tgju.org/ajax.json`.
pub fn parse_tgju_ajax_json(body: &str) -> Result<(Vec<TgjuAsset>, Vec<TgjuAsset>), SourceError> {
    let payload: TgjuAjaxPayload = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::TgjuMarket,
        message: e.to_string(),
    })?;

    let current = payload.current.ok_or(SourceError::Empty {
        source_id: SourceId::TgjuMarket,
    })?;

    let mut gold = Vec::with_capacity(GOLD_DEFS.len());
    for (key, sym, name_en, name_fa, is_toman) in GOLD_DEFS {
        if let Some(raw) = current.get(key)
            && let Some(asset) = build_tgju_asset(
                key,
                sym,
                name_en,
                name_fa,
                AssetCategory::Gold,
                is_toman,
                raw,
            )
        {
            gold.push(asset);
        }
    }

    let mut fiat = Vec::with_capacity(FIAT_DEFS.len());
    for (key, sym, name_en, name_fa) in FIAT_DEFS {
        if let Some(raw) = current.get(key)
            && let Some(asset) =
                build_tgju_asset(key, sym, name_en, name_fa, AssetCategory::Fiat, true, raw)
        {
            fiat.push(asset);
        }
    }

    if gold.is_empty() && fiat.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::TgjuMarket,
        });
    }

    Ok((gold, fiat))
}

fn build_tgju_asset(
    key: &str,
    symbol: &str,
    name_en: &str,
    name_fa: &str,
    category: AssetCategory,
    is_toman: bool,
    raw: &TgjuAjaxItem,
) -> Option<TgjuAsset> {
    let dir = match raw.dt.as_deref() {
        Some("high") => 1.0,
        Some("low") => -1.0,
        _ => 0.0,
    };
    let dir_i64 = match raw.dt.as_deref() {
        Some("low") => -1i64,
        _ => 1i64,
    };
    let pct_abs = raw.dp.filter(|v| v.is_finite()).unwrap_or(0.0).abs();
    let change_pct = if dir == 0.0 {
        raw.dp.filter(|v| v.is_finite()).unwrap_or(0.0)
    } else {
        pct_abs * dir
    };

    let (price_toman, price_rial, price_usd, change_val) = if is_toman {
        let p = raw
            .p
            .as_deref()
            .and_then(parse_rial_str_to_toman)
            .filter(|&v| v > 0)?;
        let d = raw
            .d
            .as_deref()
            .and_then(parse_rial_str_to_toman)
            .unwrap_or(0)
            .saturating_mul(dir_i64);
        (Some(p), Some(p.saturating_mul(10)), None, d)
    } else {
        let usd = raw
            .p
            .as_deref()
            .and_then(parse_comma_f64)
            .filter(|&v| v > 0.0)?;
        let d = raw
            .d
            .as_deref()
            .and_then(parse_comma_f64)
            .map_or(0, |v| (v.abs().round() as i64).saturating_mul(dir_i64));
        (None, None, Some(usd), d)
    };

    Some(TgjuAsset {
        key: key.to_owned(),
        symbol: symbol.to_owned(),
        name_en: name_en.to_owned(),
        name_fa: name_fa.to_owned(),
        category,
        price_toman,
        price_rial,
        price_usd,
        change_val,
        change_pct: (change_pct * 100.0).round() / 100.0,
        updated_time: raw.t.clone().unwrap_or_default(),
    })
}

fn parse_comma_f64(raw: &str) -> Option<f64> {
    let cleaned = to_ascii_digits(raw).replace(',', "");
    cleaned.trim().parse::<f64>().ok().filter(|v| v.is_finite())
}

// ---------------------------------------------------------------------------
// Binance Vision (`data-api.binance.vision`)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BinanceTicker {
    symbol: String,
    last_price: String,
    price_change_percent: String,
    high_price: String,
    low_price: String,
}

/// Fetch 9 major crypto pairs from `data-api.binance.vision` (no US VPS HTTP 451 geo-block).
pub async fn fetch_binance_vision(
    client: &Client,
    timeout: Duration,
    usdt_median_toman: i64,
) -> Result<Vec<CryptoAsset>, SourceError> {
    let res = client
        .get(BINANCE_VISION_URL)
        .timeout(timeout)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| SourceError::Transport {
            source_id: SourceId::BinanceVision,
            message: e.to_string(),
        })?;

    let status = res.status().as_u16();
    if !res.status().is_success() {
        return Err(SourceError::HttpStatus {
            source_id: SourceId::BinanceVision,
            status,
        });
    }

    let body = read_bounded_text(res, SourceId::BinanceVision, MAX_UPSTREAM_JSON_BYTES).await?;

    parse_binance_vision_json(&body, usdt_median_toman)
}

/// Pure deterministic parser for Binance Vision `/api/v3/ticker/24hr`.
pub fn parse_binance_vision_json(
    body: &str,
    usdt_median_toman: i64,
) -> Result<Vec<CryptoAsset>, SourceError> {
    let tickers: Vec<BinanceTicker> =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
            source_id: SourceId::BinanceVision,
            message: e.to_string(),
        })?;

    let mut out = Vec::with_capacity(CRYPTO_DEFS.len());
    for t in tickers {
        let Some((_, sym, name, name_fa)) = CRYPTO_DEFS.iter().find(|(k, ..)| *k == t.symbol)
        else {
            continue;
        };
        let Some(micro_usd) = parse_micro_usd(&t.last_price) else {
            continue;
        };
        if micro_usd <= 0 {
            continue;
        }
        let price_usd = (micro_usd as f64) / 1_000_000.0;
        let price_toman = if usdt_median_toman > 0 {
            ((i128::from(micro_usd) * i128::from(usdt_median_toman) + 500_000) / 1_000_000) as i64
        } else {
            0
        };

        out.push(CryptoAsset {
            symbol: (*sym).to_owned(),
            name: (*name).to_owned(),
            name_fa: (*name_fa).to_owned(),
            price_micro_usd: micro_usd,
            price_usd,
            price_toman,
            price_rial: price_toman.saturating_mul(10),
            change_24h_pct: t
                .price_change_percent
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .unwrap_or(0.0),
            high_24h_usd: t
                .high_price
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .unwrap_or(0.0),
            low_24h_usd: t
                .low_price
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .unwrap_or(0.0),
        });
    }

    if out.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::BinanceVision,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_tgju_ajax_gold_and_fiat() {
        let json = r#"{"current":{"geram18":{"p":"261,448,000","d":"1,200,000","dp":0.46,"dt":"high","t":"19:00"},"ons":{"p":"3,754.50","d":"12.0","dp":0.32,"dt":"low","t":"19:00"},"price_dollar_rl":{"p":"2,980,000","d":"10,000","dp":0.34,"dt":"high","t":"19:00"}}}"#;
        let res = parse_tgju_ajax_json(json);
        assert!(res.is_ok());
        if let Ok((gold, fiat)) = res {
            assert_eq!(gold.len(), 2);
            assert_eq!(gold[0].price_toman, Some(26_144_800));
            assert_eq!(gold[1].price_usd, Some(3754.5));
            assert_eq!(fiat.len(), 1);
            assert_eq!(fiat[0].price_toman, Some(298_000));
        }
    }

    #[test]
    fn parses_binance_vision_exact_micro_usd_to_toman() {
        let json = r#"[{"symbol":"BTCUSDT","lastPrice":"47258.84000000","priceChangePercent":"-0.412","highPrice":"48168.00","lowPrice":"47000.00"}]"#;
        let res = parse_binance_vision_json(json, 300_000);
        assert!(res.is_ok());
        if let Ok(items) = res {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "BTC");
            assert_eq!(items[0].price_micro_usd, 47_258_840_000);
            assert_eq!(items[0].price_toman, 14_177_652_000);
        }
    }
}
