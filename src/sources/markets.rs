//! Multi-market upstream feeds driven by [`crate::catalog`]:
//! - `call.tgju.org/ajax.json` with conditional `If-None-Match` (`ETag -> 304 Not Modified`)
//!   for **31 Gold/Coin/Silver/Melted/Bubble assets + 36 Fiat currencies** (plus runtime watchlist),
//!   with exact per-asset lot divisors (`price_jpy` ÷ 1000; `IQD`/`AMD`/`KRW` ÷ 10) and
//!   `price_micro_toman` sub-Toman precision.
//! - `data-api.binance.vision/api/v3/ticker/24hr` for **40 live verified `TRADING` cryptocurrencies**
//!   chunked into `<= 20` symbols per gzip request (**weight 2 per chunk = 4 total instead of 40**),
//!   with strict `BREAK`/stale ticker rejection (`now_ms - closeTime > 15 min` or `quoteVolume <= 0`).

use std::collections::{HashMap, HashSet};
#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
use reqwest::Client;
use serde::Deserialize;

use crate::catalog::{CRYPTO_CATALOG, FIAT_CATALOG, GOLD_CATALOG};
use crate::config::AssetsRuntimeConfig;
use crate::domain::{AssetCategory, CryptoAsset, SourceId, TgjuAsset, parse_micro_usd};
use crate::jalali::to_ascii_digits;
use crate::sources::SourceError;
#[cfg(feature = "server")]
use crate::sources::{
    ConditionalFetch, HttpTextOutcome, MAX_UPSTREAM_JSON_BYTES, fetch_text_with_retry,
};

pub const TGJU_AJAX_URL: &str = "https://call.tgju.org/ajax.json";
const BINANCE_VISION_BASE: &str = "https://data-api.binance.vision/api/v3/ticker/24hr";

/// Maximum Binance symbols per request to stay in the low `weight = 2` tier (`<= 20` vs `40` at 21+).
pub const BINANCE_CHUNK_SIZE: usize = 20;

/// Reject Binance tickers whose `closeTime` is older than 15 minutes (catches halted `BREAK` pairs).
const BINANCE_MAX_STALE_MS: i64 = 15 * 60 * 1_000;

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

/// Fetch TGJU Gold/Coin/Silver/Bubble + Forex snapshot using conditional `If-None-Match` (`304`).
#[cfg(feature = "server")]
pub async fn fetch_tgju_markets(
    client: &Client,
    timeout: Duration,
    etag: Option<&str>,
    assets_cfg: &AssetsRuntimeConfig,
) -> Result<ConditionalFetch<(Vec<TgjuAsset>, Vec<TgjuAsset>)>, SourceError> {
    let outcome = fetch_text_with_retry(
        client,
        SourceId::TgjuMarket,
        TGJU_AJAX_URL,
        "application/json",
        etag,
        timeout,
        MAX_UPSTREAM_JSON_BYTES,
    )
    .await?;

    match outcome {
        HttpTextOutcome::NotModified => Ok(ConditionalFetch::NotModified),
        HttpTextOutcome::Ok { body, etag: next } => {
            let data = parse_tgju_ajax_json_with_config(&body, assets_cfg)?;
            Ok(ConditionalFetch::Modified { data, etag: next })
        }
    }
}

/// Pure deterministic parser for `call.tgju.org/ajax.json` using default catalog settings.
pub fn parse_tgju_ajax_json(body: &str) -> Result<(Vec<TgjuAsset>, Vec<TgjuAsset>), SourceError> {
    parse_tgju_ajax_json_with_config(body, &AssetsRuntimeConfig::default())
}

/// Pure deterministic parser for `call.tgju.org/ajax.json` honoring runtime watchlist overrides.
pub fn parse_tgju_ajax_json_with_config(
    body: &str,
    assets_cfg: &AssetsRuntimeConfig,
) -> Result<(Vec<TgjuAsset>, Vec<TgjuAsset>), SourceError> {
    let payload: TgjuAjaxPayload = serde_json::from_str(body).map_err(|e| SourceError::Parse {
        source_id: SourceId::TgjuMarket,
        message: e.to_string(),
    })?;

    let current = payload.current.ok_or(SourceError::Empty {
        source_id: SourceId::TgjuMarket,
    })?;

    let disabled: HashSet<String> = assets_cfg
        .disabled
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .collect();

    let mut gold = Vec::with_capacity(GOLD_CATALOG.len());
    for spec in GOLD_CATALOG {
        if disabled.contains(spec.symbol) {
            continue;
        }
        if let Some(raw) = current.get(spec.key)
            && let Some(asset) = build_tgju_asset(
                spec.key,
                spec.symbol,
                spec.name_en,
                spec.name_fa,
                spec.category,
                spec.rial_per_unit_divisor,
                spec.unit_multiplier,
                raw,
            )
        {
            gold.push(asset);
        }
    }

    let mut fiat = Vec::with_capacity(FIAT_CATALOG.len());
    for spec in FIAT_CATALOG {
        if disabled.contains(spec.symbol) {
            continue;
        }
        if let Some(raw) = current.get(spec.key)
            && let Some(asset) = build_tgju_asset(
                spec.key,
                spec.symbol,
                spec.name_en,
                spec.name_fa,
                spec.category,
                spec.rial_per_unit_divisor,
                spec.unit_multiplier,
                raw,
            )
        {
            fiat.push(asset);
        }
    }

    // Apply optional runtime custom TGJU watchlist entries (zero SSRF: reads from same ajax.json).
    for custom in &assets_cfg.custom_tgju {
        let sym = custom.symbol.trim().to_ascii_uppercase();
        if sym.is_empty() || disabled.contains(&sym) {
            continue;
        }
        if let Some(raw) = current.get(custom.key.as_str()) {
            let cat = match custom.category.to_ascii_lowercase().as_str() {
                "gold" => AssetCategory::Gold,
                "coin" => AssetCategory::Coin,
                _ => AssetCategory::Fiat,
            };
            let divisor = if custom.unit_divisor == 0 {
                None
            } else {
                Some(custom.unit_divisor)
            };
            let mult = if custom.unit_divisor >= 10 {
                (custom.unit_divisor / 10).max(1) as u32
            } else {
                1
            };
            if let Some(asset) = build_tgju_asset(
                &custom.key,
                &sym,
                &custom.name_en,
                &custom.name_fa,
                cat,
                divisor,
                mult,
                raw,
            ) {
                match cat {
                    AssetCategory::Fiat => fiat.push(asset),
                    AssetCategory::Gold | AssetCategory::Coin => gold.push(asset),
                }
            }
        }
    }

    if gold.is_empty() && fiat.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::TgjuMarket,
        });
    }

    Ok((gold, fiat))
}

/// Convert a raw TGJU Rial string (possibly with commas, whitespace, or decimals) into
/// exact micro-Toman (`toman * 1_000_000`) normalized by `rial_per_unit_divisor`
/// (`10` for standard 1-unit keys; `1000` for 100-unit keys like `price_jpy`).
pub fn parse_rial_str_to_micro_toman(raw: &str, rial_per_unit_divisor: i64) -> Option<i64> {
    if rial_per_unit_divisor <= 0 {
        return None;
    }
    let clean = to_ascii_digits(raw).replace(',', "");
    let trimmed = clean.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Re-use exact decimal micro parser (`micro_rial = rial * 1_000_000`), then divide by divisor!
    let micro_rial = parse_micro_usd(trimmed)?;
    if micro_rial <= 0 {
        return None;
    }
    let div = i128::from(rial_per_unit_divisor);
    let micro_toman = (i128::from(micro_rial) + div / 2) / div;
    i64::try_from(micro_toman).ok().filter(|&v| v > 0)
}

#[allow(clippy::too_many_arguments)]
fn build_tgju_asset(
    key: &str,
    symbol: &str,
    name_en: &str,
    name_fa: &str,
    category: AssetCategory,
    rial_per_unit_divisor: Option<i64>,
    unit_multiplier: u32,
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

    let (price_toman, price_micro_toman, price_rial, price_usd, change_val) =
        if let Some(div) = rial_per_unit_divisor {
            let micro_t = raw
                .p
                .as_deref()
                .and_then(|s| parse_rial_str_to_micro_toman(s, div))?;
            let toman = ((i128::from(micro_t) + 500_000) / 1_000_000) as i64;
            let rial = ((i128::from(micro_t) * 10 + 500_000) / 1_000_000) as i64;
            let d_toman = raw
                .d
                .as_deref()
                .and_then(|s| parse_rial_str_to_micro_toman(s, div))
                .map_or(0, |dm| ((i128::from(dm) + 500_000) / 1_000_000) as i64)
                .saturating_mul(dir_i64);
            (Some(toman), Some(micro_t), Some(rial), None, d_toman)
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
            (None, None, None, Some(usd), d)
        };

    Some(TgjuAsset {
        key: key.to_owned(),
        symbol: symbol.to_owned(),
        name_en: name_en.to_owned(),
        name_fa: name_fa.to_owned(),
        category,
        price_toman,
        price_micro_toman,
        price_rial,
        price_usd,
        unit_multiplier,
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
// Binance Vision (`data-api.binance.vision`) — 2×20 Chunked Weight-4 Batches
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BinanceTicker {
    symbol: String,
    last_price: String,
    price_change_percent: String,
    high_price: String,
    low_price: String,
    #[serde(default)]
    quote_volume: Option<String>,
    #[serde(default)]
    close_time: Option<i64>,
}

/// Build percent-encoded `data-api.binance.vision` URLs chunked into `<= 20` symbols each
/// so every chunk uses Binance weight `2` instead of `40` (10x rate-limit efficiency).
pub fn build_binance_chunk_urls(pairs: &[String]) -> Vec<String> {
    pairs
        .chunks(BINANCE_CHUNK_SIZE)
        .filter(|chunk| !chunk.is_empty())
        .map(|chunk| {
            let mut url = String::with_capacity(BINANCE_VISION_BASE.len() + chunk.len() * 16 + 16);
            url.push_str(BINANCE_VISION_BASE);
            url.push_str("?symbols=%5B");
            for (idx, pair) in chunk.iter().enumerate() {
                if idx > 0 {
                    url.push(',');
                }
                url.push_str("%22");
                url.push_str(pair);
                url.push_str("%22");
            }
            url.push_str("%5D");
            url
        })
        .collect()
}

/// Outcome of a chunked Binance Vision fetch, preserving partial-chunk failure visibility.
#[derive(Debug, Clone)]
pub struct BinanceFetchOutcome {
    pub assets: Vec<CryptoAsset>,
    pub partial_error: Option<String>,
    /// Canonical uppercase symbols belonging exclusively to chunks that failed to fetch/parse.
    pub failed_symbols: Vec<String>,
}

#[cfg(feature = "server")]
fn symbol_for_binance_pair(pair: &str) -> String {
    CRYPTO_CATALOG
        .iter()
        .find(|c| c.binance_pair == Some(pair))
        .map_or_else(
            || {
                pair.strip_suffix("USDT")
                    .unwrap_or(pair)
                    .to_ascii_uppercase()
            },
            |c| c.symbol.to_owned(),
        )
}

/// Sort crypto assets in deterministic catalog order (`BTC`, `ETH`, `TON`, `BNB`, `SOL`, ... then custom).
pub fn sort_crypto_assets(assets: &mut [CryptoAsset]) {
    assets.sort_by_key(|a| {
        CRYPTO_CATALOG
            .iter()
            .position(|c| c.symbol == a.symbol)
            .unwrap_or(usize::MAX)
    });
}

/// Fetch all enabled Binance Vision crypto pairs in parallel `<= 20`-symbol chunks.
#[cfg(feature = "server")]
pub async fn fetch_binance_vision(
    client: &Client,
    timeout: Duration,
    usdt_median_toman: i64,
    now_unix: i64,
    assets_cfg: &AssetsRuntimeConfig,
) -> Result<BinanceFetchOutcome, SourceError> {
    let disabled: HashSet<String> = assets_cfg
        .disabled
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .collect();

    let mut pairs: Vec<String> = CRYPTO_CATALOG
        .iter()
        .filter(|c| !disabled.contains(c.symbol))
        .filter_map(|c| c.binance_pair.map(ToOwned::to_owned))
        .collect();

    for custom in &assets_cfg.custom_crypto {
        let sym = custom.symbol.trim().to_ascii_uppercase();
        if sym.is_empty() || disabled.contains(&sym) {
            continue;
        }
        let pair = format!("{sym}USDT");
        if !pairs.contains(&pair) {
            pairs.push(pair);
        }
    }

    let chunk_symbols: Vec<Vec<String>> = pairs
        .chunks(BINANCE_CHUNK_SIZE)
        .filter(|chunk| !chunk.is_empty())
        .map(|chunk| chunk.iter().map(|p| symbol_for_binance_pair(p)).collect())
        .collect();
    let urls = build_binance_chunk_urls(&pairs);
    if urls.is_empty() {
        return Err(SourceError::Empty {
            source_id: SourceId::BinanceVision,
        });
    }

    let mut set = tokio::task::JoinSet::new();
    for (chunk_idx, url) in urls.into_iter().enumerate() {
        let c = client.clone();
        set.spawn(async move {
            let res = fetch_text_with_retry(
                &c,
                SourceId::BinanceVision,
                &url,
                "application/json",
                None,
                timeout,
                MAX_UPSTREAM_JSON_BYTES,
            )
            .await;
            (chunk_idx, res)
        });
    }

    let mut all_assets = Vec::with_capacity(pairs.len());
    let mut last_err: Option<SourceError> = None;
    let mut failed_chunks = 0usize;
    let mut chunk_succeeded = vec![false; chunk_symbols.len()];
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((chunk_idx, Ok(HttpTextOutcome::Ok { body, .. }))) => {
                match parse_binance_vision_json_with_config(
                    &body,
                    usdt_median_toman,
                    Some(now_unix),
                    assets_cfg,
                ) {
                    Ok(mut chunk_assets) => {
                        chunk_succeeded[chunk_idx] = true;
                        all_assets.append(&mut chunk_assets);
                    }
                    Err(err) => {
                        failed_chunks += 1;
                        last_err = Some(err);
                    }
                }
            }
            Ok((chunk_idx, Ok(HttpTextOutcome::NotModified))) => {
                chunk_succeeded[chunk_idx] = true;
            }
            Ok((_chunk_idx, Err(err))) => {
                failed_chunks += 1;
                last_err = Some(err);
            }
            Err(join_err) => {
                failed_chunks += 1;
                last_err = Some(SourceError::Transport {
                    source_id: SourceId::BinanceVision,
                    message: format!("binance chunk task failed: {join_err}"),
                });
            }
        }
    }

    if all_assets.is_empty() {
        return Err(last_err.unwrap_or(SourceError::Empty {
            source_id: SourceId::BinanceVision,
        }));
    }

    let mut failed_symbols = Vec::new();
    for (idx, &succeeded) in chunk_succeeded.iter().enumerate() {
        if !succeeded {
            failed_symbols.extend(chunk_symbols[idx].iter().cloned());
        }
    }

    // Preserve deterministic catalog order (BTC, ETH, BNB, SOL, ... then custom watchlist).
    sort_crypto_assets(&mut all_assets);
    let partial_error = if failed_chunks > 0 {
        Some(last_err.map_or_else(
            || format!("{failed_chunks} binance chunk(s) failed"),
            |e| format!("{failed_chunks} binance chunk(s) failed: {e}"),
        ))
    } else {
        None
    };

    Ok(BinanceFetchOutcome {
        assets: all_assets,
        partial_error,
        failed_symbols,
    })
}

/// Pure deterministic parser for Binance Vision `/api/v3/ticker/24hr`.
pub fn parse_binance_vision_json(
    body: &str,
    usdt_median_toman: i64,
) -> Result<Vec<CryptoAsset>, SourceError> {
    parse_binance_vision_json_with_config(
        body,
        usdt_median_toman,
        None,
        &AssetsRuntimeConfig::default(),
    )
}

fn parse_positive_f64(raw: &str) -> Option<f64> {
    let v = raw.trim().parse::<f64>().ok()?;
    if v.is_finite() && v > 0.0 {
        Some(v)
    } else {
        None
    }
}

/// Pure deterministic parser rejecting `BREAK`/halted tickers (`closeTime` > 15m old or `quoteVolume <= 0`).
pub fn parse_binance_vision_json_with_config(
    body: &str,
    usdt_median_toman: i64,
    now_unix: Option<i64>,
    assets_cfg: &AssetsRuntimeConfig,
) -> Result<Vec<CryptoAsset>, SourceError> {
    let tickers: Vec<BinanceTicker> =
        serde_json::from_str(body).map_err(|e| SourceError::Parse {
            source_id: SourceId::BinanceVision,
            message: e.to_string(),
        })?;

    let now_ms = now_unix.map(|s| s.saturating_mul(1_000));
    let mut out = Vec::with_capacity(tickers.len());

    for t in tickers {
        // Defensive `BREAK`/delisted ticker filter: reject frozen closeTime or zero 24h quoteVolume.
        if let (Some(now_m), Some(close_m)) = (now_ms, t.close_time)
            && close_m > 0
            && now_m.saturating_sub(close_m) > BINANCE_MAX_STALE_MS
        {
            continue;
        }
        if let Some(ref qv) = t.quote_volume
            && qv.parse::<f64>().is_ok_and(|v| v <= 0.0)
        {
            continue;
        }

        let meta = CRYPTO_CATALOG
            .iter()
            .find(|c| c.binance_pair == Some(t.symbol.as_str()))
            .map(|c| {
                (
                    c.symbol.to_owned(),
                    c.name_en.to_owned(),
                    c.name_fa.to_owned(),
                )
            })
            .or_else(|| {
                let sym = t.symbol.strip_suffix("USDT")?;
                assets_cfg
                    .custom_crypto
                    .iter()
                    .find(|c| c.symbol.eq_ignore_ascii_case(sym))
                    .map(|c| {
                        (
                            c.symbol.to_ascii_uppercase(),
                            c.name_en.clone(),
                            if c.name_fa.is_empty() {
                                c.name_en.clone()
                            } else {
                                c.name_fa.clone()
                            },
                        )
                    })
            });

        let Some((sym, name, name_fa)) = meta else {
            continue;
        };

        let Some(price_usd) = parse_positive_f64(&t.last_price) else {
            continue;
        };
        let micro_usd = parse_micro_usd(&t.last_price).unwrap_or(0);
        let price_toman = if usdt_median_toman > 0 {
            let raw = price_usd * (usdt_median_toman as f64);
            if raw.is_finite() && (0.0..=9_007_199_254_740_992.0).contains(&raw) {
                raw.round() as i64
            } else {
                ((i128::from(micro_usd) * i128::from(usdt_median_toman) + 500_000) / 1_000_000)
                    as i64
            }
        } else {
            0
        };

        out.push(CryptoAsset {
            symbol: sym,
            name,
            name_fa,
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
        let json = r#"{"current":{"geram18":{"p":"261,448,000","d":"1,200,000","dp":0.46,"dt":"high","t":"19:00"},"ons":{"p":"3,754.50","d":"12.0","dp":0.32,"dt":"low","t":"19:00"},"coin_blubber":{"p":"22,450,000","d":"0","dp":0,"dt":"","t":"19:00"},"price_dollar_rl":{"p":"2,980,000","d":"10,000","dp":0.34,"dt":"high","t":"19:00"}}}"#;
        let res = parse_tgju_ajax_json(json);
        assert!(res.is_ok());
        if let Ok((gold, fiat)) = res {
            assert_eq!(gold.len(), 3);
            assert_eq!(gold[0].price_toman, Some(26_144_800));
            assert_eq!(gold[1].price_usd, Some(3754.5));
            assert_eq!(gold[2].symbol, "SEKEE_BUBBLE");
            assert_eq!(gold[2].price_toman, Some(2_245_000));
            assert_eq!(fiat.len(), 1);
            assert_eq!(fiat[0].price_toman, Some(298_000));
        }
    }

    #[test]
    fn tgju_fiat_unit_multipliers_jpy_iqd_amd_krw_exact() {
        // Empirical live TGJU snapshot: ONLY price_jpy is per 100 units; IQD/AMD/KRW are per 1 unit!
        let json = r#"{"current":{
            "price_jpy":{"p":"1,825,090","d":"0","dp":0,"dt":"","t":"17 Azar"},
            "price_iqd":{"p":"1,876","d":"0","dp":0,"dt":"","t":"17 Azar"},
            "price_amd":{"p":"7,880","d":"0","dp":0,"dt":"","t":"17 Azar"},
            "price_krw":{"p":"2,227","d":"0","dp":0,"dt":"","t":"17 Azar"}
        }}"#;
        let res = parse_tgju_ajax_json(json);
        assert!(res.is_ok());
        if let Ok((_gold, fiat)) = res {
            let jpy = fiat.iter().find(|a| a.symbol == "JPY");
            assert!(jpy.is_some());
            if let Some(j) = jpy {
                // 1,825,090 IRR / 100 JPY = 18,250.9 IRR = 1,825.09 Toman per 1 JPY
                assert_eq!(j.unit_multiplier, 100);
                assert_eq!(j.price_toman, Some(1_825));
                assert_eq!(j.price_micro_toman, Some(1_825_090_000));
            }
            let iqd = fiat.iter().find(|a| a.symbol == "IQD");
            assert!(iqd.is_some());
            if let Some(i) = iqd {
                // 1,876 IRR / 1 IQD = 187.6 Toman per 1 IQD (NOT divided by 100!)
                assert_eq!(i.unit_multiplier, 1);
                assert_eq!(i.price_toman, Some(188));
                assert_eq!(i.price_micro_toman, Some(187_600_000));
            }
            let krw = fiat.iter().find(|a| a.symbol == "KRW");
            assert!(krw.is_some());
            if let Some(k) = krw {
                assert_eq!(k.unit_multiplier, 1);
                assert_eq!(k.price_micro_toman, Some(222_700_000));
            }
        }
    }

    #[test]
    fn parses_binance_vision_exact_micro_usd_to_toman_and_drops_break_stale_tickers() {
        let now_unix = 1_796_778_000i64;
        let fresh_ms = (now_unix - 10) * 1_000;
        let stale_ms = (now_unix - 86_400) * 1_000;
        let json = format!(
            r#"[
                {{"symbol":"BTCUSDT","lastPrice":"47258.84000000","priceChangePercent":"-0.412","highPrice":"48168.00","lowPrice":"47000.00","quoteVolume":"1234567.0","closeTime":{fresh_ms}}},
                {{"symbol":"SOLUSDT","lastPrice":"59.89","priceChangePercent":"0.0","highPrice":"60.0","lowPrice":"59.0","quoteVolume":"1000.0","closeTime":{stale_ms}}},
                {{"symbol":"ETHUSDT","lastPrice":"1430.27","priceChangePercent":"0.0","highPrice":"1450.0","lowPrice":"1400.0","quoteVolume":"0.00000000","closeTime":{fresh_ms}}}
            ]"#
        );
        let res = parse_binance_vision_json_with_config(
            &json,
            300_000,
            Some(now_unix),
            &AssetsRuntimeConfig::default(),
        );
        assert!(res.is_ok());
        if let Ok(items) = res {
            // Only BTCUSDT survives: SOLUSDT dropped for stale closeTime (>15m), ETHUSDT dropped for quoteVolume == 0!
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "BTC");
            assert_eq!(items[0].price_micro_usd, 47_258_840_000);
            assert_eq!(items[0].price_toman, 14_177_652_000);
        }
    }

    #[test]
    fn binance_chunk_urls_stay_at_or_below_20_symbols_for_weight_2() {
        let pairs: Vec<String> = CRYPTO_CATALOG
            .iter()
            .filter_map(|c| c.binance_pair.map(ToOwned::to_owned))
            .collect();
        assert_eq!(pairs.len(), 40);
        let urls = build_binance_chunk_urls(&pairs);
        assert_eq!(urls.len(), 2);
        for url in urls {
            let commas = url.matches(',').count();
            assert!(commas < BINANCE_CHUNK_SIZE);
        }
    }

    #[test]
    fn binance_vision_preserves_sub_cent_and_sub_micro_usd_precision() {
        let now_unix = 1_796_778_000i64;
        let fresh_ms = (now_unix - 10) * 1_000;
        let json_pepe = format!(
            r#"[
                {{"symbol":"PEPEUSDT","lastPrice":"0.00000649","priceChangePercent":"2.5","highPrice":"0.00000700","lowPrice":"0.00000600","quoteVolume":"5000000.0","closeTime":{fresh_ms}}}
            ]"#
        );
        let res = parse_binance_vision_json_with_config(
            &json_pepe,
            300_000,
            Some(now_unix),
            &AssetsRuntimeConfig::default(),
        );
        assert!(res.is_ok());
        if let Ok(items) = res {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "PEPE");
            assert!((items[0].price_usd - 0.000_006_49).abs() < 1e-12);
            assert_eq!(items[0].price_micro_usd, 6);
            assert_eq!(items[0].price_toman, 2);
        }

        // Sub-micro coin ($0.00000049, micro_usd rounds to 0) MUST be preserved, NOT dropped!
        let json_sub_micro = format!(
            r#"[
                {{"symbol":"PEPEUSDT","lastPrice":"0.00000049","priceChangePercent":"1.0","highPrice":"0.00000055","lowPrice":"0.00000045","quoteVolume":"100000.0","closeTime":{fresh_ms}}}
            ]"#
        );
        let res2 = parse_binance_vision_json_with_config(
            &json_sub_micro,
            300_000,
            Some(now_unix),
            &AssetsRuntimeConfig::default(),
        );
        assert!(res2.is_ok());
        if let Ok(items) = res2 {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].symbol, "PEPE");
            assert!((items[0].price_usd - 0.000_000_49).abs() < 1e-12);
            assert_eq!(items[0].price_micro_usd, 0);
        }
    }
}
