//! Pluggable multi-tier market data sources (`Tier-1 Direct`, `Tier-2 Aggregator`,
//! and `MarketFeed`) with pure-Rust `rustls` TLS and strict timeouts.

pub mod iran_direct;
pub mod markets;
pub mod tgju_html;

use std::time::Duration;

use reqwest::Client;
use thiserror::Error;

use crate::domain::{CryptoAsset, RawExchangeQuote, SourceId, TgjuAsset};

/// Shared HTTP `User-Agent` identifying `usdtapi` politely to upstream providers.
pub const USER_AGENT: &str = concat!(
    "usdtapi/",
    env!("CARGO_PKG_VERSION"),
    " (+https://github.com/FReak4L/usdtapi)"
);

/// Typed upstream fetch or parse failure.
#[derive(Debug, Error)]
pub enum SourceError {
    #[error("HTTP transport error for {source_id}: {message}")]
    Transport {
        source_id: SourceId,
        message: String,
    },
    #[error("HTTP status {status} from {source_id}")]
    HttpStatus { source_id: SourceId, status: u16 },
    #[error("Parse error for {source_id}: {message}")]
    Parse {
        source_id: SourceId,
        message: String,
    },
    #[error("Empty payload from {source_id}")]
    Empty { source_id: SourceId },
}

/// Outcome of polling an ETag-capable market feed.
#[derive(Debug, Clone)]
pub enum ConditionalFetch<T> {
    NotModified,
    Modified { data: T, etag: Option<String> },
}

/// Unified payload returned by any source fetch.
#[derive(Debug, Clone)]
pub enum SourcePayload {
    UsdtQuotes(Vec<RawExchangeQuote>),
    TgjuMarkets(ConditionalFetch<(Vec<TgjuAsset>, Vec<TgjuAsset>)>),
    CryptoAssets(Vec<CryptoAsset>),
}

/// Build the shared pure-`rustls` `reqwest::Client`.
///
/// Honors optional `UPSTREAM_PROXY_URL` exclusively from process environment
/// (never settable via Runtime Config API to eliminate SSRF).
pub fn build_http_client(upstream_proxy_url: Option<&str>) -> Result<Client, String> {
    let mut builder = Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(4))
        .timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(4)
        .gzip(true)
        .redirect(reqwest::redirect::Policy::limited(2));

    if let Some(proxy_url) = upstream_proxy_url
        && !proxy_url.trim().is_empty()
    {
        let proxy = reqwest::Proxy::all(proxy_url.trim())
            .map_err(|e| format!("invalid UPSTREAM_PROXY_URL: {e}"))?;
        builder = builder.proxy(proxy);
    } else {
        // Explicit no_proxy prevents unintended host env proxy leaks unless operator sets UPSTREAM_PROXY_URL.
        builder = builder.no_proxy();
    }

    builder
        .build()
        .map_err(|e| format!("failed to build rustls HTTP client: {e}"))
}

/// Dispatch a fetch for any built-in allowlisted [`SourceId`].
pub async fn fetch_source(
    client: &Client,
    source_id: SourceId,
    timeout: Duration,
    etag: Option<&str>,
    now_unix: i64,
    usdt_median_toman: i64,
) -> Result<SourcePayload, SourceError> {
    match source_id {
        SourceId::Nobitex => iran_direct::fetch_nobitex(client, timeout, now_unix)
            .await
            .map(SourcePayload::UsdtQuotes),
        SourceId::Wallex => iran_direct::fetch_wallex(client, timeout, now_unix)
            .await
            .map(SourcePayload::UsdtQuotes),
        SourceId::Bitpin => iran_direct::fetch_bitpin(client, timeout, now_unix)
            .await
            .map(SourcePayload::UsdtQuotes),
        SourceId::Ompfinex => iran_direct::fetch_ompfinex(client, timeout, now_unix)
            .await
            .map(SourcePayload::UsdtQuotes),
        SourceId::TgjuUsdt => tgju_html::fetch_tgju_usdt(client, timeout)
            .await
            .map(SourcePayload::UsdtQuotes),
        SourceId::TgjuMarket => markets::fetch_tgju_markets(client, timeout, etag)
            .await
            .map(SourcePayload::TgjuMarkets),
        SourceId::BinanceVision => {
            markets::fetch_binance_vision(client, timeout, usdt_median_toman)
                .await
                .map(SourcePayload::CryptoAssets)
        }
    }
}
