//! Pluggable multi-tier market data sources (`Tier-1 Direct`, `Tier-2 Aggregator`,
//! and `MarketFeed`) with pure-Rust `rustls` TLS, strict bounded reads, and zero redirects.

pub mod iran_direct;
pub mod markets;
pub mod tgju_html;

use std::time::Duration;

use reqwest::{Client, Response};
use thiserror::Error;

use crate::domain::{CryptoAsset, RawExchangeQuote, SourceId, TgjuAsset};

/// Shared HTTP `User-Agent` identifying `usdtapi` politely to upstream providers.
pub const USER_AGENT: &str = concat!(
    "usdtapi/",
    env!("CARGO_PKG_VERSION"),
    " (+https://github.com/FReak4L/usdtapi)"
);

/// Maximum decompressed JSON payload accepted from direct exchange APIs (`2 MiB`).
pub const MAX_UPSTREAM_JSON_BYTES: usize = 2 * 1024 * 1024;

/// Maximum decompressed HTML payload accepted from TGJU (`2 MiB`).
pub const MAX_UPSTREAM_HTML_BYTES: usize = 2 * 1024 * 1024;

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
    #[error("Upstream payload exceeded {limit_bytes} bytes for {source_id}")]
    ResponseTooLarge {
        source_id: SourceId,
        limit_bytes: usize,
    },
    #[error("Parse error for {source_id}: {message}")]
    Parse {
        source_id: SourceId,
        message: String,
    },
    #[error("Empty payload from {source_id}")]
    Empty { source_id: SourceId },
}

/// Outcome of polling an `ETag`-capable market feed.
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
/// Disables automatic HTTP redirects (`Policy::none()`) to eliminate redirect-based SSRF,
/// and honors optional `UPSTREAM_PROXY_URL` exclusively from process environment.
pub fn build_http_client(upstream_proxy_url: Option<&str>) -> Result<Client, String> {
    let mut builder = Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(4))
        .timeout(Duration::from_secs(10))
        .pool_max_idle_per_host(4)
        .gzip(true)
        .redirect(reqwest::redirect::Policy::none());

    if let Some(proxy_url) = upstream_proxy_url
        && !proxy_url.trim().is_empty()
    {
        let proxy = reqwest::Proxy::all(proxy_url.trim())
            .map_err(|e| format!("invalid UPSTREAM_PROXY_URL: {e}"))?;
        builder = builder.proxy(proxy);
    } else {
        builder = builder.no_proxy();
    }

    builder
        .build()
        .map_err(|e| format!("failed to build rustls HTTP client: {e}"))
}

/// Read an upstream HTTP body with a strict decompressed byte cap, defeating
/// gzip decompression bombs and OOM `DoS` from malicious or misbehaving upstreams.
pub async fn read_bounded_text(
    mut res: Response,
    source_id: SourceId,
    max_bytes: usize,
) -> Result<String, SourceError> {
    if let Some(cl) = res.content_length()
        && cl > max_bytes as u64
    {
        return Err(SourceError::ResponseTooLarge {
            source_id,
            limit_bytes: max_bytes,
        });
    }

    let mut buf = Vec::with_capacity(max_bytes.min(64 * 1024));
    while let Some(chunk) = res.chunk().await.map_err(|e| SourceError::Transport {
        source_id,
        message: e.to_string(),
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(SourceError::ResponseTooLarge {
                source_id,
                limit_bytes: max_bytes,
            });
        }
        buf.extend_from_slice(&chunk);
    }

    String::from_utf8(buf).map_err(|e| SourceError::Parse {
        source_id,
        message: format!("invalid UTF-8 body: {e}"),
    })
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
