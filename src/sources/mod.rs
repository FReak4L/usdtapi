//! Pluggable multi-tier market data sources (`Tier-1 Direct`, `Tier-2 Aggregator`,
//! and `MarketFeed`) with pure-Rust `rustls` TLS, strict bounded reads, and zero redirects.

pub mod iran_direct;
pub mod markets;
pub mod tgju_html;

#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
use reqwest::{Client, Response};
use thiserror::Error;

#[cfg(feature = "server")]
use crate::config::AssetsRuntimeConfig;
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
    UsdtQuotes {
        quotes: Vec<RawExchangeQuote>,
        ton_toman: Option<i64>,
    },
    TgjuMarkets(ConditionalFetch<(Vec<TgjuAsset>, Vec<TgjuAsset>)>),
    CryptoAssets {
        assets: Vec<CryptoAsset>,
        partial_error: Option<String>,
        failed_symbols: Vec<String>,
    },
}

/// Build the shared pure-`rustls` `reqwest::Client`.
///
/// Disables automatic HTTP redirects (`Policy::none()`) to eliminate redirect-based SSRF,
/// and honors optional `UPSTREAM_PROXY_URL` exclusively from process environment.
#[cfg(feature = "server")]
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
#[cfg(feature = "server")]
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

/// Outcome of a unified HTTP text fetch with optional `ETag` and bounded body cap.
#[derive(Debug, Clone)]
pub enum HttpTextOutcome {
    NotModified,
    Ok { body: String, etag: Option<String> },
}

/// Unified HTTP GET runner for declarative connectors:
/// - Applies `Accept` + optional `If-None-Match` (`304 Not Modified`).
/// - Performs 1 short backoff retry on transient `502`/`503`/`504` responses while
///   strictly honoring the total `timeout` budget.
/// - Enforces [`read_bounded_text`] byte cap to defeat decompression bombs.
#[cfg(feature = "server")]
pub async fn fetch_text_with_retry(
    client: &Client,
    source_id: SourceId,
    url: &str,
    accept: &str,
    etag: Option<&str>,
    timeout: Duration,
    max_bytes: usize,
) -> Result<HttpTextOutcome, SourceError> {
    let deadline = tokio::time::Instant::now() + timeout;

    for attempt in 0..2u8 {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(SourceError::Transport {
                source_id,
                message: "timeout budget exhausted".to_owned(),
            });
        }

        let mut req = client
            .get(url)
            .header(reqwest::header::ACCEPT, accept)
            .timeout(remaining);
        if let Some(tag) = etag {
            req = req.header(reqwest::header::IF_NONE_MATCH, tag);
        }

        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                if attempt == 0 && e.is_connect() {
                    let pause = Duration::from_millis(200);
                    if deadline.saturating_duration_since(tokio::time::Instant::now()) > pause {
                        tokio::time::sleep(pause).await;
                        continue;
                    }
                }
                return Err(SourceError::Transport {
                    source_id,
                    message: e.to_string(),
                });
            }
        };

        let status = res.status().as_u16();
        if status == 304 {
            return Ok(HttpTextOutcome::NotModified);
        }
        if matches!(status, 502..=504) && attempt == 0 {
            let pause = Duration::from_millis(250);
            if deadline.saturating_duration_since(tokio::time::Instant::now()) > pause {
                tokio::time::sleep(pause).await;
                continue;
            }
        }
        if !res.status().is_success() {
            return Err(SourceError::HttpStatus { source_id, status });
        }

        let next_etag = res
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let body = read_bounded_text(res, source_id, max_bytes).await?;
        return Ok(HttpTextOutcome::Ok {
            body,
            etag: next_etag,
        });
    }

    Err(SourceError::Transport {
        source_id,
        message: "retry attempts exhausted".to_owned(),
    })
}

/// Dispatch a fetch for any built-in allowlisted [`SourceId`].
#[cfg(feature = "server")]
pub async fn fetch_source(
    client: &Client,
    source_id: SourceId,
    timeout: Duration,
    etag: Option<&str>,
    now_unix: i64,
    usdt_median_toman: i64,
    assets_cfg: &AssetsRuntimeConfig,
) -> Result<SourcePayload, SourceError> {
    match source_id {
        SourceId::TgjuUsdt => tgju_html::fetch_tgju_usdt(client, timeout)
            .await
            .map(|quotes| SourcePayload::UsdtQuotes {
                quotes,
                ton_toman: None,
            }),
        SourceId::TgjuMarket => markets::fetch_tgju_markets(client, timeout, etag, assets_cfg)
            .await
            .map(SourcePayload::TgjuMarkets),
        SourceId::BinanceVision => {
            markets::fetch_binance_vision(client, timeout, usdt_median_toman, now_unix, assets_cfg)
                .await
                .map(|outcome| SourcePayload::CryptoAssets {
                    assets: outcome.assets,
                    partial_error: outcome.partial_error,
                    failed_symbols: outcome.failed_symbols,
                })
        }
        tier1 => iran_direct::fetch_tier1(client, tier1, timeout, now_unix)
            .await
            .map(|out| SourcePayload::UsdtQuotes {
                quotes: out.quotes,
                ton_toman: out.ton_toman,
            }),
    }
}
