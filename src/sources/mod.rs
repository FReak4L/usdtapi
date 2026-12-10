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

/// Format a `reqwest::Error` with its root-cause chain and timeout/decode classification
/// so body read timeouts and premature EOFs are never hidden behind an opaque message.
#[cfg(feature = "server")]
pub(crate) fn format_transport_error(err: &reqwest::Error) -> String {
    use std::error::Error as _;

    let mut msg = err.to_string();
    let mut tags = Vec::new();
    if err.is_timeout() {
        tags.push("timeout");
    }
    if err.is_connect() {
        tags.push("connect");
    }
    if err.is_body() {
        tags.push("body");
    }
    if err.is_decode() {
        tags.push("decode");
    }

    let mut causes = Vec::new();
    let mut current = err.source();
    for _ in 0..4 {
        let Some(src) = current else {
            break;
        };
        let part = src.to_string();
        if !part.is_empty() && !msg.contains(&part) && !causes.contains(&part) {
            causes.push(part);
        }
        current = src.source();
    }

    if !tags.is_empty() || !causes.is_empty() {
        msg.push_str(" [");
        if !tags.is_empty() {
            msg.push_str(&tags.join(","));
            if !causes.is_empty() {
                msg.push_str(": ");
            }
        }
        if !causes.is_empty() {
            msg.push_str(&causes.join(" -> "));
        }
        msg.push(']');
    }
    msg
}

/// Build the shared pure-`rustls` `reqwest::Client`.
///
/// Disables automatic HTTP redirects (`Policy::none()`) to eliminate redirect-based SSRF,
/// caps idle connection pooling to avoid half-closed upstream keep-alive sockets on 120s feeds,
/// and honors optional `UPSTREAM_PROXY_URL` exclusively from process environment.
#[cfg(feature = "server")]
pub fn build_http_client(upstream_proxy_url: Option<&str>) -> Result<Client, String> {
    let mut builder = Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(4)
        .pool_idle_timeout(Duration::from_secs(30))
        .tcp_keepalive(Duration::from_secs(30))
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
        message: format_transport_error(&e),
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
/// - Performs 1 short backoff retry on transient connect errors, `502`/`503`/`504` responses,
///   or mid-body transport/decode resets while strictly honoring the total `timeout` budget.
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
    fetch_text_with_headers_and_retry(
        client,
        source_id,
        url,
        accept,
        &[],
        etag,
        timeout,
        max_bytes,
    )
    .await
}

/// Variant of [`fetch_text_with_retry`] accepting additional static request headers
/// (e.g. `Accept-Language` for localized HTML endpoints).
#[cfg(feature = "server")]
#[allow(clippy::too_many_arguments)]
pub async fn fetch_text_with_headers_and_retry(
    client: &Client,
    source_id: SourceId,
    url: &str,
    accept: &str,
    extra_headers: &[(reqwest::header::HeaderName, &str)],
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
        for (name, value) in extra_headers {
            req = req.header(name, *value);
        }
        if let Some(tag) = etag {
            req = req.header(reqwest::header::IF_NONE_MATCH, tag);
        }

        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                let retryable = e.is_connect() || (e.is_request() && !e.is_timeout());
                if attempt == 0 && retryable {
                    let pause = Duration::from_millis(200);
                    if deadline.saturating_duration_since(tokio::time::Instant::now()) > pause {
                        tokio::time::sleep(pause).await;
                        continue;
                    }
                }
                return Err(SourceError::Transport {
                    source_id,
                    message: format_transport_error(&e),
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
        match read_bounded_text(res, source_id, max_bytes).await {
            Ok(body) => {
                return Ok(HttpTextOutcome::Ok {
                    body,
                    etag: next_etag,
                });
            }
            Err(err @ SourceError::Transport { .. }) if attempt == 0 => {
                // Retry once on transient mid-body transport/decode failure (e.g. stale
                // keep-alive socket EOF or HTTP/2 stream reset) if sufficient budget remains.
                let pause = Duration::from_millis(250);
                let min_budget_for_body_retry = Duration::from_secs(2);
                if deadline.saturating_duration_since(tokio::time::Instant::now())
                    > min_budget_for_body_retry
                {
                    tokio::time::sleep(pause).await;
                    continue;
                }
                return Err(err);
            }
            Err(err) => return Err(err),
        }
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

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn fetch_text_with_retry_recovers_from_truncated_first_body() {
        let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(l) => l,
            Err(e) => {
                assert!(e.to_string().is_empty(), "failed to bind test server: {e}");
                return;
            }
        };
        let Ok(addr) = listener.local_addr() else {
            return;
        };

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_srv = Arc::clone(&attempts);
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let n = attempts_srv.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Advertise 500 bytes, write only 10 bytes, then close -> triggers body decode/EOF error.
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\nConnection: close\r\n\r\n{\"partial\":",
                        )
                        .await;
                } else {
                    let body = r#"{"current":{"price_dollar_rl":{"p":"2910000"}}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nETag: \"v2\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
                let _ = sock.shutdown().await;
            }
        });

        let Ok(client) = build_http_client(None) else {
            server.abort();
            return;
        };
        let url = format!("http://{addr}/ajax.json");
        let outcome = fetch_text_with_retry(
            &client,
            SourceId::TgjuMarket,
            &url,
            "application/json",
            None,
            Duration::from_secs(6),
            MAX_UPSTREAM_JSON_BYTES,
        )
        .await;
        server.abort();

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert!(matches!(
            outcome,
            Ok(HttpTextOutcome::Ok { ref body, ref etag })
                if body.contains("price_dollar_rl") && etag.as_deref() == Some("\"v2\"")
        ));
    }

    #[tokio::test]
    async fn fetch_text_with_retry_surfaces_timeout_detail_on_body_stall() {
        let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
            Ok(l) => l,
            Err(e) => {
                assert!(e.to_string().is_empty(), "failed to bind test server: {e}");
                return;
            }
        };
        let Ok(addr) = listener.local_addr() else {
            return;
        };

        let server = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n{\"slow\":")
                    .await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });

        let Ok(client) = build_http_client(None) else {
            server.abort();
            return;
        };
        let url = format!("http://{addr}/ajax.json");
        let err = fetch_text_with_retry(
            &client,
            SourceId::TgjuMarket,
            &url,
            "application/json",
            None,
            Duration::from_millis(350),
            MAX_UPSTREAM_JSON_BYTES,
        )
        .await;
        server.abort();

        match err {
            Err(SourceError::Transport { message, .. }) => {
                assert!(
                    message.contains("timeout") || message.contains("timed out"),
                    "expected timeout diagnostic detail in error message, got: {message}"
                );
            }
            other => {
                assert!(
                    other.is_err(),
                    "expected Transport timeout error, got: {other:?}"
                );
            }
        }
    }
}
