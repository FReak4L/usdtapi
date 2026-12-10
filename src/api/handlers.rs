#![allow(clippy::items_after_statements)]
//! HTTP handlers for all public market, converter, history, SSE, alert, admin,
//! observability, and documentation routes.

use std::net::SocketAddr;

use axum::Json;
use axum::extract::{ConnectInfo, Extension, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::alerts::{
    CreateAlertRequest, TriggeredAlert, deliver_webhook_with_retry, snapshot_asset_prices,
    validate_webhook_url,
};
use crate::api::AppState;
use crate::api::auth::{AdminActor, require_optional_bearer};
use crate::api::error::{ApiError, ApiJson, ApiPath, ApiQuery, ErrorCode};
use crate::api::flex::{csv_escape, csv_response};
use crate::api::ratelimit::extract_client_ip;
use crate::api::stream::{SseFilter, subscribe_sse};
use crate::config::{RuntimeConfig, RuntimeConfigPatch, SourcePatch, ValidationViolation};
use crate::convert::{ConversionMetric, ConvertError, convert_assets};
use crate::domain::{
    DataFreshness, MarketSnapshot, QuoteFlag, SnapshotDomain, SourceId, TrustedExchange,
};
use crate::jalali::{
    format_jalali_tehran, format_rfc3339_utc, is_valid_gregorian_day, now_unix_secs,
};
use crate::poller::{ManualPollResult, MarketStreamEvent};

/// Static `OpenAPI` 3.1.0 specification embedded directly into the binary (zero `utoipa` bloat).
pub const OPENAPI_JSON: &str = include_str!("../../openapi/openapi.json");

const SCALAR_DOCS_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>usdtapi — OpenAPI 3.1 Reference</title>
</head>
<body>
  <script id="api-reference" data-url="/openapi.json"></script>
  <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.25.120" crossorigin="anonymous"></script>
</body>
</html>"#;

/// Concise response metadata attached to market endpoints.
#[derive(Debug, Serialize)]
pub struct ResponseMeta {
    pub version: u64,
    pub fetched_at_utc: String,
    pub fetched_at_jalali: String,
    pub age_sec: i64,
    pub freshness: &'static str,
    pub source_status: &'static str,
    pub default_currency_unit: String,
    pub disclaimer: &'static str,
}

fn effective_domain_timestamp(snap: &MarketSnapshot, domain: SnapshotDomain) -> i64 {
    snap.domain_fetched_at_unix(domain)
        .unwrap_or(snap.fetched_at_unix)
}

pub(crate) fn build_meta(snap: &MarketSnapshot, cfg: &RuntimeConfig) -> ResponseMeta {
    build_meta_for_domain(snap, cfg, SnapshotDomain::Usdt)
}

pub(crate) fn build_meta_for_domain(
    snap: &MarketSnapshot,
    cfg: &RuntimeConfig,
    domain: SnapshotDomain,
) -> ResponseMeta {
    let now = now_unix_secs();
    let ts = effective_domain_timestamp(snap, domain);
    let age_sec = now.saturating_sub(ts).max(0);
    let freshness = snap
        .domain_freshness(domain, now, cfg.http.max_fresh_age_sec)
        .as_str();
    let source_status = snap.domain_source_status(domain);

    ResponseMeta {
        version: snap.version,
        fetched_at_utc: format_rfc3339_utc(ts),
        fetched_at_jalali: format_jalali_tehran(ts),
        age_sec,
        freshness,
        source_status,
        default_currency_unit: cfg.http.default_currency_unit.clone(),
        disclaimer: "Informational market aggregation only; not financial advice.",
    }
}

pub(crate) fn request_trace_id(headers: &HeaderMap) -> String {
    headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| format!("req_{}", now_unix_secs()), ToOwned::to_owned)
}

/// Deterministic FNV-1a 64-bit hash used to scope Weak `ETags` by route, query parameters,
/// snapshot state, and active config version (`CR-H6`).
fn fnv1a_64(input: &str) -> u64 {
    let mut hash = 0xCBF2_9CE4_8422_2325u64;
    for b in input.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01B3);
    }
    hash
}

fn scoped_weak_etag(
    scope: &str,
    domain: SnapshotDomain,
    snap: &MarketSnapshot,
    cfg: &RuntimeConfig,
) -> String {
    let base = snap.domain_etag(domain);
    let dom_ver = match domain {
        SnapshotDomain::All => snap.version,
        SnapshotDomain::Usdt => snap.usdt_version,
        SnapshotDomain::Crypto => snap.crypto_version,
        SnapshotDomain::Tgju => snap.tgju_version,
    };
    let combined = format!("{scope}|{base}|cfg{}", cfg.version);
    format!("W/\"v{dom_ver}-{:016x}\"", fnv1a_64(&combined))
}

fn attach_cache_and_freshness_headers(
    headers: &mut HeaderMap,
    etag: &str,
    domain: SnapshotDomain,
    snap: &MarketSnapshot,
    cfg: &RuntimeConfig,
) {
    let now = now_unix_secs();
    let ts = effective_domain_timestamp(snap, domain);
    let age = now.saturating_sub(ts).max(0);
    let freshness_enum = snap.domain_freshness(domain, now, cfg.http.max_fresh_age_sec);
    let cc = if freshness_enum == DataFreshness::Fresh {
        format!(
            "public, max-age={}, stale-while-revalidate={}",
            cfg.http.cache_max_age_sec, cfg.http.stale_while_revalidate_sec
        )
    } else {
        "no-cache".to_owned()
    };
    let src_status = snap.domain_source_status(domain);

    if let Ok(v) = HeaderValue::from_str(etag) {
        headers.insert(header::ETAG, v);
    }
    if let Ok(v) = HeaderValue::from_str(&cc) {
        headers.insert(header::CACHE_CONTROL, v);
    }
    if let Ok(v) = HeaderValue::from_str(&age.to_string()) {
        headers.insert(header::AGE, v);
    }
    headers.insert(
        "x-data-freshness",
        HeaderValue::from_static(freshness_enum.as_str()),
    );
    headers.insert("x-source-status", HeaderValue::from_static(src_status));
}

fn etag_matches(req_headers: &HeaderMap, etag: &str) -> bool {
    let Some(inm) = req_headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let target = etag.trim().trim_start_matches("W/");
    inm.split(',').any(|part| {
        let trimmed = part.trim().trim_start_matches("W/");
        trimmed == target || trimmed == "*"
    })
}

pub(crate) fn json_with_scoped_etag<T: Serialize>(
    scope: &str,
    domain: SnapshotDomain,
    req_headers: &HeaderMap,
    snap: &MarketSnapshot,
    cfg: &RuntimeConfig,
    payload: &T,
) -> Response {
    let etag = scoped_weak_etag(scope, domain, snap, cfg);
    if etag_matches(req_headers, &etag) {
        let mut res = StatusCode::NOT_MODIFIED.into_response();
        attach_cache_and_freshness_headers(res.headers_mut(), &etag, domain, snap, cfg);
        return res;
    }

    let mut res = Json(payload).into_response();
    attach_cache_and_freshness_headers(res.headers_mut(), &etag, domain, snap, cfg);
    res
}

// ---------------------------------------------------------------------------
// Public USDT Endpoints
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct UsdtSummaryQuery {
    pub allow_degraded: Option<bool>,
}

/// `GET /api/v1/usdt` — Clean aggregated USDT/IRT summary (supports `?allow_degraded=true`).
pub async fn get_usdt(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<UsdtSummaryQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "No USDT snapshot available yet; background pollers are warming up.",
            "/api/v1/usdt",
            trace_id,
        )
        .with_retry_after(5));
    };

    let allow_degraded = query.allow_degraded == Some(true);
    // Strict consistency with `/health/ready`: never return cacheable 200 OK when quorum is unmet
    // unless caller explicitly opts in with `?allow_degraded=true` (served with `Cache-Control: no-store`).
    if !usdt.stats.quorum_ok && !allow_degraded {
        return Err(ApiError::new(
            ErrorCode::QuorumNotMet,
            format!(
                "Only {} trusted exchanges passed quality checks; minimum required is {}.",
                usdt.stats.trusted_count, usdt.stats.min_trusted_required
            ),
            "/api/v1/usdt",
            trace_id,
        )
        .with_retry_after(15));
    }

    #[derive(Serialize)]
    struct UsdtSummaryResponse<'a> {
        meta: ResponseMeta,
        stats: &'a crate::domain::UsdtStats,
    }

    let body = UsdtSummaryResponse {
        meta: build_meta(&snap, &cfg),
        stats: &usdt.stats,
    };
    let mut res = json_with_scoped_etag(
        "usdt",
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    );
    if !usdt.stats.quorum_ok {
        res.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    Ok(res)
}

#[derive(Debug, Deserialize)]
pub struct ExchangesQuery {
    pub q: Option<String>,
    pub source: Option<String>,
    pub sort: Option<String>,
    pub order: Option<String>,
    pub include_delayed: Option<bool>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

/// `GET /api/v1/usdt/exchanges` — Filterable, sortable, paginated trusted exchange list.
pub async fn get_usdt_exchanges(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<ExchangesQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let limit = query.limit.unwrap_or(25);
    if !(1..=100).contains(&limit) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "limit must be between 1 and 100",
            "/api/v1/usdt/exchanges",
            trace_id,
        )
        .with_invalid_params(vec![ValidationViolation {
            field: "limit".to_owned(),
            reason: "must be in range 1..=100".to_owned(),
        }]));
    }
    let offset = query.offset.unwrap_or(0);
    let include_delayed = query.include_delayed.unwrap_or(true);
    let sort_key = query.sort.as_deref().unwrap_or("ask");
    if !matches!(sort_key, "ask" | "bid" | "stale" | "dev") {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "sort must be one of: ask, bid, stale, dev",
            "/api/v1/usdt/exchanges",
            trace_id,
        ));
    }
    let order = query.order.as_deref().unwrap_or("asc");
    if !matches!(order, "asc" | "desc") {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "order must be asc or desc",
            "/api/v1/usdt/exchanges",
            trace_id,
        ));
    }

    let source_filter = match query.source.as_deref() {
        Some(raw) => Some(SourceId::parse(raw).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidQueryParam,
                format!("unknown source filter '{raw}'"),
                "/api/v1/usdt/exchanges",
                trace_id.clone(),
            )
        })?),
        None => None,
    };

    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "USDT market data is warming up.",
            "/api/v1/usdt/exchanges",
            trace_id,
        )
        .with_retry_after(5));
    };

    let needle = query.q.as_deref().map(str::to_lowercase);
    let mut items: Vec<&TrustedExchange> = usdt
        .trusted
        .iter()
        .filter(|e| include_delayed || !e.flags.contains(&QuoteFlag::Delayed))
        .filter(|e| source_filter.is_none_or(|s| e.source == s))
        .filter(|e| {
            needle.as_ref().is_none_or(|q| {
                e.slug.contains(q.as_str()) || e.name.to_lowercase().contains(q.as_str())
            })
        })
        .collect();

    items.sort_by(|a, b| {
        let ord = match sort_key {
            "bid" => a.bid_toman.unwrap_or(0).cmp(&b.bid_toman.unwrap_or(0)),
            "stale" => a.stale_minutes.cmp(&b.stale_minutes),
            "dev" => a.dev_pct.total_cmp(&b.dev_pct),
            _ => a.ask_toman.cmp(&b.ask_toman),
        };
        if order == "desc" { ord.reverse() } else { ord }
    });

    let total = items.len();
    let page: Vec<&TrustedExchange> = items.into_iter().skip(offset).take(limit).collect();
    let has_more = offset + page.len() < total;

    #[derive(Serialize)]
    struct Pagination {
        limit: usize,
        offset: usize,
        total: usize,
        has_more: bool,
    }
    #[derive(Serialize)]
    struct ExchangesResponse<'a> {
        meta: ResponseMeta,
        pagination: Pagination,
        exchanges: Vec<&'a TrustedExchange>,
    }

    let scope = format!(
        "exchanges|q={}|src={}|sort={sort_key}|ord={order}|del={include_delayed}|lim={limit}|off={offset}",
        needle.as_deref().unwrap_or(""),
        source_filter.map_or("", SourceId::as_str),
    );

    let body = ExchangesResponse {
        meta: build_meta(&snap, &cfg),
        pagination: Pagination {
            limit,
            offset,
            total,
            has_more,
        },
        exchanges: page,
    };
    Ok(json_with_scoped_etag(
        &scope,
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

#[derive(Debug, Deserialize)]
pub struct TopQuery {
    pub n: Option<usize>,
}

/// `GET /api/v1/usdt/top` — Top N best buy (lowest ask) and best sell (highest bid) exchanges.
pub async fn get_usdt_top(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<TopQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let n = query.n.unwrap_or(5);
    if !(1..=25).contains(&n) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "n must be between 1 and 25",
            "/api/v1/usdt/top",
            trace_id,
        ));
    }

    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();
    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "USDT market data is warming up.",
            "/api/v1/usdt/top",
            trace_id,
        )
        .with_retry_after(5));
    };

    let mut best_buy: Vec<&TrustedExchange> = usdt.trusted.iter().collect();
    best_buy.sort_by_key(|e| e.ask_toman);
    best_buy.truncate(n);

    let mut best_sell: Vec<&TrustedExchange> = usdt
        .trusted
        .iter()
        .filter(|e| e.bid_toman.is_some())
        .collect();
    best_sell.sort_by_key(|a| std::cmp::Reverse(a.bid_toman.unwrap_or(0)));
    best_sell.truncate(n);

    #[derive(Serialize)]
    struct TopResponse<'a> {
        meta: ResponseMeta,
        best_buy: Vec<&'a TrustedExchange>,
        best_sell: Vec<&'a TrustedExchange>,
    }

    let scope = format!("top|n={n}");
    let body = TopResponse {
        meta: build_meta(&snap, &cfg),
        best_buy,
        best_sell,
    };
    Ok(json_with_scoped_etag(
        &scope,
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

/// `GET /api/v1/usdt/excluded` — Full quality transparency: rejected quotes, bad bids & thresholds.
pub async fn get_usdt_excluded(
    State(state): State<AppState>,
    req_headers: HeaderMap,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();
    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "USDT market data is warming up.",
            "/api/v1/usdt/excluded",
            trace_id,
        )
        .with_retry_after(5));
    };

    #[derive(Serialize)]
    struct ExcludedResponse<'a> {
        meta: ResponseMeta,
        thresholds: &'a crate::quality::QualityParams,
        mad_pct: f64,
        band_pct: f64,
        excluded: &'a [crate::domain::ExcludedExchange],
        bad_bids: &'a [crate::domain::BadBidExchange],
    }

    let body = ExcludedResponse {
        meta: build_meta(&snap, &cfg),
        thresholds: &cfg.quality,
        mad_pct: usdt.stats.mad_pct,
        band_pct: usdt.stats.band_pct,
        excluded: &usdt.excluded,
        bad_bids: &usdt.bad_bids,
    };
    Ok(json_with_scoped_etag(
        "excluded",
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

// ---------------------------------------------------------------------------
// Multi-Market Endpoints (Crypto, Gold/Coins, Forex)
// ---------------------------------------------------------------------------

/// `GET /api/v1/markets` — Unified all-in-one market dashboard.
pub async fn get_markets(State(state): State<AppState>, req_headers: HeaderMap) -> Response {
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    #[derive(Serialize)]
    struct MarketsResponse<'a> {
        meta: ResponseMeta,
        usdt: Option<&'a crate::domain::UsdtStats>,
        crypto: &'a [crate::domain::CryptoAsset],
        gold: &'a [crate::domain::TgjuAsset],
        fiat: &'a [crate::domain::TgjuAsset],
    }

    let body = MarketsResponse {
        meta: build_meta_for_domain(&snap, &cfg, SnapshotDomain::All),
        usdt: snap.usdt.as_ref().map(|u| &u.stats),
        crypto: &snap.crypto,
        gold: &snap.gold,
        fiat: &snap.fiat,
    };
    json_with_scoped_etag(
        "markets",
        SnapshotDomain::All,
        &req_headers,
        &snap,
        &cfg,
        &body,
    )
}

/// `GET /api/v1/markets/crypto`
pub async fn get_markets_crypto(State(state): State<AppState>, req_headers: HeaderMap) -> Response {
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    #[derive(Serialize)]
    struct CryptoResponse<'a> {
        meta: ResponseMeta,
        assets: &'a [crate::domain::CryptoAsset],
    }
    let body = CryptoResponse {
        meta: build_meta_for_domain(&snap, &cfg, SnapshotDomain::Crypto),
        assets: &snap.crypto,
    };
    json_with_scoped_etag(
        "markets-crypto",
        SnapshotDomain::Crypto,
        &req_headers,
        &snap,
        &cfg,
        &body,
    )
}

/// `GET /api/v1/markets/gold`
pub async fn get_markets_gold(State(state): State<AppState>, req_headers: HeaderMap) -> Response {
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    #[derive(Serialize)]
    struct GoldResponse<'a> {
        meta: ResponseMeta,
        assets: &'a [crate::domain::TgjuAsset],
    }
    let body = GoldResponse {
        meta: build_meta_for_domain(&snap, &cfg, SnapshotDomain::Tgju),
        assets: &snap.gold,
    };
    json_with_scoped_etag(
        "markets-gold",
        SnapshotDomain::Tgju,
        &req_headers,
        &snap,
        &cfg,
        &body,
    )
}

/// `GET /api/v1/markets/fiat`
pub async fn get_markets_fiat(State(state): State<AppState>, req_headers: HeaderMap) -> Response {
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    #[derive(Serialize)]
    struct FiatResponse<'a> {
        meta: ResponseMeta,
        assets: &'a [crate::domain::TgjuAsset],
    }
    let body = FiatResponse {
        meta: build_meta_for_domain(&snap, &cfg, SnapshotDomain::Tgju),
        assets: &snap.fiat,
    };
    json_with_scoped_etag(
        "markets-fiat",
        SnapshotDomain::Tgju,
        &req_headers,
        &snap,
        &cfg,
        &body,
    )
}

// ---------------------------------------------------------------------------
// Conversion Calculator & Historical Rollups
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct ConvertQuery {
    pub amount: f64,
    pub from: String,
    pub to: String,
    pub metric: Option<String>,
}

/// `GET /api/v1/convert?amount=100&from=USDT&to=IRT&metric=median`
pub async fn get_convert(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<ConvertQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let metric = match query.metric.as_deref() {
        Some(raw) => ConversionMetric::parse(raw).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidQueryParam,
                "metric must be one of: median, best_buy, best_sell, avg",
                "/api/v1/convert",
                trace_id.clone(),
            )
        })?,
        None => ConversionMetric::Median,
    };

    let snap = state.snapshot_rx.borrow().clone();
    let result = convert_assets(&snap, query.amount, &query.from, &query.to, metric).map_err(
        |err| match err {
            ConvertError::InvalidAmount => ApiError::new(
                ErrorCode::InvalidQueryParam,
                err.to_string(),
                "/api/v1/convert",
                trace_id,
            ),
            ConvertError::UnsupportedAsset(_) => ApiError::new(
                ErrorCode::UnsupportedAsset,
                err.to_string(),
                "/api/v1/convert",
                trace_id,
            ),
            ConvertError::MarketDataUnavailable(_) => ApiError::new(
                ErrorCode::UpstreamUnavailable,
                err.to_string(),
                "/api/v1/convert",
                trace_id,
            )
            .with_retry_after(10),
        },
    )?;

    Ok(Json(result).into_response())
}

#[derive(Debug, Deserialize)]
pub struct DailyQuery {
    pub days: Option<usize>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub format: Option<String>,
}

/// `GET /api/v1/history/daily?days=7&from=YYYY-MM-DD&to=YYYY-MM-DD&format=json|csv`
pub async fn get_history_daily(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<DailyQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let days = query.days.unwrap_or(7);
    if !(1..=365).contains(&days) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "days must be in range 1..=365",
            "/api/v1/history/daily",
            trace_id,
        ));
    }
    if let Some(ref f) = query.from
        && !is_valid_gregorian_day(f)
    {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "from must be a valid Gregorian date matching YYYY-MM-DD",
            "/api/v1/history/daily",
            trace_id,
        ));
    }
    if let Some(ref t) = query.to
        && !is_valid_gregorian_day(t)
    {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "to must be a valid Gregorian date matching YYYY-MM-DD",
            "/api/v1/history/daily",
            trace_id,
        ));
    }
    let fmt = query
        .format
        .as_deref()
        .unwrap_or("json")
        .to_ascii_lowercase();
    if fmt != "json" && fmt != "csv" {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "format must be one of: json, csv",
            "/api/v1/history/daily",
            trace_id,
        ));
    }

    let digest_hour = state.config_rx.borrow().http.digest_hour;
    let mut rollups = state.store.query_daily(days).await.map_err(|_| {
        ApiError::new(
            ErrorCode::InternalError,
            "Failed to query daily rollups.",
            "/api/v1/history/daily",
            trace_id,
        )
    })?;

    if let Some(ref from_d) = query.from {
        rollups.retain(|r| r.day_gregorian.as_str() >= from_d.as_str());
    }
    if let Some(ref to_d) = query.to {
        rollups.retain(|r| r.day_gregorian.as_str() <= to_d.as_str());
    }

    if fmt == "csv" {
        use std::fmt::Write;
        let mut csv = String::from(
            "day_gregorian,day_jalali,open_toman,high_toman,low_toman,close_toman,avg_toman,sample_count\n",
        );
        for r in &rollups {
            let _ = writeln!(
                csv,
                "{},{},{},{},{},{},{},{}",
                csv_escape(&r.day_gregorian),
                csv_escape(&r.day_jalali),
                r.open_toman,
                r.high_toman,
                r.low_toman,
                r.close_toman,
                r.avg_toman,
                r.sample_count
            );
        }
        return Ok(csv_response(csv, "usdtapi-daily.csv"));
    }

    #[derive(Serialize)]
    struct DailyResponse {
        days_requested: usize,
        count: usize,
        digest_hour_tehran: u8,
        daily: Vec<crate::domain::DailyRollup>,
    }

    let mut res = Json(DailyResponse {
        days_requested: days,
        count: rollups.len(),
        digest_hour_tehran: digest_hour,
        daily: rollups,
    })
    .into_response();
    res.headers_mut().insert(
        header::VARY,
        HeaderValue::from_static("Accept, Accept-Encoding"),
    );
    Ok(res)
}

#[derive(Debug, Deserialize)]
pub struct SamplesQuery {
    pub day: Option<String>,
    pub limit: Option<usize>,
    pub format: Option<String>,
}

/// `GET /api/v1/history/samples?day=YYYY-MM-DD&limit=100&format=json|csv`
pub async fn get_history_samples(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<SamplesQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let limit = query.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "limit must be in range 1..=500",
            "/api/v1/history/samples",
            trace_id,
        ));
    }
    if let Some(ref d) = query.day
        && !is_valid_gregorian_day(d)
    {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "day must be a valid Gregorian calendar date matching YYYY-MM-DD",
            "/api/v1/history/samples",
            trace_id,
        ));
    }
    let fmt = query
        .format
        .as_deref()
        .unwrap_or("json")
        .to_ascii_lowercase();
    if fmt != "json" && fmt != "csv" {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "format must be one of: json, csv",
            "/api/v1/history/samples",
            trace_id,
        ));
    }

    let samples = state
        .store
        .query_samples(query.day.clone(), limit)
        .await
        .map_err(|_| {
            ApiError::new(
                ErrorCode::InternalError,
                "Failed to query intraday samples.",
                "/api/v1/history/samples",
                trace_id,
            )
        })?;

    if fmt == "csv" {
        use std::fmt::Write;
        let mut csv = String::from(
            "ts_unix,ts_utc,ts_jalali,median_toman,best_buy_toman,best_sell_toman,trusted_count,mad_pct\n",
        );
        for s in &samples {
            let sell_str = s
                .best_sell_toman
                .map_or_else(String::new, |v| v.to_string());
            let _ = writeln!(
                csv,
                "{},{},{},{},{},{},{},{:.4}",
                s.ts_unix,
                csv_escape(&s.ts_utc),
                csv_escape(&s.ts_jalali),
                s.median_toman,
                s.best_buy_toman,
                sell_str,
                s.trusted_count,
                s.mad_pct
            );
        }
        return Ok(csv_response(csv, "usdtapi-samples.csv"));
    }

    #[derive(Serialize)]
    struct SamplesResponse {
        day: Option<String>,
        count: usize,
        samples: Vec<crate::domain::PriceSample>,
    }

    let mut res = Json(SamplesResponse {
        day: query.day,
        count: samples.len(),
        samples,
    })
    .into_response();
    res.headers_mut().insert(
        header::VARY,
        HeaderValue::from_static("Accept, Accept-Encoding"),
    );
    Ok(res)
}

// ---------------------------------------------------------------------------
// Real-Time Smart SSE Stream (`?events=`, `?min_delta_bps=`, `Last-Event-ID`)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct StreamQuery {
    pub events: Option<String>,
    pub min_delta_bps: Option<f64>,
}

/// `GET /api/v1/stream` — Zero-spawn bounded Server-Sent Events feed with replay & delta filter.
pub async fn get_stream(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<StreamQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let min_delta_bps = query.min_delta_bps.unwrap_or(0.0);
    if !min_delta_bps.is_finite() || !(0.0..=5000.0).contains(&min_delta_bps) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "min_delta_bps must be in range 0..=5000",
            "/api/v1/stream",
            trace_id,
        ));
    }

    let allowed_events = query.events.as_deref().map(|raw| {
        raw.split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
    });
    let filter = SseFilter {
        allowed_events: allowed_events.filter(|v| !v.is_empty()),
        min_delta_bps,
    };

    let max_clients = state.config_rx.borrow().http.max_sse_clients;

    // Subscribe to live broadcast BEFORE reading replay ring & current snapshot so zero
    // events published during replay can be missed (overlaps are deduplicated in MarketSseStream).
    let event_rx = state.poller.subscribe_events();

    let mut initial_events = Vec::new();
    let last_event_id = req_headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());

    if let Some(last_id) = last_event_id {
        initial_events.extend(state.poller.replay_events_since(last_id).await);
    }

    let snap = state.snapshot_rx.borrow().clone();
    let should_emit_snapshot = match last_event_id {
        None => true,
        // Avoid emitting a duplicate snapshot when the client is already at or beyond snap.version
        // or when replay_events_since already supplied missed updates.
        Some(last_id) => initial_events.is_empty() && snap.version > last_id,
    };
    if should_emit_snapshot {
        initial_events.push(MarketStreamEvent {
            event: "snapshot".to_owned(),
            version: snap.version,
            fetched_at_utc: snap.fetched_at_utc.clone(),
            median_toman: snap.usdt.as_ref().map(|u| u.stats.median_toman),
            best_buy_toman: snap.usdt.as_ref().map(|u| u.stats.best_buy_toman),
            best_sell_toman: snap.usdt.as_ref().and_then(|u| u.stats.best_sell_toman),
            trusted_count: snap.usdt.as_ref().map_or(0, |u| u.stats.trusted_count),
            quorum_ok: snap.usdt.as_ref().is_some_and(|u| u.stats.quorum_ok),
        });
    }

    let sse = subscribe_sse(
        event_rx,
        state.shutdown_rx.clone(),
        state.metrics.clone(),
        max_clients,
        initial_events,
        last_event_id.unwrap_or(0),
        filter,
    )
    .ok_or_else(|| {
        ApiError::new(
            ErrorCode::SseLimitReached,
            format!("Active SSE subscriber limit ({max_clients}) reached."),
            "/api/v1/stream",
            trace_id,
        )
        .with_retry_after(10)
    })?;

    Ok(sse.into_response())
}

// ---------------------------------------------------------------------------
// Alerts Endpoints (Pre-Authenticated by `admin_auth_middleware`)
// ---------------------------------------------------------------------------

/// `GET /api/v1/alerts`
pub async fn list_alerts(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let alerts = state.store.list_alerts().await.map_err(|_| {
        ApiError::new(
            ErrorCode::InternalError,
            "Failed to list alerts.",
            "/api/v1/alerts",
            trace_id,
        )
    })?;

    Ok(Json(serde_json::json!({ "count": alerts.len(), "alerts": alerts })).into_response())
}

/// `POST /api/v1/alerts`
pub async fn create_alert(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
    ApiJson(mut req): ApiJson<CreateAlertRequest>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);

    let cfg = state.config_rx.borrow().clone();
    let raw_asset = req.asset.trim();
    let canonical_asset = if raw_asset.is_empty() {
        "USDT".to_owned()
    } else if let Some(canon) = crate::catalog::resolve_builtin_symbol(raw_asset) {
        if matches!(canon, "IRT" | "IRR") {
            return Err(ApiError::new(
                ErrorCode::UnsupportedAsset,
                format!(
                    "'{canon}' is a quote currency unit and cannot be monitored as a price alert target."
                ),
                "/api/v1/alerts",
                trace_id,
            ));
        }
        canon.to_owned()
    } else {
        let up = raw_asset.to_ascii_uppercase();
        let is_custom = cfg
            .assets
            .custom_crypto
            .iter()
            .any(|c| c.symbol.eq_ignore_ascii_case(&up))
            || cfg
                .assets
                .custom_tgju
                .iter()
                .any(|t| t.symbol.eq_ignore_ascii_case(&up));
        if is_custom {
            up
        } else {
            return Err(ApiError::new(
                ErrorCode::UnsupportedAsset,
                format!(
                    "Unsupported alert asset '{raw_asset}'. Use a built-in symbol (e.g. USDT, BTC, GERAM18, USD) or configured custom asset."
                ),
                "/api/v1/alerts",
                trace_id,
            ));
        }
    };
    req.asset = canonical_asset;

    if req.target_toman <= 0 {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "target_toman must be strictly positive",
            "/api/v1/alerts",
            trace_id,
        ));
    }
    if !(30..=86_400).contains(&req.cooldown_sec) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "cooldown_sec must be in range 30..=86400",
            "/api/v1/alerts",
            trace_id,
        ));
    }
    if let Some(ref lbl) = req.label
        && lbl.trim().chars().count() > 64
    {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "label must not exceed 64 characters",
            "/api/v1/alerts",
            trace_id,
        ));
    }

    let validated_webhook = match req.webhook_url.as_deref() {
        Some(raw) if !raw.trim().is_empty() => {
            let valid = validate_webhook_url(raw).map_err(|reason| {
                ApiError::new(
                    ErrorCode::WebhookUrlBlocked,
                    reason,
                    "/api/v1/alerts",
                    trace_id.clone(),
                )
            })?;
            Some(valid)
        }
        _ => None,
    };

    let created = state
        .store
        .create_alert(req, validated_webhook)
        .await
        .map_err(|_| {
            ApiError::new(
                ErrorCode::InternalError,
                "Failed to persist alert.",
                "/api/v1/alerts",
                trace_id,
            )
        })?;

    Ok((StatusCode::CREATED, Json(created)).into_response())
}

/// `DELETE /api/v1/alerts/{id}`
pub async fn delete_alert(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let instance = format!("/api/v1/alerts/{id}");

    let deleted = state.store.delete_alert(id).await.map_err(|_| {
        ApiError::new(
            ErrorCode::InternalError,
            "Failed to delete alert.",
            &instance,
            trace_id.clone(),
        )
    })?;

    if !deleted {
        return Err(ApiError::new(
            ErrorCode::ResourceNotFound,
            format!("Alert {id} not found."),
            instance,
            trace_id,
        ));
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// `POST /api/v1/alerts/{id}/test` — Trigger a non-mutating synthetic test webhook delivery
/// (signed with HMAC-SHA256 when `USDTAPI_WEBHOOK_SECRET` is configured).
pub async fn test_alert(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let instance = format!("/api/v1/alerts/{id}/test");

    let Some(rule) = state.store.get_alert(id).await.map_err(|_| {
        ApiError::new(
            ErrorCode::InternalError,
            "Failed to load alert rule.",
            &instance,
            trace_id.clone(),
        )
    })?
    else {
        return Err(ApiError::new(
            ErrorCode::ResourceNotFound,
            format!("Alert {id} not found."),
            instance,
            trace_id,
        ));
    };

    let snap = state.snapshot_rx.borrow().clone();
    let observed_toman = if rule.asset.eq_ignore_ascii_case("USDT") {
        snap.usdt
            .as_ref()
            .and_then(|u| rule.metric.extract(&u.stats))
            .unwrap_or(rule.target_toman)
    } else {
        snapshot_asset_prices(&snap)
            .get(&rule.asset.to_ascii_uppercase())
            .copied()
            .unwrap_or(rule.target_toman)
    };

    let now = now_unix_secs();
    let synthetic = TriggeredAlert {
        alert_id: rule.id,
        label: rule.label.clone(),
        asset: rule.asset.clone(),
        metric: rule.metric,
        direction: rule.direction,
        target_toman: rule.target_toman,
        observed_toman,
        fired_at_unix: now,
        webhook_url: rule.webhook_url.clone(),
    };

    let has_webhook = rule.webhook_url.is_some();
    let secret = state.env.webhook_secret.as_deref();
    let signed = secret.is_some_and(|s| !s.is_empty());

    let delivered = if has_webhook {
        deliver_webhook_with_retry(
            &state.webhook_client,
            &synthetic,
            secret,
            "usdtapi.alert.test",
            1,
        )
        .await
    } else {
        false
    };

    Ok(Json(serde_json::json!({
        "alert_id": rule.id,
        "asset": rule.asset,
        "event": "usdtapi.alert.test",
        "has_webhook": has_webhook,
        "delivered": delivered,
        "signed": signed,
        "observed_toman": observed_toman,
        "fired_at_unix": now,
    }))
    .into_response())
}

// ---------------------------------------------------------------------------
// Hyper-Flexible Admin Runtime Configuration Endpoints (Pre-Authenticated)
// ---------------------------------------------------------------------------

/// `GET /api/v1/admin/config`
pub async fn admin_get_config(
    State(state): State<AppState>,
    Extension(_actor): Extension<AdminActor>,
) -> Response {
    let cfg = state.config_rx.borrow().clone();
    Json(cfg).into_response()
}

#[derive(Debug, Deserialize)]
pub struct PatchConfigQuery {
    pub dry_run: Option<bool>,
}

/// `PATCH /api/v1/admin/config` (supports `?dry_run=true`)
pub async fn admin_patch_config(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(AdminActor(actor)): Extension<AdminActor>,
    ApiQuery(query): ApiQuery<PatchConfigQuery>,
    ApiJson(patch): ApiJson<RuntimeConfigPatch>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);

    let _write_guard = state.config_write_lock.lock().await;
    let current = state.config_rx.borrow().clone();
    let candidate = current.apply_patch(&patch).map_err(|violations| {
        ApiError::new(
            ErrorCode::ConfigOutOfBounds,
            "One or more configuration fields violate compile-time safety bounds.",
            "/api/v1/admin/config",
            trace_id.clone(),
        )
        .with_invalid_params(violations)
    })?;

    if query.dry_run == Some(true) {
        return Ok(Json(serde_json::json!({
            "dry_run": true,
            "valid": true,
            "preview": candidate
        }))
        .into_response());
    }

    let patch_json = serde_json::to_string(&patch).unwrap_or_else(|_| "{}".to_owned());
    let saved = state
        .store
        .save_config(candidate, "patch".to_owned(), actor, patch_json)
        .await
        .map_err(|_| {
            ApiError::new(
                ErrorCode::InternalError,
                "Failed to persist configuration.",
                "/api/v1/admin/config",
                trace_id,
            )
        })?;

    publish_runtime_config(&state, saved.clone());
    Ok(Json(saved).into_response())
}

/// `POST /api/v1/admin/config/reset`
pub async fn admin_reset_config(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(AdminActor(actor)): Extension<AdminActor>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);

    let _write_guard = state.config_write_lock.lock().await;
    let cur_ver = state.config_rx.borrow().version;
    let fresh = RuntimeConfig {
        version: cur_ver.saturating_add(1),
        ..RuntimeConfig::default()
    };

    let saved = state
        .store
        .save_config(
            fresh,
            "reset".to_owned(),
            actor,
            r#"{"reset":true}"#.to_owned(),
        )
        .await
        .map_err(|_| {
            ApiError::new(
                ErrorCode::InternalError,
                "Failed to reset configuration.",
                "/api/v1/admin/config/reset",
                trace_id,
            )
        })?;

    publish_runtime_config(&state, saved.clone());
    Ok(Json(saved).into_response())
}

#[derive(Debug, Deserialize)]
pub struct RollbackQuery {
    pub version: Option<u64>,
}

/// `POST /api/v1/admin/config/rollback` (supports optional `?version=<N>`)
pub async fn admin_rollback_config(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(AdminActor(actor)): Extension<AdminActor>,
    ApiQuery(query): ApiQuery<RollbackQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);

    let _write_guard = state.config_write_lock.lock().await;
    let rolled = state
        .store
        .rollback_config(actor, query.version)
        .await
        .map_err(|err| match err {
            crate::storage::StorageError::NotFound => ApiError::new(
                ErrorCode::ResourceNotFound,
                "No previous configuration version available to roll back to.",
                "/api/v1/admin/config/rollback",
                trace_id,
            ),
            crate::storage::StorageError::InvalidConfig(detail) => ApiError::new(
                ErrorCode::ConfigOutOfBounds,
                detail,
                "/api/v1/admin/config/rollback",
                trace_id,
            ),
            _ => ApiError::new(
                ErrorCode::InternalError,
                "Failed to roll back configuration.",
                "/api/v1/admin/config/rollback",
                trace_id,
            ),
        })?;

    publish_runtime_config(&state, rolled.clone());
    Ok(Json(rolled).into_response())
}

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    pub limit: Option<usize>,
}

/// `GET /api/v1/admin/config/audit`
pub async fn admin_config_audit(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
    ApiQuery(query): ApiQuery<AuditQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "limit must be in range 1..=200",
            "/api/v1/admin/config/audit",
            trace_id,
        ));
    }

    let entries = state.store.list_config_audit(limit).await.map_err(|_| {
        ApiError::new(
            ErrorCode::InternalError,
            "Failed to read audit log.",
            "/api/v1/admin/config/audit",
            trace_id,
        )
    })?;

    Ok(Json(serde_json::json!({ "count": entries.len(), "entries": entries })).into_response())
}

/// `GET /api/v1/admin/sources`
pub async fn admin_list_sources(
    State(state): State<AppState>,
    Extension(_actor): Extension<AdminActor>,
) -> Response {
    let snap = state.snapshot_rx.borrow().clone();
    Json(serde_json::json!({ "sources": snap.sources })).into_response()
}

/// `PATCH /api/v1/admin/sources/{id}`
pub async fn admin_patch_source(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(AdminActor(actor)): Extension<AdminActor>,
    ApiPath(id_raw): ApiPath<String>,
    ApiJson(patch): ApiJson<SourcePatch>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let instance = format!("/api/v1/admin/sources/{id_raw}");

    let source_id = SourceId::parse(&id_raw).ok_or_else(|| {
        ApiError::new(
            ErrorCode::ResourceNotFound,
            format!("Unknown built-in source id '{id_raw}'."),
            &instance,
            trace_id.clone(),
        )
    })?;

    let _write_guard = state.config_write_lock.lock().await;
    let current = state.config_rx.borrow().clone();
    let candidate = current
        .apply_source_patch(source_id, &patch)
        .map_err(|violations| {
            ApiError::new(
                ErrorCode::ConfigOutOfBounds,
                "Source schedule violates compile-time safety bounds.",
                &instance,
                trace_id.clone(),
            )
            .with_invalid_params(violations)
        })?;

    let patch_json = serde_json::to_string(&patch).unwrap_or_else(|_| "{}".to_owned());
    let saved = state
        .store
        .save_config(
            candidate,
            format!("patch_source:{source_id}"),
            actor,
            patch_json,
        )
        .await
        .map_err(|_| {
            ApiError::new(
                ErrorCode::InternalError,
                "Failed to persist source schedule.",
                &instance,
                trace_id,
            )
        })?;

    publish_runtime_config(&state, saved.clone());
    Ok(Json(serde_json::json!({
        "source": source_id.as_str(),
        "version": saved.version,
        "schedule": saved.sources.get(source_id.as_str())
    }))
    .into_response())
}

/// `POST /api/v1/admin/poll` — Singleflight guarded manual refresh with cooldown.
pub async fn admin_trigger_poll(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    Extension(_actor): Extension<AdminActor>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);

    match state.poller.trigger_manual_poll().await {
        ManualPollResult::Completed {
            version,
            sources_polled,
        } => Ok(Json(serde_json::json!({
            "status": "completed",
            "version": version,
            "sources_polled": sources_polled
        }))
        .into_response()),
        ManualPollResult::InFlight => Err(ApiError::new(
            ErrorCode::PollInProgress,
            "A manual poll is already executing.",
            "/api/v1/admin/poll",
            trace_id,
        )
        .with_retry_after(5)),
        ManualPollResult::Cooldown { retry_after_sec } => Err(ApiError::new(
            ErrorCode::PollInProgress,
            format!("Manual poll cooldown active; retry after {retry_after_sec}s."),
            "/api/v1/admin/poll",
            trace_id,
        )
        .with_retry_after(retry_after_sec)),
    }
}

/// `GET /api/v1/admin/raw` — Unfiltered raw quotes currently held across all USDT connectors.
pub async fn admin_raw_quotes(
    State(state): State<AppState>,
    Extension(_actor): Extension<AdminActor>,
) -> Response {
    let raw = state.poller.raw_quotes().await;
    Json(serde_json::json!({ "count": raw.len(), "quotes": raw })).into_response()
}

fn publish_runtime_config(state: &AppState, cfg: RuntimeConfig) {
    let poller_settings = std::sync::Arc::new(cfg.to_poller_settings());
    let _ = state.config_tx.send(std::sync::Arc::new(cfg));
    let _ = state.poller_settings_tx.send(poller_settings);
}

// ---------------------------------------------------------------------------
// Health, Metrics & OpenAPI/Scalar Docs
// ---------------------------------------------------------------------------

/// `GET /health/live` — Always `200 OK` if HTTP runtime is responsive (never touches DB/upstreams).
pub async fn health_live() -> Response {
    let now = now_unix_secs();
    Json(serde_json::json!({
        "status": "alive",
        "version": crate::VERSION,
        "time_utc": format_rfc3339_utc(now),
        "time_jalali": format_jalali_tehran(now)
    }))
    .into_response()
}

/// `GET /health/ready` — `200 OK` when SQLite is readable AND a valid USDT snapshot exists; else `503`.
pub async fn health_ready(
    State(state): State<AppState>,
    req_headers: HeaderMap,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    if state.store.ping().await.is_err() {
        return Err(ApiError::new(
            ErrorCode::InternalError,
            "Embedded SQLite store is not responsive.",
            "/health/ready",
            trace_id,
        ));
    }

    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();
    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "No USDT snapshot available yet.",
            "/health/ready",
            trace_id,
        )
        .with_retry_after(5));
    };

    if !usdt.stats.quorum_ok {
        return Err(ApiError::new(
            ErrorCode::QuorumNotMet,
            format!(
                "Quorum degraded: {}/{} trusted exchanges.",
                usdt.stats.trusted_count, usdt.stats.min_trusted_required
            ),
            "/health/ready",
            trace_id,
        )
        .with_retry_after(15));
    }

    let now = now_unix_secs();
    Ok(Json(serde_json::json!({
        "status": "ready",
        "version": crate::VERSION,
        "snapshot_version": snap.version,
        "freshness": snap.freshness(now, cfg.http.max_fresh_age_sec).as_str(),
        "quorum_tier": usdt.stats.quorum_tier,
        "trusted_exchanges": usdt.stats.trusted_count
    }))
    .into_response())
}

/// `GET /metrics` — Prometheus Exposition Format `0.0.4` (optionally Bearer protected with brute-force lockout).
pub async fn get_metrics(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    if state.env.metrics_token.is_some() {
        let client_ip = extract_client_ip(
            peer.map(|Extension(ci)| ci.0.ip()),
            &req_headers,
            &state.env.trusted_proxies,
        );
        if let Some(retry_sec) = state.rate_limiter.check_auth_lockout(client_ip) {
            return Err(ApiError::new(
                ErrorCode::RateLimitExceeded,
                format!("Too many failed authentication attempts. Retry after {retry_sec}s."),
                "/metrics",
                trace_id,
            )
            .with_retry_after(retry_sec));
        }
        if let Err(err) = require_optional_bearer(
            &req_headers,
            state.env.metrics_token.as_deref(),
            "/metrics",
            &trace_id,
        ) {
            if err.code == ErrorCode::AuthMissingOrInvalid {
                state.rate_limiter.record_auth_failure(client_ip);
            }
            return Err(err);
        }
    }

    let snap = state.snapshot_rx.borrow().clone();
    let body = state.metrics.render_prometheus(&snap, now_unix_secs());
    let mut res = body.into_response();
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    Ok(res)
}

/// `GET /openapi.json` — Embedded `OpenAPI` 3.1.0 specification.
pub async fn get_openapi_json() -> Response {
    let mut res = OPENAPI_JSON.into_response();
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    res
}

/// `GET /docs` — Interactive Scalar `OpenAPI` 3.1 UI (pinned version + strict CSP).
pub async fn get_docs_html() -> Response {
    let mut res = Html(SCALAR_DOCS_HTML).into_response();
    res.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' https://cdn.jsdelivr.net; style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; font-src 'self' https://cdn.jsdelivr.net data:; connect-src 'self'; frame-ancestors 'none'",
        ),
    );
    res.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    res
}

/// Fallback handler returning RFC 9457 `404 RESOURCE_NOT_FOUND`.
pub async fn fallback_not_found(req_headers: HeaderMap, uri: axum::http::Uri) -> ApiError {
    ApiError::new(
        ErrorCode::ResourceNotFound,
        format!(
            "No route matches '{}'. See /docs or /openapi.json.",
            uri.path()
        ),
        uri.path().to_owned(),
        request_trace_id(&req_headers),
    )
}
