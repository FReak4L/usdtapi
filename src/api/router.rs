//! Axum 0.8 router assembly, middleware stack (Request-ID, rate limit, latency metrics,
//! CORS, gzip compression, body limit, timeout, panic guard), and route registry.

use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::request_id::{
    MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer,
};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

use std::sync::atomic::{AtomicU64, Ordering};

use crate::api::AppState;
use crate::api::error::{ApiError, ErrorCode};
use crate::api::handlers;
use crate::jalali::now_unix_secs;

/// Canonical list of every HTTP route mounted by [`build_router`].
///
/// Verified against `openapi/openapi.json` by `tests/openapi_contract.rs` to make
/// documentation drift a compile/CI failure.
pub const REGISTERED_API_PATHS: &[&str] = &[
    "/api/v1/usdt",
    "/api/v1/usdt/exchanges",
    "/api/v1/usdt/top",
    "/api/v1/usdt/excluded",
    "/api/v1/markets",
    "/api/v1/markets/crypto",
    "/api/v1/markets/gold",
    "/api/v1/markets/fiat",
    "/api/v1/convert",
    "/api/v1/history/daily",
    "/api/v1/history/samples",
    "/api/v1/stream",
    "/api/v1/alerts",
    "/api/v1/alerts/{id}",
    "/api/v1/admin/config",
    "/api/v1/admin/config/reset",
    "/api/v1/admin/config/rollback",
    "/api/v1/admin/config/audit",
    "/api/v1/admin/sources",
    "/api/v1/admin/sources/{id}",
    "/api/v1/admin/poll",
    "/api/v1/admin/raw",
    "/health/live",
    "/health/ready",
    "/metrics",
    "/openapi.json",
    "/docs",
];

static REQ_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy)]
struct MonotonicRequestId;

impl MakeRequestId for MonotonicRequestId {
    fn make_request_id<B>(&mut self, _request: &Request<B>) -> Option<RequestId> {
        let seq = REQ_COUNTER.fetch_add(1, Ordering::Relaxed);
        let id = format!("req_{:x}_{seq:06x}", now_unix_secs());
        HeaderValue::from_str(&id).ok().map(RequestId::new)
    }
}

/// Construct the full production Axum [`Router`] with all security & observability layers.
pub fn build_router(state: AppState) -> Router {
    let cors = build_cors_layer(&state.env.cors_origins);
    let x_request_id = HeaderName::from_static("x-request-id");

    Router::new()
        // Public USDT & Market API
        .route("/api/v1/usdt", get(handlers::get_usdt))
        .route("/api/v1/usdt/exchanges", get(handlers::get_usdt_exchanges))
        .route("/api/v1/usdt/top", get(handlers::get_usdt_top))
        .route("/api/v1/usdt/excluded", get(handlers::get_usdt_excluded))
        .route("/api/v1/markets", get(handlers::get_markets))
        .route("/api/v1/markets/crypto", get(handlers::get_markets_crypto))
        .route("/api/v1/markets/gold", get(handlers::get_markets_gold))
        .route("/api/v1/markets/fiat", get(handlers::get_markets_fiat))
        .route("/api/v1/convert", get(handlers::get_convert))
        .route("/api/v1/history/daily", get(handlers::get_history_daily))
        .route(
            "/api/v1/history/samples",
            get(handlers::get_history_samples),
        )
        .route("/api/v1/stream", get(handlers::get_stream))
        // Alerts (Admin Bearer protected)
        .route(
            "/api/v1/alerts",
            get(handlers::list_alerts).post(handlers::create_alert),
        )
        .route("/api/v1/alerts/{id}", delete(handlers::delete_alert))
        // Hyper-Flexible Admin Runtime Config (Fail-Closed Bearer protected)
        .route(
            "/api/v1/admin/config",
            get(handlers::admin_get_config).patch(handlers::admin_patch_config),
        )
        .route(
            "/api/v1/admin/config/reset",
            post(handlers::admin_reset_config),
        )
        .route(
            "/api/v1/admin/config/rollback",
            post(handlers::admin_rollback_config),
        )
        .route(
            "/api/v1/admin/config/audit",
            get(handlers::admin_config_audit),
        )
        .route("/api/v1/admin/sources", get(handlers::admin_list_sources))
        .route(
            "/api/v1/admin/sources/{id}",
            patch(handlers::admin_patch_source),
        )
        .route("/api/v1/admin/poll", post(handlers::admin_trigger_poll))
        .route("/api/v1/admin/raw", get(handlers::admin_raw_quotes))
        // Ops & Docs
        .route("/health/live", get(handlers::health_live))
        .route("/health/ready", get(handlers::health_ready))
        .route("/metrics", get(handlers::get_metrics))
        .route("/openapi.json", get(handlers::get_openapi_json))
        .route("/docs", get(handlers::get_docs_html))
        .fallback(handlers::fallback_not_found)
        // Strict 16 KiB body limit on write routes -> 413 Payload Too Large
        .layer(RequestBodyLimitLayer::new(16 * 1024))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_and_metrics_middleware,
        ))
        .layer(PropagateRequestIdLayer::new(x_request_id.clone()))
        .layer(SetRequestIdLayer::new(x_request_id, MonotonicRequestId))
        .layer(CompressionLayer::new())
        .layer(cors)
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(30),
        ))
        .layer(TraceLayer::new_for_http())
        .layer(CatchPanicLayer::new())
        .with_state(state)
}

async fn rate_limit_and_metrics_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let path = req.uri().path().to_owned();
    let trace_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| "req_unknown".to_owned(), ToOwned::to_owned);

    // Exempt lightweight liveness/readiness probes from client rate limiting
    let exempt = path == "/health/live" || path == "/health/ready";
    let decision = if exempt {
        None
    } else {
        let client_key = extract_client_key(&req);
        let (rpm, burst) = {
            let cfg = state.config.read().await;
            (cfg.http.rate_limit_rpm, cfg.http.rate_limit_burst)
        };
        let d = state.rate_limiter.check(&client_key, rpm, burst);
        if !d.allowed {
            let mut res = ApiError::new(
                ErrorCode::RateLimitExceeded,
                format!(
                    "Rate limit exceeded ({rpm} req/min). Retry after {}s.",
                    d.reset_sec
                ),
                path,
                trace_id,
            )
            .with_retry_after(d.reset_sec)
            .into_response();
            attach_ratelimit_headers(res.headers_mut(), d);
            state
                .metrics
                .observe_http(res.status().as_u16(), started.elapsed().as_secs_f64());
            return res;
        }
        Some(d)
    };

    let mut res = next.run(req).await;

    // Normalize Axum's plain 413 body limit rejection into RFC 9457 Problem Details
    if res.status() == StatusCode::PAYLOAD_TOO_LARGE
        && res
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_none_or(|ct| !ct.starts_with("application/problem+json"))
    {
        res = ApiError::new(
            ErrorCode::PayloadTooLarge,
            "Request body exceeds maximum allowed size of 16 KiB.",
            path,
            trace_id,
        )
        .into_response();
    }

    if let Some(d) = decision {
        attach_ratelimit_headers(res.headers_mut(), d);
    }

    state
        .metrics
        .observe_http(res.status().as_u16(), started.elapsed().as_secs_f64());
    res
}

fn attach_ratelimit_headers(
    headers: &mut axum::http::HeaderMap,
    d: crate::api::ratelimit::RateLimitDecision,
) {
    if let Ok(v) = HeaderValue::from_str(&d.policy_header()) {
        headers.insert("ratelimit-policy", v);
    }
    if let Ok(v) = HeaderValue::from_str(&d.state_header()) {
        headers.insert("ratelimit", v);
    }
}

fn extract_client_key(req: &Request) -> String {
    if let Some(xff) = req
        .headers()
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        && let Some(first) = xff.split(',').next().map(str::trim)
        && !first.is_empty()
    {
        return first.to_owned();
    }
    if let Some(xri) = req.headers().get("x-real-ip").and_then(|v| v.to_str().ok())
        && !xri.trim().is_empty()
    {
        return xri.trim().to_owned();
    }
    "direct-client".to_owned()
}

fn build_cors_layer(origins: &str) -> CorsLayer {
    let base = CorsLayer::new()
        .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::DELETE])
        .allow_headers(Any);
    if origins.trim() == "*" {
        base.allow_origin(Any)
    } else {
        let parsed: Vec<HeaderValue> = origins
            .split(',')
            .filter_map(|s| HeaderValue::from_str(s.trim()).ok())
            .collect();
        if parsed.is_empty() {
            base.allow_origin(Any)
        } else {
            base.allow_origin(parsed)
        }
    }
}
