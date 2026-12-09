//! Axum 0.8 router assembly with pre-auth admin middleware, trusted-proxy `IpAddr`
//! rate limiting, RFC 9457 normalization (`405`/`408`/`413`/`500`), `SetSensitiveRequestHeadersLayer`,
//! and `INFO`-level HTTP tracing.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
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
use tower_http::sensitive_headers::SetSensitiveRequestHeadersLayer;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};

use crate::api::AppState;
use crate::api::auth::{AdminActor, require_admin_bearer};
use crate::api::error::{ApiError, ErrorCode};
use crate::api::flex;
use crate::api::handlers;
use crate::api::ratelimit::extract_client_ip;
use crate::jalali::now_unix_secs;

/// Canonical list of every HTTP route mounted by [`build_router`].
pub const REGISTERED_API_PATHS: &[&str] = &[
    "/api/v1/usdt",
    "/api/v1/usdt/exchanges",
    "/api/v1/usdt/exchanges/{slug}",
    "/api/v1/usdt/top",
    "/api/v1/usdt/excluded",
    "/api/v1/usdt/validators",
    "/api/v1/usdt/arbitrage",
    "/api/v1/assets",
    "/api/v1/markets",
    "/api/v1/markets/crypto",
    "/api/v1/markets/gold",
    "/api/v1/markets/fiat",
    "/api/v1/markets/{category}/{symbol}",
    "/api/v1/convert",
    "/api/v1/convert/batch",
    "/api/v1/history/daily",
    "/api/v1/history/samples",
    "/api/v1/stream",
    "/api/v1/alerts",
    "/api/v1/alerts/{id}",
    "/api/v1/alerts/{id}/test",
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

/// Construct the full production Axum [`Router`] with pre-auth middleware, RFC 9457 error
/// normalization, header redaction, and bounded rate limiting.
pub fn build_router(state: AppState) -> Router {
    let cors = build_cors_layer(&state.env.cors_origins);
    let x_request_id = HeaderName::from_static("x-request-id");

    // Protected admin + alerts sub-router: Bearer auth runs BEFORE Json/Query/Path extractors (`CR-H5`)!
    let protected_routes = Router::new()
        .route(
            "/api/v1/alerts",
            get(handlers::list_alerts).post(handlers::create_alert),
        )
        .route("/api/v1/alerts/{id}", delete(handlers::delete_alert))
        .route("/api/v1/alerts/{id}/test", post(handlers::test_alert))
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
        .layer(middleware::from_fn_with_state(
            state.clone(),
            admin_auth_middleware,
        ));

    Router::new()
        // Public USDT & Market API
        .route("/api/v1/usdt", get(handlers::get_usdt))
        .route("/api/v1/usdt/exchanges", get(handlers::get_usdt_exchanges))
        .route(
            "/api/v1/usdt/exchanges/{slug}",
            get(flex::get_usdt_exchange_detail),
        )
        .route("/api/v1/usdt/top", get(handlers::get_usdt_top))
        .route("/api/v1/usdt/excluded", get(handlers::get_usdt_excluded))
        .route("/api/v1/usdt/validators", get(flex::get_usdt_validators))
        .route("/api/v1/usdt/arbitrage", get(flex::get_usdt_arbitrage))
        .route("/api/v1/assets", get(flex::get_assets))
        .route("/api/v1/markets", get(handlers::get_markets))
        .route("/api/v1/markets/crypto", get(handlers::get_markets_crypto))
        .route("/api/v1/markets/gold", get(handlers::get_markets_gold))
        .route("/api/v1/markets/fiat", get(handlers::get_markets_fiat))
        .route(
            "/api/v1/markets/{category}/{symbol}",
            get(flex::get_market_asset),
        )
        .route("/api/v1/convert", get(handlers::get_convert))
        .route("/api/v1/convert/batch", post(flex::post_convert_batch))
        .route("/api/v1/history/daily", get(handlers::get_history_daily))
        .route(
            "/api/v1/history/samples",
            get(handlers::get_history_samples),
        )
        .route("/api/v1/stream", get(handlers::get_stream))
        // Ops & Docs
        .route("/health/live", get(handlers::health_live))
        .route("/health/ready", get(handlers::health_ready))
        .route("/metrics", get(handlers::get_metrics))
        .route("/openapi.json", get(handlers::get_openapi_json))
        .route("/docs", get(handlers::get_docs_html))
        .merge(protected_routes)
        .fallback(handlers::fallback_not_found)
        // Strict 16 KiB body cap + TimeoutLayer + CatchPanic INSIDE metrics & request-id layers!
        .layer(RequestBodyLimitLayer::new(16 * 1024))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(30),
        ))
        .layer(CatchPanicLayer::new())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            rate_limit_and_metrics_middleware,
        ))
        .layer(PropagateRequestIdLayer::new(x_request_id.clone()))
        .layer(SetRequestIdLayer::new(x_request_id, MonotonicRequestId))
        .layer(CompressionLayer::new())
        .layer(cors)
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(tracing::Level::INFO))
                .on_response(DefaultOnResponse::new().level(tracing::Level::INFO)),
        )
        // Redact Authorization & Cookie headers before TraceLayer can ever log them (`CR-L7`)
        .layer(SetSensitiveRequestHeadersLayer::new([
            header::AUTHORIZATION,
            header::COOKIE,
        ]))
        .with_state(state)
}

/// Pre-extractor admin Bearer auth middleware with failed-auth brute-force throttling (`CR-H5`, `CR-M18`).
async fn admin_auth_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    let instance = req.uri().path().to_owned();
    let trace_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| format!("req_{}", now_unix_secs()), ToOwned::to_owned);

    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let client_ip = extract_client_ip(peer, req.headers(), &state.env.trusted_proxies);

    if let Some(retry_sec) = state.rate_limiter.check_auth_lockout(client_ip) {
        return ApiError::new(
            ErrorCode::RateLimitExceeded,
            format!("Too many failed authentication attempts. Retry after {retry_sec}s."),
            instance,
            trace_id,
        )
        .with_retry_after(retry_sec)
        .into_response();
    }

    match require_admin_bearer(
        req.headers(),
        state.env.admin_api_key.as_deref(),
        &instance,
        &trace_id,
    ) {
        Ok(actor) => {
            req.extensions_mut().insert(AdminActor(actor));
            next.run(req).await
        }
        Err(err) => {
            if err.code == ErrorCode::AuthMissingOrInvalid {
                state.rate_limiter.record_auth_failure(client_ip);
            }
            err.into_response()
        }
    }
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

    let exempt = path == "/health/live" || path == "/health/ready";
    let decision = if exempt {
        None
    } else {
        let peer = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        let client_ip = extract_client_ip(peer, req.headers(), &state.env.trusted_proxies);
        let (rpm, burst) = {
            let cfg = state.config_rx.borrow();
            (cfg.http.rate_limit_rpm, cfg.http.rate_limit_burst)
        };
        let d = state.rate_limiter.check(client_ip, rpm, burst);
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

    // Normalize non-RFC-9457 middleware/framework rejections (405, 408, 413, 500) into Problem Details!
    let is_problem = res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/problem+json"));

    if !is_problem {
        res = match res.status() {
            StatusCode::PAYLOAD_TOO_LARGE => ApiError::new(
                ErrorCode::PayloadTooLarge,
                "Request body exceeds maximum allowed size of 16 KiB.",
                path,
                trace_id,
            )
            .into_response(),
            StatusCode::METHOD_NOT_ALLOWED => {
                // RFC 9110 §15.5.6: 405 Method Not Allowed MUST preserve the Allow header.
                let allow_vals: Vec<HeaderValue> = res
                    .headers()
                    .get_all(header::ALLOW)
                    .iter()
                    .cloned()
                    .collect();
                let mut problem = ApiError::new(
                    ErrorCode::MethodNotAllowed,
                    "HTTP method not allowed for this route.",
                    path,
                    trace_id,
                )
                .into_response();
                for val in allow_vals {
                    problem.headers_mut().append(header::ALLOW, val);
                }
                problem
            }
            StatusCode::REQUEST_TIMEOUT => ApiError::new(
                ErrorCode::RequestTimeout,
                "Request timed out after 30s.",
                path,
                trace_id,
            )
            .into_response(),
            StatusCode::INTERNAL_SERVER_ERROR => ApiError::new(
                ErrorCode::InternalError,
                "Internal server error.",
                path,
                trace_id,
            )
            .into_response(),
            _ => res,
        };
    }

    if let Some(d) = decision {
        attach_ratelimit_headers(res.headers_mut(), d);
    }
    res.headers_mut()
        .insert("x-api-version", HeaderValue::from_static("1"));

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
