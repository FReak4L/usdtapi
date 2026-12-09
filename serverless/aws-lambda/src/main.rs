#![forbid(unsafe_code)]
//! AWS Lambda entrypoint for `usdtapi` (Function URLs with `RESPONSE_STREAM`,
//! API Gateway HTTP/REST APIs, and ALB).
//!
//! Serverless adaptations:
//! - Defaults `USDTAPI_DB_PATH` to `/tmp/usdtapi.db` (Lambda root FS is read-only).
//! - Extracts verified caller IP from Lambda [`RequestContext`] into Axum's
//!   [`ConnectInfo<SocketAddr>`] before `usdtapi::api::router::build_router` runs,
//!   isolating per-IP rate limiting and failed-auth lockouts across callers.
//! - Refreshes market snapshots lazily on-demand via [`MarketPoller::poll_due`]
//!   bounded by `USDTAPI_SERVERLESS_REFRESH_SEC` (`15..=600`, default `30`),
//!   skipping upstream calls entirely on warm hits and `/health/live`.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::extract::{ConnectInfo, Request, State};
use axum::middleware::{self, Next};
use axum::response::Response;
use lambda_http::request::RequestContext;
use lambda_http::{RequestExt, run_with_streaming_response};
use tokio::sync::{Mutex, broadcast, watch};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use usdtapi::alerts::build_webhook_client;
use usdtapi::api::AppState;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::build_router;
use usdtapi::config::EnvConfig;
use usdtapi::domain::MarketSnapshot;
use usdtapi::jalali::now_unix_secs;
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

const DEFAULT_LAMBDA_DB_PATH: &str = "/tmp/usdtapi.db";
const DEFAULT_REFRESH_SEC: i64 = 30;
const MIN_REFRESH_SEC: i64 = 15;
const MAX_REFRESH_SEC: i64 = 600;

#[derive(Debug, Clone)]
struct RefreshState {
    app: AppState,
    refresh_sec: i64,
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("usdtapi-lambda fatal error: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let mut env_cfg = EnvConfig::from_env()?;
    env_cfg.db_path = resolve_lambda_db_path(std::env::var("USDTAPI_DB_PATH").ok().as_deref());
    let refresh_sec = parse_refresh_sec(
        std::env::var("USDTAPI_SERVERLESS_REFRESH_SEC")
            .ok()
            .as_deref(),
    );

    init_tracing(&env_cfg.log_format);

    if env_cfg.admin_api_key.is_none() {
        warn!(
            "USDTAPI_ADMIN_API_KEY is unset; /api/v1/admin/* and /api/v1/alerts are fail-closed (403)"
        );
    }

    let store = Store::open(&env_cfg.db_path).map_err(|e| format!("sqlite init failed: {e}"))?;
    let runtime_cfg = store
        .load_config()
        .await
        .map_err(|e| format!("failed to load runtime config: {e}"))?;

    let client = build_http_client(env_cfg.upstream_proxy_url.as_deref())?;
    let webhook_client = build_webhook_client()?;

    let (snapshot_tx, snapshot_rx) =
        watch::channel(Arc::new(MarketSnapshot::empty(now_unix_secs())));
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(128);
    let (poller_settings_tx, poller_settings_rx) =
        watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    // Keep `_shutdown_tx` alive for the execution environment lifetime so SSE streams stay open.
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx,
        event_tx.clone(),
        poller_settings_rx,
    ));
    let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));
    let metrics = Arc::new(MetricsRegistry::new());

    let state = AppState {
        env: Arc::new(env_cfg),
        store: store.clone(),
        poller,
        snapshot_rx,
        event_tx,
        shutdown_rx,
        config_rx,
        config_tx,
        config_write_lock: Arc::new(Mutex::new(())),
        poller_settings_tx,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics,
        webhook_client,
    };

    let app = build_lambda_router(state, refresh_sec);
    info!(
        version = usdtapi::VERSION,
        refresh_sec, "usdtapi AWS Lambda runtime initialized"
    );

    let result = run_with_streaming_response(app)
        .await
        .map_err(|e| format!("lambda runtime error: {e}"));
    store.shutdown().await;
    result
}

/// Wrap `usdtapi`'s production router with Lambda client-IP extraction and lazy snapshot refresh.
fn build_lambda_router(state: AppState, refresh_sec: i64) -> Router {
    let refresh_ctx = RefreshState {
        app: state.clone(),
        refresh_sec,
    };

    build_router(state)
        .layer(middleware::from_fn_with_state(
            refresh_ctx,
            ensure_fresh_snapshot,
        ))
        .layer(middleware::from_fn(inject_lambda_client_ip))
}

/// Inject AWS-verified caller IP from Lambda [`RequestContext`] into [`ConnectInfo<SocketAddr>`]
/// before `usdtapi`'s rate limiter and auth-lockout middleware execute.
async fn inject_lambda_client_ip(mut req: Request, next: Next) -> Response {
    if let Some(ip) = extract_lambda_source_ip(&req) {
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(ip, 0)));
    }
    next.run(req).await
}

fn extract_lambda_source_ip(req: &Request) -> Option<IpAddr> {
    let raw = match req.request_context_ref()? {
        RequestContext::ApiGatewayV2(ctx) => ctx.http.source_ip.as_deref(),
        RequestContext::ApiGatewayV1(ctx) => ctx.identity.source_ip.as_deref(),
        _ => None,
    }?;
    raw.trim().parse::<IpAddr>().ok()
}

/// Lazily refresh market snapshots on cold starts or when the cached snapshot ages past
/// `refresh_sec`, relying on `MarketPoller`'s per-source `in_flight` guard and TTL.
async fn ensure_fresh_snapshot(
    State(ctx): State<RefreshState>,
    req: Request,
    next: Next,
) -> Response {
    if req.uri().path() != "/health/live" {
        let needs_refresh = {
            let snap = ctx.app.snapshot_rx.borrow().clone();
            snap.usdt.is_none()
                || now_unix_secs().saturating_sub(snap.fetched_at_unix) >= ctx.refresh_sec
        };
        if needs_refresh {
            let _ = ctx.app.poller.poll_due(false).await;
        }
    }
    next.run(req).await
}

fn resolve_lambda_db_path(env_val: Option<&str>) -> String {
    env_val
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| DEFAULT_LAMBDA_DB_PATH.to_owned(), ToOwned::to_owned)
}

fn parse_refresh_sec(raw: Option<&str>) -> i64 {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<i64>().ok())
        .map_or(DEFAULT_REFRESH_SEC, |secs| {
            secs.clamp(MIN_REFRESH_SEC, MAX_REFRESH_SEC)
        })
}

fn init_tracing(format: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("usdtapi=info,usdtapi_lambda=info,tower_http=info"));
    if format.eq_ignore_ascii_case("json") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    use std::net::Ipv4Addr;

    use axum::body::{Body, to_bytes};
    use axum::http::StatusCode;
    use lambda_http::aws_lambda_events::alb::AlbTargetGroupRequestContext;
    use lambda_http::aws_lambda_events::apigw::{
        ApiGatewayProxyRequestContext, ApiGatewayV2httpRequestContext,
    };
    use tower::ServiceExt;

    use usdtapi::config::RuntimeConfig;
    use usdtapi::domain::{RawExchangeQuote, SourceId, SourceTier};
    use usdtapi::jalali::{format_jalali_tehran, format_rfc3339_utc};
    use usdtapi::quality::{QualityParams, evaluate_usdt_quotes};

    struct TestHarness {
        app: Router,
        snapshot_rx: watch::Receiver<Arc<MarketSnapshot>>,
        _shutdown_tx: watch::Sender<bool>,
    }

    fn build_warm_test_harness(burst: u32, refresh_sec: i64) -> TestHarness {
        let now = now_unix_secs();
        let store = Store::open(":memory:").expect("in-memory sqlite");

        let mut runtime_cfg = RuntimeConfig::default();
        runtime_cfg.http.rate_limit_rpm = 60;
        runtime_cfg.http.rate_limit_burst = burst;

        let quotes = vec![
            RawExchangeQuote {
                slug: "nobitex".to_owned(),
                name: "نوبیتکس".to_owned(),
                source: SourceId::Nobitex,
                tier: SourceTier::Tier1Direct,
                ask_toman: 90_000,
                bid_toman: 89_900,
                high_toman: Some(91_000),
                low_toman: Some(89_000),
                change_24h_pct: Some(0.5),
                quoted_at_unix: Some(now - 5),
                url: "https://nobitex.ir/usdt/".to_owned(),
            },
            RawExchangeQuote {
                slug: "wallex".to_owned(),
                name: "والکس".to_owned(),
                source: SourceId::Wallex,
                tier: SourceTier::Tier1Direct,
                ask_toman: 90_100,
                bid_toman: 89_950,
                high_toman: Some(91_100),
                low_toman: Some(89_100),
                change_24h_pct: Some(0.4),
                quoted_at_unix: Some(now - 5),
                url: "https://wallex.ir/markets/usdt".to_owned(),
            },
            RawExchangeQuote {
                slug: "bitpin".to_owned(),
                name: "بیت‌پین".to_owned(),
                source: SourceId::Bitpin,
                tier: SourceTier::Tier1Direct,
                ask_toman: 90_200,
                bid_toman: 89_980,
                high_toman: None,
                low_toman: None,
                change_24h_pct: None,
                quoted_at_unix: Some(now - 5),
                url: "https://bitpin.ir/coin/USDT/".to_owned(),
            },
        ];

        let usdt_snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        let warm_snapshot = Arc::new(MarketSnapshot {
            version: 1,
            usdt_version: 1,
            crypto_version: 0,
            tgju_version: 0,
            fetched_at_unix: now,
            fetched_at_utc: format_rfc3339_utc(now),
            fetched_at_jalali: format_jalali_tehran(now),
            usdt: Some(Arc::new(usdt_snap)),
            crypto: Arc::from([]),
            gold: Arc::from([]),
            fiat: Arc::from([]),
            sources: Arc::from([]),
        });

        let (snapshot_tx, snapshot_rx) = watch::channel(warm_snapshot);
        let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(16);
        let (poller_settings_tx, poller_settings_rx) =
            watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));

        let client = build_http_client(Some("http://127.0.0.1:1")).expect("http client");
        let poller = Arc::new(MarketPoller::new(
            client,
            snapshot_tx,
            event_tx.clone(),
            poller_settings_rx,
        ));

        let env = EnvConfig {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 8080)),
            db_path: ":memory:".to_owned(),
            admin_api_key: None,
            metrics_token: None,
            webhook_secret: None,
            upstream_proxy_url: None,
            trusted_proxies: Vec::new(),
            log_format: "json".to_owned(),
            cors_origins: "*".to_owned(),
        };

        let state = AppState {
            env: Arc::new(env),
            store,
            poller,
            snapshot_rx: snapshot_rx.clone(),
            event_tx,
            shutdown_rx,
            config_rx,
            config_tx,
            config_write_lock: Arc::new(Mutex::new(())),
            poller_settings_tx,
            rate_limiter: Arc::new(RateLimiter::new()),
            metrics: Arc::new(MetricsRegistry::new()),
            webhook_client: build_webhook_client().expect("webhook client"),
        };

        TestHarness {
            app: build_lambda_router(state, refresh_sec),
            snapshot_rx,
            _shutdown_tx: shutdown_tx,
        }
    }

    fn v2_request_with_ip(uri: &str, ip: &str) -> Request {
        let mut ctx = ApiGatewayV2httpRequestContext::default();
        ctx.http.source_ip = Some(ip.to_owned());
        Request::builder()
            .uri(uri)
            .extension(RequestContext::ApiGatewayV2(ctx))
            .body(Body::empty())
            .expect("valid request")
    }

    #[tokio::test]
    async fn extract_source_ip_and_connect_info_isolate_rate_limit_buckets() {
        let harness = build_warm_test_harness(2, 60);

        // Exhaust caller A's burst bucket (2 allowed -> 3rd returns 429).
        for _ in 0..2 {
            let res = harness
                .app
                .clone()
                .oneshot(v2_request_with_ip("/api/v1/usdt", "198.51.100.10"))
                .await
                .expect("service ok");
            assert_eq!(res.status(), StatusCode::OK);
        }
        let throttled = harness
            .app
            .clone()
            .oneshot(v2_request_with_ip("/api/v1/usdt", "198.51.100.10"))
            .await
            .expect("service ok");
        assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);

        // Caller B has an independent bucket and is NOT affected by caller A's throttling.
        let caller_b = harness
            .app
            .clone()
            .oneshot(v2_request_with_ip("/api/v1/usdt", "198.51.100.20"))
            .await
            .expect("service ok");
        assert_eq!(caller_b.status(), StatusCode::OK);
        let rl_header = caller_b
            .headers()
            .get("ratelimit")
            .and_then(|v| v.to_str().ok())
            .expect("ratelimit header present");
        assert!(rl_header.contains("r=1"), "expected r=1, got {rl_header}");

        // Verify API Gateway v1 extraction and ALB fallback.
        let mut v1_ctx = ApiGatewayProxyRequestContext::default();
        v1_ctx.identity.source_ip = Some("203.0.113.42".to_owned());
        let v1_req = Request::builder()
            .uri("/api/v1/usdt")
            .extension(RequestContext::ApiGatewayV1(v1_ctx))
            .body(Body::empty())
            .expect("v1 req");
        assert_eq!(
            extract_lambda_source_ip(&v1_req),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)))
        );

        let alb_req = Request::builder()
            .uri("/api/v1/usdt")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb req");
        assert_eq!(extract_lambda_source_ip(&alb_req), None);
    }

    #[tokio::test]
    async fn warm_snapshot_skips_poll_and_serves_cached_usdt_in_memory() {
        let harness = build_warm_test_harness(30, 60);

        let live_res = harness
            .app
            .clone()
            .oneshot(v2_request_with_ip("/health/live", "198.51.100.1"))
            .await
            .expect("health live");
        assert_eq!(live_res.status(), StatusCode::OK);

        let usdt_res = harness
            .app
            .clone()
            .oneshot(v2_request_with_ip("/api/v1/usdt", "198.51.100.1"))
            .await
            .expect("usdt ok");
        assert_eq!(usdt_res.status(), StatusCode::OK);

        let body = to_bytes(usdt_res.into_body(), 64 * 1024)
            .await
            .expect("read body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid json");
        assert_eq!(json["stats"]["quorum_ok"], true);
        assert_eq!(json["stats"]["median_toman"], 90_100);
        // Snapshot version remained 1 -> warm path served strictly from memory without polling.
        assert_eq!(harness.snapshot_rx.borrow().version, 1);
    }

    #[test]
    fn refresh_interval_parser_clamps_bounds() {
        assert_eq!(parse_refresh_sec(None), 30);
        assert_eq!(parse_refresh_sec(Some("")), 30);
        assert_eq!(parse_refresh_sec(Some("invalid")), 30);
        assert_eq!(parse_refresh_sec(Some("5")), 15);
        assert_eq!(parse_refresh_sec(Some("-10")), 15);
        assert_eq!(parse_refresh_sec(Some("15")), 15);
        assert_eq!(parse_refresh_sec(Some("45")), 45);
        assert_eq!(parse_refresh_sec(Some("600")), 600);
        assert_eq!(parse_refresh_sec(Some("9999")), 600);

        assert_eq!(resolve_lambda_db_path(None), "/tmp/usdtapi.db");
        assert_eq!(resolve_lambda_db_path(Some("   ")), "/tmp/usdtapi.db");
        assert_eq!(
            resolve_lambda_db_path(Some("/mnt/efs/usdtapi.db")),
            "/mnt/efs/usdtapi.db"
        );
    }
}
