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
//!   gated strictly to public market routes and serialized via a singleflight
//!   mutex so warm hits, non-market endpoints, and concurrent cold callers stay safe.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::Method;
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
use usdtapi::api::ratelimit::{RateLimiter, extract_client_ip};
use usdtapi::api::router::build_router;
use usdtapi::config::{EnvConfig, IpNet, is_trusted_proxy};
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
    refresh_lock: Arc<Mutex<()>>,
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
    let alb_trusted_proxies = Arc::new(build_alb_trusted_proxies(&state.env.trusted_proxies));
    let refresh_ctx = RefreshState {
        app: state.clone(),
        refresh_sec,
        refresh_lock: Arc::new(Mutex::new(())),
    };

    build_router(state)
        .layer(middleware::from_fn_with_state(
            refresh_ctx,
            ensure_fresh_snapshot,
        ))
        .layer(middleware::from_fn_with_state(
            alb_trusted_proxies,
            inject_lambda_client_ip,
        ))
}

fn build_alb_trusted_proxies(configured: &[IpNet]) -> Vec<IpNet> {
    let mut trusted = configured.to_vec();
    for loopback in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ] {
        if !is_trusted_proxy(loopback, &trusted) {
            trusted.push(IpNet::from(loopback));
        }
    }
    trusted
}

/// Inject AWS-verified caller IP from Lambda [`RequestContext`] into [`ConnectInfo<SocketAddr>`]
/// before `usdtapi`'s rate limiter and auth-lockout middleware execute.
async fn inject_lambda_client_ip(
    State(alb_trusted_proxies): State<Arc<Vec<IpNet>>>,
    mut req: Request,
    next: Next,
) -> Response {
    if let Some(ip) = extract_lambda_source_ip(&req, &alb_trusted_proxies) {
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(ip, 0)));
    }
    next.run(req).await
}

fn extract_lambda_source_ip(req: &Request, alb_trusted_proxies: &[IpNet]) -> Option<IpAddr> {
    match req.request_context_ref()? {
        RequestContext::ApiGatewayV2(ctx) => ctx
            .http
            .source_ip
            .as_deref()
            .and_then(|raw| raw.trim().parse::<IpAddr>().ok()),
        RequestContext::ApiGatewayV1(ctx) => ctx
            .identity
            .source_ip
            .as_deref()
            .and_then(|raw| raw.trim().parse::<IpAddr>().ok()),
        RequestContext::Alb(_) => {
            let peer = IpAddr::V4(Ipv4Addr::LOCALHOST);
            let extracted = if is_trusted_proxy(peer, alb_trusted_proxies) {
                extract_client_ip(Some(peer), req.headers(), alb_trusted_proxies)
            } else {
                let with_loopback = build_alb_trusted_proxies(alb_trusted_proxies);
                extract_client_ip(Some(peer), req.headers(), &with_loopback)
            };
            (extracted != peer).then_some(extracted)
        }
        _ => None,
    }
}

/// Return `true` only for valid public market routes that consume snapshot data.
fn should_trigger_lazy_refresh(method: &Method, path: &str) -> bool {
    if *method == Method::POST {
        return path == "/api/v1/convert/batch";
    }
    if *method != Method::GET && *method != Method::HEAD {
        return false;
    }
    if matches!(
        path,
        "/api/v1/usdt"
            | "/api/v1/usdt/exchanges"
            | "/api/v1/usdt/top"
            | "/api/v1/usdt/excluded"
            | "/api/v1/usdt/validators"
            | "/api/v1/usdt/arbitrage"
            | "/api/v1/assets"
            | "/api/v1/markets"
            | "/api/v1/markets/crypto"
            | "/api/v1/markets/gold"
            | "/api/v1/markets/fiat"
            | "/api/v1/convert"
            | "/api/v1/history/daily"
            | "/api/v1/history/samples"
            | "/api/v1/stream"
    ) {
        return true;
    }
    if let Some(slug) = path.strip_prefix("/api/v1/usdt/exchanges/") {
        return !slug.is_empty() && !slug.contains('/');
    }
    if let Some(rest) = path.strip_prefix("/api/v1/markets/") {
        let mut parts = rest.split('/');
        return matches!(
            (parts.next(), parts.next(), parts.next()),
            (Some(cat), Some(sym), None) if !cat.is_empty() && !sym.is_empty()
        );
    }
    false
}

fn snapshot_needs_refresh(snap: &MarketSnapshot, now_unix: i64, refresh_sec: i64) -> bool {
    snap.version == 0
        || snap.usdt.is_none()
        || now_unix.saturating_sub(snap.fetched_at_unix) >= refresh_sec
}

/// Lazily refresh market snapshots on cold starts or when the cached snapshot ages past
/// `refresh_sec`, gated strictly to public market routes and serialized under a singleflight
/// mutex so concurrent cold requests do not race into spurious `503` responses.
async fn ensure_fresh_snapshot(
    State(ctx): State<RefreshState>,
    req: Request,
    next: Next,
) -> Response {
    if should_trigger_lazy_refresh(req.method(), req.uri().path()) {
        refresh_snapshot_if_stale(&ctx).await;
    }
    next.run(req).await
}

async fn refresh_snapshot_if_stale(ctx: &RefreshState) {
    if !snapshot_needs_refresh(
        &ctx.app.snapshot_rx.borrow(),
        now_unix_secs(),
        ctx.refresh_sec,
    ) {
        return;
    }

    let _guard = ctx.refresh_lock.lock().await;
    if !snapshot_needs_refresh(
        &ctx.app.snapshot_rx.borrow(),
        now_unix_secs(),
        ctx.refresh_sec,
    ) {
        return;
    }

    let _ = ctx.app.poller.poll_due(false).await;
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
            tgju_fetched_at_unix: None,
            crypto_fetched_at_unix: None,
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
        let alb_trusted = build_alb_trusted_proxies(&[]);
        let mut v1_ctx = ApiGatewayProxyRequestContext::default();
        v1_ctx.identity.source_ip = Some("203.0.113.42".to_owned());
        let v1_req = Request::builder()
            .uri("/api/v1/usdt")
            .extension(RequestContext::ApiGatewayV1(v1_ctx))
            .body(Body::empty())
            .expect("v1 req");
        assert_eq!(
            extract_lambda_source_ip(&v1_req, &alb_trusted),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)))
        );

        let alb_req = Request::builder()
            .uri("/api/v1/usdt")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb req");
        assert_eq!(extract_lambda_source_ip(&alb_req, &alb_trusted), None);
    }

    #[tokio::test]
    async fn alb_xff_extraction_handles_multi_header_trusted_proxies_and_rate_limit_isolation() {
        let trusted_cidr = build_alb_trusted_proxies(&[IpNet::parse("10.0.0.0/8").expect("cidr")]);

        // Rightmost non-trusted hop wins over client-spoofed leftmost IP.
        let alb_single = Request::builder()
            .uri("/api/v1/usdt")
            .header("x-forwarded-for", "1.2.3.4, 203.0.113.55")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb single");
        assert_eq!(
            extract_lambda_source_ip(&alb_single, &trusted_cidr),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 55)))
        );

        // Multi-header XFF: rightmost header wins and trusted proxy hops in 10.0.0.0/8 are skipped.
        let alb_multi = Request::builder()
            .uri("/api/v1/usdt")
            .header("x-forwarded-for", "1.1.1.1")
            .header("x-forwarded-for", "198.51.100.77, 10.20.30.40")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb multi");
        assert_eq!(
            extract_lambda_source_ip(&alb_multi, &trusted_cidr),
            Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 77)))
        );

        // Trusted-only XFF must never fall back to spoofable x-real-ip.
        let alb_trusted_only = Request::builder()
            .uri("/api/v1/usdt")
            .header("x-forwarded-for", "10.0.0.1, 127.0.0.1")
            .header("x-real-ip", "203.0.113.99")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb trusted only");
        assert_eq!(
            extract_lambda_source_ip(&alb_trusted_only, &trusted_cidr),
            None
        );

        // Without XFF, valid untrusted x-real-ip is accepted.
        let alb_xri = Request::builder()
            .uri("/api/v1/usdt")
            .header("x-real-ip", "203.0.113.88")
            .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
            .body(Body::empty())
            .expect("alb xri");
        assert_eq!(
            extract_lambda_source_ip(&alb_xri, &trusted_cidr),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 88)))
        );

        // End-to-end ALB traffic isolates per-IP rate limit buckets instead of collapsing to 127.0.0.1.
        let harness = build_warm_test_harness(1, 60);
        let alb_req = |xff: &str| {
            Request::builder()
                .uri("/api/v1/usdt")
                .header("x-forwarded-for", xff)
                .extension(RequestContext::Alb(AlbTargetGroupRequestContext::default()))
                .body(Body::empty())
                .expect("alb req")
        };
        let first_a = harness
            .app
            .clone()
            .oneshot(alb_req("198.51.100.11"))
            .await
            .expect("ok");
        assert_eq!(first_a.status(), StatusCode::OK);
        let second_a = harness
            .app
            .clone()
            .oneshot(alb_req("198.51.100.11"))
            .await
            .expect("ok");
        assert_eq!(second_a.status(), StatusCode::TOO_MANY_REQUESTS);
        let first_b = harness
            .app
            .clone()
            .oneshot(alb_req("198.51.100.22"))
            .await
            .expect("ok");
        assert_eq!(first_b.status(), StatusCode::OK);
    }

    #[test]
    fn should_trigger_lazy_refresh_gates_public_market_routes_strictly() {
        for path in [
            "/api/v1/usdt",
            "/api/v1/usdt/exchanges",
            "/api/v1/usdt/exchanges/nobitex",
            "/api/v1/usdt/top",
            "/api/v1/usdt/excluded",
            "/api/v1/usdt/validators",
            "/api/v1/usdt/arbitrage",
            "/api/v1/assets",
            "/api/v1/markets",
            "/api/v1/markets/crypto",
            "/api/v1/markets/gold",
            "/api/v1/markets/fiat",
            "/api/v1/markets/crypto/btc",
            "/api/v1/convert",
            "/api/v1/history/daily",
            "/api/v1/history/samples",
            "/api/v1/stream",
        ] {
            assert!(
                should_trigger_lazy_refresh(&Method::GET, path),
                "GET {path} should trigger lazy refresh"
            );
            assert!(
                should_trigger_lazy_refresh(&Method::HEAD, path),
                "HEAD {path} should trigger lazy refresh"
            );
            assert!(
                !should_trigger_lazy_refresh(&Method::POST, path),
                "POST {path} must not trigger lazy refresh"
            );
        }

        assert!(should_trigger_lazy_refresh(
            &Method::POST,
            "/api/v1/convert/batch"
        ));
        assert!(!should_trigger_lazy_refresh(
            &Method::GET,
            "/api/v1/convert/batch"
        ));
        assert!(!should_trigger_lazy_refresh(
            &Method::DELETE,
            "/api/v1/usdt"
        ));

        for blocked in [
            "/api/v1/admin/config",
            "/api/v1/admin/poll",
            "/api/v1/admin/raw",
            "/api/v1/alerts",
            "/api/v1/alerts/123",
            "/api/v1/alerts/123/test",
            "/health/live",
            "/health/ready",
            "/docs",
            "/openapi.json",
            "/metrics",
            "/",
            "/favicon.ico",
            "/api/v1/unknown",
            "/api/v1/usdt-evil",
            "/api/v1/usdt/exchanges/",
            "/api/v1/usdt/exchanges/nobitex/extra",
            "/api/v1/markets/crypto/btc/extra",
            "/api/v1/markets/unknown-single",
        ] {
            assert!(
                !should_trigger_lazy_refresh(&Method::GET, blocked),
                "GET {blocked} must never trigger lazy refresh"
            );
            assert!(
                !should_trigger_lazy_refresh(&Method::POST, blocked),
                "POST {blocked} must never trigger lazy refresh"
            );
        }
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
