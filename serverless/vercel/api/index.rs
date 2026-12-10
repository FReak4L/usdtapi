#![forbid(unsafe_code)]
//! Vercel Rust Fluid Compute entrypoint for `usdtapi`.
//!
//! Bootstraps `AppState` once per Fluid Compute instance, injects the true
//! client IP from Vercel edge headers into `ConnectInfo<SocketAddr>`, lazily
//! refreshes stale/empty market snapshots under a singleflight lock, and runs
//! the Axum router behind [`vercel_runtime::axum::VercelLayer`].

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use axum::Router;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, Method};
use axum::middleware::{self, Next};
use axum::response::Response;
use tokio::sync::{Mutex, broadcast, watch};
use tower::ServiceBuilder;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use vercel_runtime::axum::VercelLayer;

use usdtapi::alerts::build_webhook_client;
use usdtapi::api::AppState;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::build_router;
use usdtapi::config::{EnvConfig, IpNet, is_trusted_proxy};
use usdtapi::domain::MarketSnapshot;
use usdtapi::jalali::now_unix_secs;
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

const DEFAULT_VERCEL_DB_PATH: &str = "/tmp/usdtapi.db";
const DEFAULT_REFRESH_SEC: u64 = 30;
const MIN_REFRESH_SEC: u64 = 15;
const MAX_REFRESH_SEC: u64 = 600;

#[derive(Clone)]
struct VercelContext {
    state: AppState,
    refresh_sec: u64,
    refresh_lock: Arc<Mutex<()>>,
}

#[tokio::main]
async fn main() -> Result<(), vercel_runtime::Error> {
    let env_cfg = load_vercel_env_config().map_err(vercel_runtime::Error::from)?;
    init_tracing(&env_cfg.log_format);

    if env_cfg.admin_api_key.is_none() {
        warn!(
            "USDTAPI_ADMIN_API_KEY is unset; /api/v1/admin/* and /api/v1/alerts are fail-closed (403)"
        );
    }

    let refresh_sec = parse_refresh_sec(
        std::env::var("USDTAPI_SERVERLESS_REFRESH_SEC")
            .ok()
            .as_deref(),
    );
    let (state, shutdown_tx) = bootstrap_state(env_cfg)
        .await
        .map_err(vercel_runtime::Error::from)?;
    let store = state.store.clone();
    let router = build_vercel_router(state, refresh_sec);

    info!(
        version = usdtapi::VERSION,
        refresh_sec, "usdtapi Vercel Fluid Compute runtime initialized"
    );

    let app = ServiceBuilder::new()
        .layer(VercelLayer::new())
        .service(router);

    let result = vercel_runtime::run(app).await;
    let _ = shutdown_tx.send(true);
    store.shutdown().await;
    result
}

/// Parse `USDTAPI_SERVERLESS_REFRESH_SEC`, clamping valid values to `15..=600` (default `30`).
fn parse_refresh_sec(raw: Option<&str>) -> u64 {
    raw.and_then(|s| s.trim().parse::<u64>().ok())
        .map_or(DEFAULT_REFRESH_SEC, |secs| {
            secs.clamp(MIN_REFRESH_SEC, MAX_REFRESH_SEC)
        })
}

fn load_vercel_env_config() -> Result<EnvConfig, String> {
    let mut cfg = EnvConfig::from_env()?;

    let has_custom_db = std::env::var("USDTAPI_DB_PATH").is_ok_and(|v| !v.trim().is_empty());
    if !has_custom_db {
        DEFAULT_VERCEL_DB_PATH.clone_into(&mut cfg.db_path);
    }

    let has_custom_log = std::env::var("USDTAPI_LOG_FORMAT").is_ok_and(|v| !v.trim().is_empty());
    if !has_custom_log {
        "json".clone_into(&mut cfg.log_format);
    }

    for loopback in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ] {
        if !is_trusted_proxy(loopback, &cfg.trusted_proxies) {
            cfg.trusted_proxies.push(IpNet::from(loopback));
        }
    }

    Ok(cfg)
}

async fn bootstrap_state(env_cfg: EnvConfig) -> Result<(AppState, watch::Sender<bool>), String> {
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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));

    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx,
        event_tx.clone(),
        poller_settings_rx,
    ));

    let state = AppState {
        env: Arc::new(env_cfg),
        store,
        poller,
        snapshot_rx,
        event_tx,
        shutdown_rx,
        config_rx,
        config_tx,
        config_write_lock: Arc::new(Mutex::new(())),
        poller_settings_tx,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics: Arc::new(MetricsRegistry::new()),
        webhook_client,
    };

    Ok((state, shutdown_tx))
}

fn build_vercel_router(state: AppState, refresh_sec: u64) -> Router {
    let ctx = VercelContext {
        state: state.clone(),
        refresh_sec,
        refresh_lock: Arc::new(Mutex::new(())),
    };
    build_router(state).layer(middleware::from_fn_with_state(ctx, vercel_middleware))
}

async fn vercel_middleware(
    State(ctx): State<VercelContext>,
    mut req: Request,
    next: Next,
) -> Response {
    let client_ip = extract_vercel_client_ip(req.headers(), &ctx.state.env.trusted_proxies);
    req.extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(client_ip, 0)));

    if should_trigger_lazy_refresh(req.method(), req.uri().path()) {
        ensure_fresh_snapshot(&ctx).await;
    }

    next.run(req).await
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

async fn ensure_fresh_snapshot(ctx: &VercelContext) {
    if !snapshot_needs_refresh(
        &ctx.state.snapshot_rx.borrow(),
        now_unix_secs(),
        ctx.refresh_sec,
    ) {
        return;
    }

    let _guard = ctx.refresh_lock.lock().await;
    if !snapshot_needs_refresh(
        &ctx.state.snapshot_rx.borrow(),
        now_unix_secs(),
        ctx.refresh_sec,
    ) {
        return;
    }

    let _ = ctx.state.poller.poll_due(false).await;
}

fn snapshot_needs_refresh(snap: &MarketSnapshot, now_unix: i64, refresh_sec: u64) -> bool {
    snap.version == 0
        || snap.usdt.is_none()
        || now_unix.saturating_sub(snap.fetched_at_unix)
            >= i64::try_from(refresh_sec).unwrap_or(MAX_REFRESH_SEC as i64)
}

fn extract_vercel_client_ip(headers: &HeaderMap, trusted_proxies: &[IpNet]) -> IpAddr {
    if headers.contains_key("x-vercel-forwarded-for") {
        return parse_forwarded_header(headers, "x-vercel-forwarded-for", trusted_proxies)
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    }
    if headers.contains_key("x-forwarded-for") {
        return parse_forwarded_header(headers, "x-forwarded-for", trusted_proxies)
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    }
    if let Some(ip) = headers
        .get_all("x-real-ip")
        .iter()
        .next_back()
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<IpAddr>().ok())
        .filter(|ip| !is_trusted_proxy(*ip, trusted_proxies))
    {
        return ip;
    }
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

fn parse_forwarded_header(
    headers: &HeaderMap,
    name: &str,
    trusted_proxies: &[IpNet],
) -> Option<IpAddr> {
    let vals: Vec<_> = headers.get_all(name).iter().collect();
    for val in vals.into_iter().rev() {
        for token in val.as_bytes().split(|&b| b == b',').rev() {
            if let Ok(candidate) = std::str::from_utf8(token)
                && let Ok(ip) = candidate.trim().parse::<IpAddr>()
                && !is_trusted_proxy(ip, trusted_proxies)
            {
                return Some(ip);
            }
        }
    }
    None
}

fn init_tracing(format: &str) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("usdtapi=info,tower_http=info"));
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
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::StatusCode;
    use tower::ServiceExt;
    use usdtapi::config::RuntimeConfig;
    use usdtapi::domain::{RawExchangeQuote, SourceId, SourceTier};
    use usdtapi::jalali::{format_jalali_tehran, format_rfc3339_utc};
    use usdtapi::quality::{QualityParams, evaluate_usdt_quotes};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn test_quote(slug: &str, source: SourceId, ask: i64, bid: i64, now: i64) -> RawExchangeQuote {
        RawExchangeQuote {
            slug: slug.to_owned(),
            name: slug.to_owned(),
            source,
            tier: SourceTier::Tier1Direct,
            ask_toman: ask,
            bid_toman: bid,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: Some(now - 5),
            url: format!("https://{slug}.ir/usdt"),
        }
    }

    fn warm_test_state(
        burst: u32,
    ) -> Result<(AppState, watch::Sender<bool>), Box<dyn std::error::Error>> {
        let now = now_unix_secs();
        let store = Store::open(":memory:")?;
        let mut runtime_cfg = RuntimeConfig::default();
        runtime_cfg.http.rate_limit_rpm = 60;
        runtime_cfg.http.rate_limit_burst = burst;

        let quotes = vec![
            test_quote("nobitex", SourceId::Nobitex, 297_650, 297_600, now),
            test_quote("wallex", SourceId::Wallex, 298_000, 297_900, now),
            test_quote("bitpin", SourceId::Bitpin, 297_800, 0, now),
        ];

        let usdt_snap = evaluate_usdt_quotes(quotes, &QualityParams::default(), now, None);
        let snap = MarketSnapshot {
            version: 1,
            usdt_version: 1,
            crypto_version: 1,
            tgju_version: 1,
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
        };

        let (snapshot_tx, snapshot_rx) = watch::channel(Arc::new(snap));
        let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(16);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (poller_settings_tx, poller_settings_rx) =
            watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
        let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));
        let client = build_http_client(None)?;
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
            trusted_proxies: vec![
                IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                IpNet::from(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            ],
            log_format: "json".to_owned(),
            cors_origins: "*".to_owned(),
        };

        let state = AppState {
            env: Arc::new(env),
            store,
            poller,
            snapshot_rx,
            event_tx,
            shutdown_rx,
            config_rx,
            config_tx,
            config_write_lock: Arc::new(Mutex::new(())),
            poller_settings_tx,
            rate_limiter: Arc::new(RateLimiter::new()),
            metrics: Arc::new(MetricsRegistry::new()),
            webhook_client: build_webhook_client()?,
        };

        Ok((state, shutdown_tx))
    }

    async fn get_with_ip(
        app: Router,
        uri: &str,
        forwarded_for: Option<&str>,
    ) -> Result<Response, Box<dyn std::error::Error>> {
        let mut builder = axum::http::Request::builder().uri(uri);
        if let Some(ip) = forwarded_for {
            builder = builder.header("x-vercel-forwarded-for", ip);
        }
        Ok(app.oneshot(builder.body(Body::empty())?).await?)
    }

    #[tokio::test]
    async fn distinct_vercel_forwarded_ips_get_independent_rate_limit_buckets() -> TestResult {
        let (state, _shutdown_tx) = warm_test_state(1)?;
        let store = state.store.clone();
        let app = build_vercel_router(state, DEFAULT_REFRESH_SEC);

        let alpha_first = get_with_ip(app.clone(), "/api/v1/usdt", Some("203.0.113.10")).await?;
        assert_eq!(alpha_first.status(), StatusCode::OK);

        let alpha_second = get_with_ip(app.clone(), "/api/v1/usdt", Some("203.0.113.10")).await?;
        assert_eq!(alpha_second.status(), StatusCode::TOO_MANY_REQUESTS);

        // Distinct client IP must receive its own untouched token bucket (no 127.0.0.1 collapse).
        let beta_first = get_with_ip(app, "/api/v1/usdt", Some("198.51.100.20")).await?;
        assert_eq!(beta_first.status(), StatusCode::OK);

        store.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn warm_snapshot_serves_health_and_usdt_without_upstream_fetch() -> TestResult {
        let (state, _shutdown_tx) = warm_test_state(10)?;
        let store = state.store.clone();
        let mut watch_rx = state.snapshot_rx.clone();
        let _ = watch_rx.borrow_and_update();
        let app = build_vercel_router(state, DEFAULT_REFRESH_SEC);

        let live_response = get_with_ip(app.clone(), "/health/live", None).await?;
        assert_eq!(live_response.status(), StatusCode::OK);

        let usdt_response = get_with_ip(app.clone(), "/api/v1/usdt", Some("203.0.113.42")).await?;
        assert_eq!(usdt_response.status(), StatusCode::OK);
        assert!(
            !watch_rx.has_changed()?,
            "warm snapshot must not trigger upstream polling"
        );
        assert_eq!(watch_rx.borrow().version, 1);

        drop(app);
        store.shutdown().await;
        Ok(())
    }

    #[test]
    fn parse_refresh_sec_clamps_out_of_bounds_and_defaults() {
        assert_eq!(parse_refresh_sec(Some("5")), 15);
        assert_eq!(parse_refresh_sec(Some("9999")), 600);
        assert_eq!(parse_refresh_sec(None), 30);
        assert_eq!(parse_refresh_sec(Some("45")), 45);
        assert_eq!(parse_refresh_sec(Some("not-a-number")), 30);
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
            assert!(should_trigger_lazy_refresh(&Method::GET, path));
            assert!(should_trigger_lazy_refresh(&Method::HEAD, path));
            assert!(!should_trigger_lazy_refresh(&Method::POST, path));
        }

        assert!(should_trigger_lazy_refresh(
            &Method::POST,
            "/api/v1/convert/batch"
        ));
        assert!(!should_trigger_lazy_refresh(
            &Method::GET,
            "/api/v1/convert/batch"
        ));

        for blocked in [
            "/api/v1/admin/config",
            "/api/v1/admin/poll",
            "/api/v1/alerts",
            "/api/v1/alerts/1",
            "/health/live",
            "/health/ready",
            "/docs",
            "/openapi.json",
            "/metrics",
            "/",
            "/api/v1/unknown",
            "/api/v1/usdt-evil",
            "/api/v1/usdt/exchanges/",
            "/api/v1/usdt/exchanges/a/b",
            "/api/v1/markets/a",
            "/api/v1/markets/a/b/c",
        ] {
            assert!(!should_trigger_lazy_refresh(&Method::GET, blocked));
            assert!(!should_trigger_lazy_refresh(&Method::POST, blocked));
        }
    }

    #[test]
    fn extract_vercel_client_ip_aligns_multi_header_xff_and_xri_order() {
        let trusted = [
            IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            IpNet::parse("10.0.0.0/8")
                .unwrap_or_else(|| IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))),
        ];

        // Multi-header XFF takes precedence over x-real-ip, using rightmost non-trusted hop.
        let mut h_xff = HeaderMap::new();
        h_xff.append(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("1.1.1.1"),
        );
        h_xff.append(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("198.51.100.77, 10.20.30.40"),
        );
        h_xff.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("203.0.113.9"),
        );
        assert_eq!(
            extract_vercel_client_ip(&h_xff, &trusted),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 77))
        );

        // Trusted-only XFF must NOT fall back to spoofable x-real-ip.
        let mut h_trusted_xff = HeaderMap::new();
        h_trusted_xff.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("10.0.0.1, 127.0.0.1"),
        );
        h_trusted_xff.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("203.0.113.9"),
        );
        assert_eq!(
            extract_vercel_client_ip(&h_trusted_xff, &trusted),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );

        // Multi-header x-vercel-forwarded-for takes precedence over XFF & XRI.
        let mut vercel_headers = HeaderMap::new();
        vercel_headers.append(
            "x-vercel-forwarded-for",
            axum::http::HeaderValue::from_static("1.2.3.4"),
        );
        vercel_headers.append(
            "x-vercel-forwarded-for",
            axum::http::HeaderValue::from_static("203.0.113.55, 10.0.0.2"),
        );
        vercel_headers.insert(
            "x-forwarded-for",
            axum::http::HeaderValue::from_static("198.51.100.1"),
        );
        assert_eq!(
            extract_vercel_client_ip(&vercel_headers, &trusted),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 55))
        );

        // Without XFF / x-vercel-forwarded-for, valid untrusted x-real-ip is accepted.
        let mut h_xri = HeaderMap::new();
        h_xri.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("198.51.100.88"),
        );
        assert_eq!(
            extract_vercel_client_ip(&h_xri, &trusted),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 88))
        );

        // Trusted-proxy x-real-ip is rejected.
        let mut h_xri_trusted = HeaderMap::new();
        h_xri_trusted.insert(
            "x-real-ip",
            axum::http::HeaderValue::from_static("10.1.2.3"),
        );
        assert_eq!(
            extract_vercel_client_ip(&h_xri_trusted, &trusted),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
    }
}
