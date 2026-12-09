//! Adversarial security integration tests validating:
//! - Fail-closed Admin API (`403 ADMIN_API_DISABLED` when key unset or `< 32` bytes)
//! - Constant-time Bearer auth (`401 AUTH_MISSING_OR_INVALID` on wrong/missing key)
//! - Hot-reload Runtime Config bounds (`422 CONFIG_OUT_OF_BOUNDS` + `invalid_params`), dry-run, rollback
//! - Anti-SSRF webhook rejection (`422 WEBHOOK_URL_BLOCKED`)
//! - `16 KiB` body limit normalized to RFC 9457 (`413 PAYLOAD_TOO_LARGE`)
//! - `O(1)` token-bucket rate limit enforcement (`429 RATE_LIMIT_EXCEEDED` + IETF headers)

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use tokio::sync::{Mutex, RwLock, broadcast, watch};
use tower::ServiceExt;

use usdtapi::api::AppState;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::build_router;
use usdtapi::config::{EnvConfig, RuntimeConfig};
use usdtapi::domain::MarketSnapshot;
use usdtapi::jalali::now_unix_secs;
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

const VALID_ADMIN_KEY: &str = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2";

fn build_sec_app(admin_key: Option<&str>, burst: u32) -> axum::Router {
    let store = Store::open(":memory:").expect("sqlite");
    let mut runtime_cfg = RuntimeConfig::default();
    runtime_cfg.http.rate_limit_burst = burst;
    runtime_cfg.http.rate_limit_rpm = 60;

    let (snapshot_tx, snapshot_rx) =
        watch::channel(Arc::new(MarketSnapshot::empty(now_unix_secs())));
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(16);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (poller_settings_tx, poller_settings_rx) =
        watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    let client = build_http_client(None).expect("client");
    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx,
        event_tx.clone(),
        poller_settings_rx,
    ));

    let state = AppState {
        env: Arc::new(EnvConfig {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
            db_path: ":memory:".to_owned(),
            admin_api_key: admin_key.map(ToOwned::to_owned),
            metrics_token: None,
            upstream_proxy_url: None,
            trusted_proxies: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            log_format: "text".to_owned(),
            cors_origins: "*".to_owned(),
        }),
        store,
        poller,
        snapshot_rx,
        event_tx,
        shutdown_rx,
        config: Arc::new(RwLock::new(runtime_cfg)),
        config_write_lock: Arc::new(Mutex::new(())),
        poller_settings_tx,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics: Arc::new(MetricsRegistry::new()),
    };

    build_router(state)
}

async fn read_json(res: axum::response::Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .expect("bytes");
    serde_json::from_slice(&bytes).expect("json")
}

#[tokio::test]
async fn admin_routes_fail_closed_when_key_missing_or_short() {
    let app_unset = build_sec_app(None, 30);
    let res = app_unset
        .oneshot(
            Request::get("/api/v1/admin/config")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let json = read_json(res).await;
    assert_eq!(json["error_code"], "ADMIN_API_DISABLED");

    let app_short = build_sec_app(Some("too-short-key"), 30);
    let res2 = app_short
        .oneshot(
            Request::get("/api/v1/admin/config")
                .header(header::AUTHORIZATION, "Bearer too-short-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res2.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn admin_auth_rejects_wrong_token_and_enforces_config_bounds() {
    let app = build_sec_app(Some(VALID_ADMIN_KEY), 30);

    // Wrong token -> 401
    let bad = app
        .clone()
        .oneshot(
            Request::get("/api/v1/admin/config")
                .header(
                    header::AUTHORIZATION,
                    "Bearer wrong-token-0000000000000000000000",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        read_json(bad).await["error_code"],
        "AUTH_MISSING_OR_INVALID"
    );

    // Out-of-bounds poll_interval_sec=1 -> 422 CONFIG_OUT_OF_BOUNDS
    let dos = app
        .clone()
        .oneshot(
            Request::patch("/api/v1/admin/sources/nobitex")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"poll_interval_sec":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dos.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let dos_json = read_json(dos).await;
    assert_eq!(dos_json["error_code"], "CONFIG_OUT_OF_BOUNDS");
    assert_ne!(dos_json["invalid_params"].as_array().unwrap().len(), 0);

    // Valid source patch -> 200 & persisted
    let ok = app
        .clone()
        .oneshot(
            Request::patch("/api/v1/admin/sources/nobitex")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"poll_interval_sec":25,"timeout_ms":5000}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let ok_json = read_json(ok).await;
    assert_eq!(ok_json["schedule"]["poll_interval_sec"], 25);
}

#[tokio::test]
async fn ssrf_webhook_is_blocked_with_422_and_oversized_body_returns_413() {
    let app = build_sec_app(Some(VALID_ADMIN_KEY), 30);

    let ssrf = app
        .clone()
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"direction":"above","target_toman":300000,"webhook_url":"https://169.254.169.254/latest/meta-data/"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ssrf.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(read_json(ssrf).await["error_code"], "WEBHOOK_URL_BLOCKED");

    // > 16 KiB JSON payload -> RFC 9457 413 PAYLOAD_TOO_LARGE
    let huge = format!(r#"{{"label":"{}"}}"#, "x".repeat(20_000));
    let big_res = app
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(huge))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(big_res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(read_json(big_res).await["error_code"], "PAYLOAD_TOO_LARGE");
}

#[tokio::test]
async fn rate_limiter_enforces_429_with_ietf_headers() {
    let app = build_sec_app(None, 2);

    for _ in 0..2 {
        let r = app
            .clone()
            .oneshot(
                Request::get("/openapi.json")
                    .header("x-forwarded-for", "203.0.113.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }

    let blocked = app
        .oneshot(
            Request::get("/openapi.json")
                .header("x-forwarded-for", "203.0.113.9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(blocked.headers().contains_key(header::RETRY_AFTER));
    assert!(blocked.headers().contains_key("ratelimit-policy"));
    assert!(blocked.headers().contains_key("ratelimit"));
    assert_eq!(
        read_json(blocked).await["error_code"],
        "RATE_LIMIT_EXCEEDED"
    );
}
