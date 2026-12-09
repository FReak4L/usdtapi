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
use tokio::sync::{Mutex, broadcast, watch};
use tower::ServiceExt;

use usdtapi::alerts::build_webhook_client;
use usdtapi::api::AppState;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::build_router;
use usdtapi::config::{EnvConfig, IpNet, RuntimeConfig};
use usdtapi::domain::MarketSnapshot;
use usdtapi::jalali::now_unix_secs;
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

const VALID_ADMIN_KEY: &str = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2";

fn build_sec_app_with_metrics_token(
    admin_key: Option<&str>,
    metrics_token: Option<&str>,
    burst: u32,
) -> (axum::Router, Store) {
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
    let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));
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
            metrics_token: metrics_token.map(ToOwned::to_owned),
            webhook_secret: Some("super_secret_hmac_signing_key_32b".to_owned()),
            upstream_proxy_url: None,
            trusted_proxies: vec![IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))],
            log_format: "text".to_owned(),
            cors_origins: "*".to_owned(),
        }),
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
        metrics: Arc::new(MetricsRegistry::new()),
        webhook_client: build_webhook_client().expect("webhook client"),
    };

    (build_router(state), store)
}

fn build_sec_app_with_store(admin_key: Option<&str>, burst: u32) -> (axum::Router, Store) {
    build_sec_app_with_metrics_token(admin_key, None, burst)
}

fn build_sec_app(admin_key: Option<&str>, burst: u32) -> axum::Router {
    build_sec_app_with_store(admin_key, burst).0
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

#[tokio::test]
async fn pre_auth_middleware_blocks_unauthenticated_invalid_json_before_extractor() {
    // 1. Key unset -> 403 ADMIN_API_DISABLED even with malformed JSON body.
    let app_unset = build_sec_app(None, 30);
    let r_disabled = app_unset
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{malformed-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_disabled.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        read_json(r_disabled).await["error_code"],
        "ADMIN_API_DISABLED"
    );

    // 2. Key set, missing Authorization -> 401 AUTH_MISSING_OR_INVALID + WWW-Authenticate: Bearer.
    let app_auth = build_sec_app(Some(VALID_ADMIN_KEY), 30);
    let r_unauth = app_auth
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{malformed-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_unauth.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        r_unauth
            .headers()
            .get(header::WWW_AUTHENTICATE)
            .expect("WWW-Authenticate header")
            .to_str()
            .unwrap(),
        "Bearer"
    );
    assert_eq!(
        read_json(r_unauth).await["error_code"],
        "AUTH_MISSING_OR_INVALID"
    );
}

#[tokio::test]
async fn bearer_scheme_is_case_insensitive_and_failed_auth_triggers_lockout() {
    let app = build_sec_app(Some(VALID_ADMIN_KEY), 30);

    // Lowercase `bearer` scheme is RFC 9110 compliant and must succeed.
    let ok = app
        .clone()
        .oneshot(
            Request::get("/api/v1/admin/config")
                .header("x-forwarded-for", "198.51.100.10")
                .header(header::AUTHORIZATION, format!("bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    // 5 failed auth attempts from another IP -> 6th attempt locked out with 429.
    for _ in 0..5 {
        let bad = app
            .clone()
            .oneshot(
                Request::get("/api/v1/admin/config")
                    .header("x-forwarded-for", "198.51.100.77")
                    .header(
                        header::AUTHORIZATION,
                        "Bearer wrong-key-11111111111111111111111111",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
    }

    let locked = app
        .oneshot(
            Request::get("/api/v1/admin/config")
                .header("x-forwarded-for", "198.51.100.77")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(locked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(locked.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(read_json(locked).await["error_code"], "RATE_LIMIT_EXCEEDED");
}

#[tokio::test]
async fn config_rollback_supports_explicit_version_query_param() {
    let app = build_sec_app(Some(VALID_ADMIN_KEY), 30);

    // Seed version 2 (nobitex = 25s)
    let p1 = app
        .clone()
        .oneshot(
            Request::patch("/api/v1/admin/sources/nobitex")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"poll_interval_sec":25}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(p1.status(), StatusCode::OK);
    let v2 = read_json(p1).await["version"].as_u64().unwrap();

    // Seed version 3 (nobitex = 90s)
    let p2 = app
        .clone()
        .oneshot(
            Request::patch("/api/v1/admin/sources/nobitex")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"poll_interval_sec":90}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(p2.status(), StatusCode::OK);

    // Roll back explicitly to v2
    let rb = app
        .oneshot(
            Request::post(format!("/api/v1/admin/config/rollback?version={v2}"))
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb.status(), StatusCode::OK);
    let rb_json = read_json(rb).await;
    assert_eq!(rb_json["sources"]["nobitex"]["poll_interval_sec"], 25);
}

#[tokio::test]
async fn config_rollback_to_invalid_historical_version_returns_422_config_out_of_bounds() {
    let (app, store) = build_sec_app_with_store(Some(VALID_ADMIN_KEY), 30);

    // Seed an invalid historical v2 row directly in SQLite (simulating legacy/out-of-bounds history).
    let mut bad_cfg = RuntimeConfig {
        version: 2,
        ..RuntimeConfig::default()
    };
    bad_cfg.quality.dev_tolerance_pct = 999.0;
    let bad_saved = store
        .save_config(
            bad_cfg,
            "seed_invalid".to_owned(),
            "test".to_owned(),
            "{}".to_owned(),
        )
        .await
        .expect("save invalid history");

    // Save a valid v3 on top so v2 is a historical rollback target.
    let good_cfg = RuntimeConfig {
        version: bad_saved.version + 1,
        ..RuntimeConfig::default()
    };
    let _ = store
        .save_config(
            good_cfg,
            "patch".to_owned(),
            "test".to_owned(),
            "{}".to_owned(),
        )
        .await
        .expect("save valid v3");

    let res = app
        .oneshot(
            Request::post(format!(
                "/api/v1/admin/config/rollback?version={}",
                bad_saved.version
            ))
            .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = read_json(res).await;
    assert_eq!(body["error_code"], "CONFIG_OUT_OF_BOUNDS");
    assert_eq!(body["retryable"], false);
}

#[tokio::test]
async fn multi_asset_alerts_and_test_webhook_endpoint_enforce_auth_and_validation() {
    let app = build_sec_app(Some(VALID_ADMIN_KEY), 30);

    // 1. Reject quote currency unit `IRT` and unknown symbols with 400 UNSUPPORTED_ASSET
    let bad_asset = app
        .clone()
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"asset":"NOT_A_REAL_ASSET","direction":"above","target_toman":500000}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_asset.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        read_json(bad_asset).await["error_code"],
        "UNSUPPORTED_ASSET"
    );

    // 2. Create multi-asset alert for `geram18` (canonicalized to `GERAM18`)
    let created = app
        .clone()
        .oneshot(
            Request::post("/api/v1/alerts")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"label":"18k watch","asset":"geram18","direction":"above","target_toman":25000000}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_json = read_json(created).await;
    assert_eq!(created_json["asset"], "GERAM18");
    let alert_id = created_json["id"].as_i64().unwrap();

    // 3. Unauthenticated call to /api/v1/alerts/{id}/test -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::post(format!("/api/v1/alerts/{alert_id}/test"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 4. Unknown alert id -> 404
    let missing = app
        .clone()
        .oneshot(
            Request::post("/api/v1/alerts/999999/test")
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // 5. Authenticated test delivery on existing log-only alert -> 200 OK with signed=true
    let ok = app
        .oneshot(
            Request::post(format!("/api/v1/alerts/{alert_id}/test"))
                .header(header::AUTHORIZATION, format!("Bearer {VALID_ADMIN_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let ok_json = read_json(ok).await;
    assert_eq!(ok_json["alert_id"], alert_id);
    assert_eq!(ok_json["asset"], "GERAM18");
    assert_eq!(ok_json["event"], "usdtapi.alert.test");
    assert_eq!(ok_json["has_webhook"], false);
    assert_eq!(ok_json["delivered"], false);
    assert_eq!(ok_json["signed"], true);
}

#[tokio::test]
async fn metrics_enforces_five_failure_auth_lockout_and_short_token_fails_closed() {
    let valid_metrics_token = "metrics-token-0123456789abcdef0123456789";
    let (app, _store) =
        build_sec_app_with_metrics_token(Some(VALID_ADMIN_KEY), Some(valid_metrics_token), 30);

    // 5 bad Bearer attempts on /metrics -> 401 AUTH_MISSING_OR_INVALID
    for _ in 0..5 {
        let res = app
            .clone()
            .oneshot(
                Request::get("/metrics")
                    .header(
                        header::AUTHORIZATION,
                        "Bearer wrong-metrics-token-0000000000",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            read_json(res).await["error_code"],
            "AUTH_MISSING_OR_INVALID"
        );
    }

    // 6th attempt -> locked out with 429 RATE_LIMIT_EXCEEDED + Retry-After (even with valid token!)
    let locked = app
        .oneshot(
            Request::get("/metrics")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {valid_metrics_token}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(locked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(locked.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(read_json(locked).await["error_code"], "RATE_LIMIT_EXCEEDED");

    // Programmatic short (< 32-byte) metrics token -> fail closed (403), NEVER allow open access.
    let (short_app, _store2) =
        build_sec_app_with_metrics_token(Some(VALID_ADMIN_KEY), Some("too-short"), 30);
    let closed = short_app
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(closed.status(), StatusCode::FORBIDDEN);
    assert_eq!(read_json(closed).await["error_code"], "ADMIN_API_DISABLED");
}

#[tokio::test]
async fn strict_batch_convert_returns_503_with_retry_after_when_market_unavailable() {
    // `build_sec_app` initializes with an empty MarketSnapshot (no USDT market data yet).
    let app = build_sec_app(None, 30);
    let res = app
        .oneshot(
            Request::post("/api/v1/convert/batch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"strict":true,"items":[{"amount":10,"from":"USDT","to":"IRT"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        res.headers()
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("10")
    );
    let json = read_json(res).await;
    assert_eq!(json["error_code"], "UPSTREAM_UNAVAILABLE");
    assert_eq!(json["retry_after_sec"], 10);
}
