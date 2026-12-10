//! End-to-end HTTP integration tests exercising public market endpoints,
//! conditional `ETag`/`304`, filtering/pagination, converter, history, health,
//! Prometheus logarithmic histograms, and RFC 9457 fallback responses.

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
use usdtapi::domain::{
    AssetCategory, CircuitState, CryptoAsset, MarketSnapshot, RawExchangeQuote, SourceHealth,
    SourceId, SourceTier, TgjuAsset,
};
use usdtapi::jalali::{format_jalali_tehran, format_rfc3339_utc, now_unix_secs};
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::quality::{QualityParams, evaluate_usdt_quotes};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

fn build_test_app_full(
    admin_key: Option<&str>,
) -> (
    axum::Router,
    Store,
    Arc<MetricsRegistry>,
    watch::Sender<bool>,
    watch::Sender<Arc<MarketSnapshot>>,
) {
    let now = now_unix_secs();
    let store = Store::open(":memory:").expect("in-memory sqlite");
    let runtime_cfg = RuntimeConfig::default();

    let raw_quotes = vec![
        RawExchangeQuote {
            slug: "nobitex".to_owned(),
            name: "نوبیتکس".to_owned(),
            source: SourceId::Nobitex,
            tier: SourceTier::Tier1Direct,
            ask_toman: 297_654,
            bid_toman: 297_610,
            high_toman: Some(299_900),
            low_toman: Some(296_600),
            change_24h_pct: Some(-0.68),
            quoted_at_unix: Some(now - 10),
            url: "https://nobitex.ir/usdt/".to_owned(),
        },
        RawExchangeQuote {
            slug: "wallex".to_owned(),
            name: "والکس".to_owned(),
            source: SourceId::Wallex,
            tier: SourceTier::Tier1Direct,
            ask_toman: 299_066,
            bid_toman: 298_922,
            high_toman: Some(300_900),
            low_toman: Some(296_500),
            change_24h_pct: Some(-0.46),
            quoted_at_unix: Some(now - 15),
            url: "https://wallex.ir/markets/usdt".to_owned(),
        },
        RawExchangeQuote {
            slug: "bitpin".to_owned(),
            name: "بیت‌پین".to_owned(),
            source: SourceId::Bitpin,
            tier: SourceTier::Tier1Direct,
            ask_toman: 297_832,
            bid_toman: 0,
            high_toman: Some(299_955),
            low_toman: Some(296_521),
            change_24h_pct: Some(-0.45),
            quoted_at_unix: Some(now - 20),
            url: "https://bitpin.ir/coin/USDT/".to_owned(),
        },
        RawExchangeQuote {
            slug: "ompfinex".to_owned(),
            name: "اوام‌پی فینکس".to_owned(),
            source: SourceId::Ompfinex,
            tier: SourceTier::Tier1Direct,
            ask_toman: 298_540,
            bid_toman: 0,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: Some(now - 25),
            url: "https://ompfinex.com/markets/usdt-irr".to_owned(),
        },
    ];

    let usdt_snap = evaluate_usdt_quotes(raw_quotes, &QualityParams::default(), now, None);
    let snap = MarketSnapshot {
        version: 1,
        usdt_version: 1,
        crypto_version: 1,
        tgju_version: 1,
        fetched_at_unix: now,
        fetched_at_utc: format_rfc3339_utc(now),
        fetched_at_jalali: format_jalali_tehran(now),
        tgju_fetched_at_unix: Some(now),
        crypto_fetched_at_unix: Some(now),
        usdt: Some(Arc::new(usdt_snap)),
        crypto: Arc::from([CryptoAsset {
            symbol: "BTC".to_owned(),
            name: "Bitcoin".to_owned(),
            name_fa: "بیت‌کوین".to_owned(),
            price_micro_usd: 50_000_000_000,
            price_usd: 50_000.0,
            price_toman: 14_909_300_000,
            price_rial: 149_093_000_000,
            change_24h_pct: 0.5,
            high_24h_usd: 51_000.0,
            low_24h_usd: 49_000.0,
        }]),
        gold: Arc::from([TgjuAsset {
            key: "geram18".to_owned(),
            symbol: "GERAM18".to_owned(),
            name_en: "18K Gold Gram".to_owned(),
            name_fa: "طلای ۱۸ عیار".to_owned(),
            category: AssetCategory::Gold,
            price_toman: Some(26_144_800),
            price_micro_toman: Some(26_144_800_000_000),
            price_rial: Some(261_448_000),
            price_usd: None,
            unit_multiplier: 1,
            change_val: 120_000,
            change_pct: 0.46,
            updated_time: "19:00".to_owned(),
        }]),
        fiat: Arc::from([TgjuAsset {
            key: "price_dollar_rl".to_owned(),
            symbol: "USD".to_owned(),
            name_en: "US Dollar".to_owned(),
            name_fa: "دلار آمریکا".to_owned(),
            category: AssetCategory::Fiat,
            price_toman: Some(298_000),
            price_micro_toman: Some(298_000_000_000),
            price_rial: Some(2_980_000),
            price_usd: None,
            unit_multiplier: 1,
            change_val: 1_000,
            change_pct: 0.34,
            updated_time: "19:00".to_owned(),
        }]),
        sources: Arc::from([
            SourceHealth {
                id: SourceId::Nobitex,
                tier: SourceTier::Tier1Direct,
                enabled: true,
                poll_interval_sec: 30,
                timeout_ms: 4_000,
                circuit_state: CircuitState::Closed,
                consecutive_failures: 0,
                last_success_unix: Some(now),
                last_success_utc: Some(format_rfc3339_utc(now)),
                last_error: None,
                last_latency_ms: Some(120),
                last_quote_count: 1,
                etag_hits: 3,
                next_retry_unix: None,
            },
            SourceHealth {
                id: SourceId::Wallex,
                tier: SourceTier::Tier1Direct,
                enabled: true,
                poll_interval_sec: 30,
                timeout_ms: 4_000,
                circuit_state: CircuitState::Closed,
                consecutive_failures: 1,
                last_success_unix: Some(now - 10),
                last_success_utc: Some(format_rfc3339_utc(now - 10)),
                last_error: None,
                last_latency_ms: Some(180),
                last_quote_count: 1,
                etag_hits: 7,
                next_retry_unix: None,
            },
        ]),
    };

    let (snapshot_tx, snapshot_rx) = watch::channel(Arc::new(snap));
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(32);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (poller_settings_tx, poller_settings_rx) =
        watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    let (config_tx, config_rx) = watch::channel(Arc::new(runtime_cfg));
    let client = build_http_client(None).expect("reqwest client");
    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx.clone(),
        event_tx.clone(),
        poller_settings_rx,
    ));

    let env = EnvConfig {
        bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
        db_path: ":memory:".to_owned(),
        admin_api_key: admin_key.map(ToOwned::to_owned),
        metrics_token: None,
        webhook_secret: None,
        upstream_proxy_url: None,
        trusted_proxies: vec![IpNet::from(IpAddr::V4(Ipv4Addr::LOCALHOST))],
        log_format: "text".to_owned(),
        cors_origins: "*".to_owned(),
    };

    let metrics = Arc::new(MetricsRegistry::new());
    let state = AppState {
        env: Arc::new(env),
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
        metrics: Arc::clone(&metrics),
        webhook_client: build_webhook_client().expect("webhook client"),
    };

    (
        build_router(state),
        store,
        metrics,
        shutdown_tx,
        snapshot_tx,
    )
}

fn build_test_app(admin_key: Option<&str>) -> (axum::Router, Store) {
    let (app, store, _metrics, _shutdown_tx, _snap_tx) = build_test_app_full(admin_key);
    (app, store)
}

async fn read_json(res: axum::response::Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .expect("body bytes");
    serde_json::from_slice(&bytes).expect("valid json")
}

#[tokio::test]
async fn usdt_summary_supports_etag_304_and_freshness_headers() {
    let (app, _) = build_test_app(None);

    let res = app
        .clone()
        .oneshot(Request::get("/api/v1/usdt").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let etag = res
        .headers()
        .get(header::ETAG)
        .expect("ETag header")
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        res.headers()
            .get("x-data-freshness")
            .unwrap()
            .to_str()
            .unwrap(),
        "fresh"
    );
    assert!(res.headers().contains_key("ratelimit-policy"));
    assert!(res.headers().contains_key("ratelimit"));
    assert!(res.headers().contains_key("x-request-id"));

    let json = read_json(res).await;
    assert_eq!(json["stats"]["quorum_ok"], true);
    assert_eq!(json["stats"]["trusted_count"], 4);

    // Conditional GET with matching ETag -> 304 Not Modified
    let res_304 = app
        .oneshot(
            Request::get("/api/v1/usdt")
                .header(header::IF_NONE_MATCH, etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_304.status(), StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn exchanges_pagination_top_convert_markets_and_metrics_work() {
    let (app, _) = build_test_app(None);

    let res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/exchanges?sort=ask&order=asc&limit=2&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = read_json(res).await;
    assert_eq!(body["pagination"]["total"], 4);
    assert_eq!(body["pagination"]["has_more"], true);
    assert_eq!(body["exchanges"].as_array().unwrap().len(), 2);

    let conv = app
        .clone()
        .oneshot(
            Request::get("/api/v1/convert?amount=10&from=USDT&to=IRT&metric=best_buy")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conv.status(), StatusCode::OK);
    let conv_json = read_json(conv).await;
    assert_eq!(conv_json["result_rounded_toman"], 2_976_540);

    let ready = app
        .clone()
        .oneshot(Request::get("/health/ready").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);

    let metrics = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let metrics_text = String::from_utf8(
        axum::body::to_bytes(metrics.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics_text.contains("usdtapi_http_request_duration_seconds_bucket{le=\"0.005\"}"));
    assert!(metrics_text.contains("usdtapi_usdt_median_toman"));

    // Unknown route returns RFC 9457 application/problem+json 404
    let nf = app
        .oneshot(
            Request::get("/api/v1/does-not-exist")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nf.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        nf.headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "application/problem+json; charset=utf-8"
    );
    let nf_json = read_json(nf).await;
    assert_eq!(nf_json["error_code"], "RESOURCE_NOT_FOUND");
}

#[tokio::test]
async fn prometheus_metrics_are_contiguous_have_help_type_and_no_429_double_count() {
    use std::collections::HashSet;

    let (app, _store, metrics, _shutdown, _snap_tx) = build_test_app_full(None);
    metrics.observe_http(429, 0.012);

    let res = app
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = String::from_utf8(
        axum::body::to_bytes(res.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();

    // Ensure no class="429" inside usdtapi_http_responses_total and dedicated rate-limited counter exists.
    assert!(!body.contains("usdtapi_http_responses_total{class=\"429\"}"));
    assert!(body.contains("usdtapi_http_rate_limited_total 1"));
    assert!(body.contains("usdtapi_webhooks_delivered_total 0"));
    assert!(body.contains("usdtapi_webhooks_failed_total 0"));

    // Verify strict Prometheus 0.0.4 contiguous metric family grouping and HELP/TYPE pairs.
    let mut seen_families = HashSet::new();
    let mut help_families = HashSet::new();
    let mut type_families = HashSet::new();
    let mut current_family: Option<String> = None;

    for line in body.lines().filter(|l| !l.trim().is_empty()) {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                help_families.insert(name.clone()),
                "duplicate # HELP for {name}"
            );
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_whitespace().next().unwrap().to_owned();
            assert!(
                type_families.insert(name.clone()),
                "duplicate # TYPE for {name}"
            );
        } else {
            let raw_name = line.split(['{', ' ']).next().unwrap();
            let family = raw_name
                .strip_suffix("_bucket")
                .or_else(|| raw_name.strip_suffix("_sum"))
                .or_else(|| raw_name.strip_suffix("_count"))
                .unwrap_or(raw_name)
                .to_owned();

            if current_family.as_deref() != Some(family.as_str()) {
                assert!(
                    seen_families.insert(family.clone()),
                    "interleaved Prometheus metric family detected: {family}"
                );
                current_family = Some(family.clone());
            }
            assert!(
                help_families.contains(&family) && type_families.contains(&family),
                "metric {family} emitted without preceding # HELP and # TYPE"
            );
        }
    }

    assert!(seen_families.contains("usdtapi_source_consecutive_failures"));
    assert!(seen_families.contains("usdtapi_source_etag_hits_total"));
}

#[tokio::test]
async fn scoped_weak_etag_isolates_query_parameters_and_prevents_false_304() {
    let (app, _) = build_test_app(None);

    let r1 = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/exchanges?limit=2&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let etag1 = r1
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(etag1.starts_with("W/\""), "expected Weak ETag, got {etag1}");

    // Different pagination query with first ETag MUST return 200 OK (never false 304).
    let r2 = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/exchanges?limit=4&offset=1")
                .header(header::IF_NONE_MATCH, &etag1)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let etag2 = r2
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_ne!(etag1, etag2);

    // Repeating exact same query with matching ETag returns 304 Not Modified.
    let r3 = app
        .oneshot(
            Request::get("/api/v1/usdt/exchanges?limit=2&offset=0")
                .header(header::IF_NONE_MATCH, &etag1)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn extractor_and_method_rejections_return_rfc9457_problem_json() {
    let (app, _) = build_test_app(None);

    // Missing required query params on /api/v1/convert -> RFC 9457 400
    let bad_convert = app
        .clone()
        .oneshot(Request::get("/api/v1/convert").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(bad_convert.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        bad_convert
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "application/problem+json; charset=utf-8"
    );
    assert_eq!(
        read_json(bad_convert).await["error_code"],
        "INVALID_QUERY_PARAM"
    );

    // Impossible Gregorian calendar date 2026-02-30 -> RFC 9457 400
    let bad_day = app
        .clone()
        .oneshot(
            Request::get("/api/v1/history/samples?day=2026-02-30")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_day.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        bad_day
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "application/problem+json; charset=utf-8"
    );
    assert_eq!(
        read_json(bad_day).await["error_code"],
        "INVALID_QUERY_PARAM"
    );

    // Unsupported HTTP method POST /api/v1/usdt -> RFC 9457 405 WITH preserved Allow header
    let bad_method = app
        .clone()
        .oneshot(Request::post("/api/v1/usdt").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(bad_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        bad_method
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "application/problem+json; charset=utf-8"
    );
    let allow = bad_method
        .headers()
        .get(header::ALLOW)
        .expect("405 MUST preserve Allow header per RFC 9110 §15.5.6")
        .to_str()
        .unwrap();
    assert!(
        allow.contains("GET"),
        "expected Allow header to list GET, got: {allow}"
    );
    let bad_method_json = read_json(bad_method).await;
    assert_eq!(bad_method_json["error_code"], "METHOD_NOT_ALLOWED");
    assert_eq!(bad_method_json["status"], 405);

    // Bad Content-Type on JSON endpoint -> RFC 9457 415 UNSUPPORTED_MEDIA_TYPE
    let bad_ct = app
        .clone()
        .oneshot(
            Request::post("/api/v1/convert/batch")
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from(r#"{"items":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let bad_ct_json = read_json(bad_ct).await;
    assert_eq!(bad_ct_json["error_code"], "UNSUPPORTED_MEDIA_TYPE");
    assert_eq!(bad_ct_json["status"], 415);

    // Malformed JSON syntax -> RFC 9457 422 MALFORMED_JSON
    let bad_syntax = app
        .clone()
        .oneshot(
            Request::post("/api/v1/convert/batch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{not-valid-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_syntax.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let bad_syntax_json = read_json(bad_syntax).await;
    assert_eq!(bad_syntax_json["error_code"], "MALFORMED_JSON");
    assert_eq!(bad_syntax_json["status"], 422);

    // Invalid JSON schema/data -> RFC 9457 422 MALFORMED_JSON
    let bad_data = app
        .oneshot(
            Request::post("/api/v1/convert/batch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"items":"not-an-array"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_data.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let bad_data_json = read_json(bad_data).await;
    assert_eq!(bad_data_json["error_code"], "MALFORMED_JSON");
    assert_eq!(bad_data_json["status"], 422);
}

#[tokio::test]
async fn docs_endpoint_sets_strict_csp_and_pinned_scalar_version() {
    let (app, _) = build_test_app(None);

    let res = app
        .oneshot(Request::get("/docs").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let csp = res
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .expect("CSP header")
        .to_str()
        .unwrap();
    assert!(csp.contains("frame-ancestors 'none'"));
    assert_eq!(
        res.headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .unwrap()
            .to_str()
            .unwrap(),
        "nosniff"
    );

    let html = String::from_utf8(
        axum::body::to_bytes(res.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(html.contains("@scalar/api-reference@1.25.120"));
}

#[tokio::test]
async fn sse_stream_terminates_cleanly_on_shutdown_and_decrements_clients() {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    let (app, _store, metrics, shutdown_tx, _snap_tx) = build_test_app_full(None);

    let res = app
        .oneshot(Request::get("/api/v1/stream").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(metrics.sse_active_clients.load(Ordering::Relaxed), 1);

    // Signal graceful shutdown; body stream must finish promptly without hanging.
    let _ = shutdown_tx.send(true);
    let bytes = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(res.into_body(), 1024 * 1024),
    )
    .await
    .expect("SSE stream did not close on shutdown")
    .expect("SSE body bytes");

    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(text.contains("event: snapshot"));
    assert_eq!(metrics.sse_active_clients.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn sse_last_event_id_matching_current_snapshot_suppresses_duplicate_snapshot() {
    use std::time::Duration;

    let (app, _store, _metrics, shutdown_tx, snap_tx) = build_test_app_full(None);
    let current_version = snap_tx.borrow().version;

    // Client reconnects already holding `current_version` via Last-Event-ID.
    let res = app
        .oneshot(
            Request::get("/api/v1/stream")
                .header("last-event-id", current_version.to_string())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let _ = shutdown_tx.send(true);
    let bytes = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(res.into_body(), 1024 * 1024),
    )
    .await
    .expect("SSE stream did not close on shutdown")
    .expect("SSE body bytes");

    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(
        !text.contains("event: snapshot"),
        "expected no duplicate snapshot when Last-Event-ID == current snapshot version, got: {text}"
    );
}

#[tokio::test]
async fn domain_scoped_etag_survives_unrelated_domain_updates() {
    let (app, _store, _metrics, _shutdown, snap_tx) = build_test_app_full(None);

    let g1 = app
        .clone()
        .oneshot(
            Request::get("/api/v1/markets/gold")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(g1.status(), StatusCode::OK);
    let gold_etag = g1
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();

    // Advance ONLY global version + usdt_version (TGJU gold/fiat unchanged).
    let mut updated = (**snap_tx.borrow()).clone();
    updated.version += 1;
    updated.usdt_version += 1;
    let _ = snap_tx.send(Arc::new(updated));

    // Gold ETag MUST still return 304 Not Modified!
    let g2 = app
        .clone()
        .oneshot(
            Request::get("/api/v1/markets/gold")
                .header(header::IF_NONE_MATCH, &gold_etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(g2.status(), StatusCode::NOT_MODIFIED);

    // Advance tgju_version -> Gold ETag MUST now return 200 OK with fresh ETag.
    let mut updated2 = (**snap_tx.borrow()).clone();
    updated2.version += 1;
    updated2.tgju_version += 1;
    let _ = snap_tx.send(Arc::new(updated2));

    let g3 = app
        .oneshot(
            Request::get("/api/v1/markets/gold")
                .header(header::IF_NONE_MATCH, &gold_etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(g3.status(), StatusCode::OK);
}

#[tokio::test]
async fn flexible_v1_endpoints_assets_batch_validators_arbitrage_csv_and_api_version() {
    let (app, store) = build_test_app(None);

    // 1. Unified /api/v1/assets with ?category, ?unit=rial, ?fields= projection + X-API-Version: 1
    let a_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/assets?category=crypto,gold&unit=rial&fields=symbol,category,display_price,display_unit")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(a_res.status(), StatusCode::OK);
    assert_eq!(
        a_res
            .headers()
            .get("x-api-version")
            .unwrap()
            .to_str()
            .unwrap(),
        "1"
    );
    let a_json = read_json(a_res).await;
    assert_eq!(a_json["unit"], "rial");
    assert_eq!(a_json["pagination"]["total"], 2);
    let first_obj = a_json["assets"][0].as_object().unwrap();
    assert!(first_obj.contains_key("symbol"));
    assert!(first_obj.contains_key("display_price"));
    assert!(
        !first_obj.contains_key("name_fa"),
        "sparse fieldset must omit unselected fields"
    );

    // 2. Single-asset lookup /api/v1/markets/gold/GERAM18
    let single = app
        .clone()
        .oneshot(
            Request::get("/api/v1/markets/gold/GERAM18?unit=toman")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(single.status(), StatusCode::OK);
    let s_json = read_json(single).await;
    assert_eq!(s_json["asset"]["symbol"], "GERAM18");
    assert_eq!(s_json["asset"]["price_toman"], 26_144_800);

    // 3. Per-exchange detail /api/v1/usdt/exchanges/nobitex & validators & arbitrage
    let ex_det = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/exchanges/nobitex")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ex_det.status(), StatusCode::OK);
    let ex_json = read_json(ex_det).await;
    assert_eq!(ex_json["status"], "trusted");
    assert_eq!(ex_json["trusted"]["slug"], "nobitex");

    let val_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/validators")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(val_res.status(), StatusCode::OK);
    let val_json = read_json(val_res).await;
    assert_eq!(val_json["validators"].as_array().unwrap().len(), 10);

    // Wallex bid (298,922) > Nobitex ask (297,654) -> net-positive arbitrage at fee_bps=10!
    let arb_res = app
        .clone()
        .oneshot(
            Request::get("/api/v1/usdt/arbitrage?fee_bps=10&min_bps=5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(arb_res.status(), StatusCode::OK);
    let arb_json = read_json(arb_res).await;
    assert!(arb_json["count"].as_u64().unwrap() >= 1);

    // 4. Atomic POST /api/v1/convert/batch
    let batch_body = r#"{"items":[{"id":"line1","amount":10,"from":"USDT","to":"IRT","metric":"best_buy"},{"id":"line2","amount":1,"from":"GERAM18","to":"IRT"}]}"#;
    let batch = app
        .clone()
        .oneshot(
            Request::post("/api/v1/convert/batch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(batch_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(batch.status(), StatusCode::OK);
    let b_json = read_json(batch).await;
    assert_eq!(b_json["count"], 2);
    assert_eq!(b_json["results"][0]["ok"], true);
    assert_eq!(
        b_json["results"][0]["conversion"]["result_rounded_toman"],
        2_976_540
    );
    assert_eq!(
        b_json["results"][1]["conversion"]["result_rounded_toman"],
        26_144_800
    );

    // 5. History CSV export (?format=csv)
    let now = now_unix_secs();
    let sample_stats = usdtapi::quality::evaluate_usdt_quotes(
        vec![usdtapi::domain::RawExchangeQuote {
            slug: "nobitex".to_owned(),
            name: "نوبیتکس".to_owned(),
            source: SourceId::Nobitex,
            tier: SourceTier::Tier1Direct,
            ask_toman: 298_000,
            bid_toman: 297_800,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: Some(now),
            url: String::new(),
        }],
        &QualityParams {
            min_trusted: 1,
            ..QualityParams::default()
        },
        now,
        None,
    )
    .stats;
    store.record_sample(now, sample_stats).await.unwrap();

    let csv_res = app
        .oneshot(
            Request::get("/api/v1/history/daily?days=7&format=csv")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(csv_res.status(), StatusCode::OK);
    assert_eq!(
        csv_res
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/csv; charset=utf-8"
    );
    let csv_txt = String::from_utf8(
        axum::body::to_bytes(csv_res.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(csv_txt.starts_with("day_gregorian,day_jalali,open_toman"));
    assert!(csv_txt.contains("298000"));
}

#[tokio::test]
async fn fiat_and_market_endpoints_report_domain_scoped_staleness_independently_of_usdt() {
    let (app, _store, _metrics, _shutdown_tx, snapshot_tx) = build_test_app_full(None);
    let now = now_unix_secs();

    // Mutate snapshot so USDT stays fresh (now - 5s) while TGJU stopped updating 10 minutes ago.
    let mut stale_snap = (*snapshot_tx.borrow()).as_ref().clone();
    stale_snap.tgju_fetched_at_unix = Some(now - 600);
    stale_snap.tgju_version += 1;
    let mut sources = stale_snap.sources.to_vec();
    sources.push(SourceHealth {
        id: SourceId::TgjuMarket,
        tier: SourceTier::MarketFeed,
        enabled: true,
        poll_interval_sec: 120,
        timeout_ms: 15_000,
        circuit_state: CircuitState::Closed,
        consecutive_failures: 2,
        last_success_unix: Some(now - 600),
        last_success_utc: Some(format_rfc3339_utc(now - 600)),
        last_error: Some("HTTP transport error for tgju_market: timeout".to_owned()),
        last_latency_ms: Some(15_000),
        last_quote_count: 37,
        etag_hits: 0,
        next_retry_unix: None,
    });
    stale_snap.sources = Arc::from(sources);
    snapshot_tx.send(Arc::new(stale_snap)).unwrap();

    // 1. /api/v1/usdt remains FRESH despite TGJU staleness.
    let usdt_res = app
        .clone()
        .oneshot(Request::get("/api/v1/usdt").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(usdt_res.status(), StatusCode::OK);
    assert_eq!(
        usdt_res
            .headers()
            .get("x-data-freshness")
            .unwrap()
            .to_str()
            .unwrap(),
        "fresh"
    );
    let usdt_json = read_json(usdt_res).await;
    assert_eq!(usdt_json["meta"]["freshness"], "fresh");
    assert!(usdt_json["meta"]["age_sec"].as_i64().unwrap() < 60);

    // 2. /api/v1/markets/fiat, /markets/gold, /markets/fiat/USD, /assets?category=fiat, and /markets all report STALE + accurate age_sec.
    for path in [
        "/api/v1/markets/fiat",
        "/api/v1/markets/gold",
        "/api/v1/markets/fiat/USD",
        "/api/v1/assets?category=fiat",
        "/api/v1/markets",
    ] {
        let res = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "failed on {path}");
        assert_eq!(
            res.headers()
                .get("x-data-freshness")
                .unwrap()
                .to_str()
                .unwrap(),
            "stale",
            "expected X-Data-Freshness: stale on {path}"
        );
        assert_eq!(
            res.headers()
                .get(header::CACHE_CONTROL)
                .unwrap()
                .to_str()
                .unwrap(),
            "no-cache",
            "expected Cache-Control: no-cache on {path}"
        );
        let age_hdr: i64 = res
            .headers()
            .get(header::AGE)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            age_hdr >= 595,
            "expected Age >= 595 on {path}, got {age_hdr}"
        );
        let body = read_json(res).await;
        assert_eq!(
            body["meta"]["freshness"], "stale",
            "meta.freshness on {path}"
        );
        assert!(
            body["meta"]["age_sec"].as_i64().unwrap() >= 595,
            "meta.age_sec on {path}"
        );
        assert_eq!(
            body["meta"]["source_status"], "degraded",
            "meta.source_status on {path}"
        );
    }

    // 3. Once TGJU recovers, /api/v1/markets/fiat immediately flips back to fresh & ok.
    let mut recovered_snap = (*snapshot_tx.borrow()).as_ref().clone();
    recovered_snap.tgju_fetched_at_unix = Some(now - 5);
    recovered_snap.tgju_version += 1;
    let mut rec_sources = recovered_snap.sources.to_vec();
    if let Some(st) = rec_sources
        .iter_mut()
        .find(|s| s.id == SourceId::TgjuMarket)
    {
        st.consecutive_failures = 0;
        st.last_error = None;
        st.last_success_unix = Some(now - 5);
    }
    recovered_snap.sources = Arc::from(rec_sources);
    snapshot_tx.send(Arc::new(recovered_snap)).unwrap();

    let fiat_ok = app
        .oneshot(
            Request::get("/api/v1/markets/fiat")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fiat_ok.status(), StatusCode::OK);
    assert_eq!(
        fiat_ok
            .headers()
            .get("x-data-freshness")
            .unwrap()
            .to_str()
            .unwrap(),
        "fresh"
    );
    let fiat_ok_json = read_json(fiat_ok).await;
    assert_eq!(fiat_ok_json["meta"]["freshness"], "fresh");
    assert_eq!(fiat_ok_json["meta"]["source_status"], "ok");
    assert!(fiat_ok_json["meta"]["age_sec"].as_i64().unwrap() < 30);
}
