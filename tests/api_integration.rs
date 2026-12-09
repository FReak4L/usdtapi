//! End-to-end HTTP integration tests exercising public market endpoints,
//! conditional `ETag`/`304`, filtering/pagination, converter, history, health,
//! Prometheus logarithmic histograms, and RFC 9457 fallback responses.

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
use usdtapi::domain::{
    AssetCategory, CryptoAsset, MarketSnapshot, RawExchangeQuote, SourceId, SourceTier, TgjuAsset,
};
use usdtapi::jalali::{format_jalali_tehran, format_rfc3339_utc, now_unix_secs};
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::quality::{QualityParams, evaluate_usdt_quotes};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

fn build_test_app(admin_key: Option<&str>) -> (axum::Router, Store) {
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
        fetched_at_unix: now,
        fetched_at_utc: format_rfc3339_utc(now),
        fetched_at_jalali: format_jalali_tehran(now),
        usdt: Some(usdt_snap),
        crypto: vec![CryptoAsset {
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
        }],
        gold: vec![TgjuAsset {
            key: "geram18".to_owned(),
            symbol: "GERAM18".to_owned(),
            name_en: "18K Gold Gram".to_owned(),
            name_fa: "طلای ۱۸ عیار".to_owned(),
            category: AssetCategory::Gold,
            price_toman: Some(26_144_800),
            price_rial: Some(261_448_000),
            price_usd: None,
            change_val: 120_000,
            change_pct: 0.46,
            updated_time: "19:00".to_owned(),
        }],
        fiat: vec![TgjuAsset {
            key: "price_dollar_rl".to_owned(),
            symbol: "USD".to_owned(),
            name_en: "US Dollar".to_owned(),
            name_fa: "دلار آمریکا".to_owned(),
            category: AssetCategory::Fiat,
            price_toman: Some(298_000),
            price_rial: Some(2_980_000),
            price_usd: None,
            change_val: 1_000,
            change_pct: 0.34,
            updated_time: "19:00".to_owned(),
        }],
        sources: Vec::new(),
    };

    let (snapshot_tx, snapshot_rx) = watch::channel(Arc::new(snap));
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(32);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (poller_settings_tx, poller_settings_rx) =
        watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    let client = build_http_client(None).expect("reqwest client");
    let poller = Arc::new(MarketPoller::new(
        client,
        snapshot_tx,
        event_tx.clone(),
        poller_settings_rx,
    ));

    let env = EnvConfig {
        bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
        db_path: ":memory:".to_owned(),
        admin_api_key: admin_key.map(ToOwned::to_owned),
        metrics_token: None,
        upstream_proxy_url: None,
        trusted_proxies: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        log_format: "text".to_owned(),
        cors_origins: "*".to_owned(),
    };

    let state = AppState {
        env: Arc::new(env),
        store: store.clone(),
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

    (build_router(state), store)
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
