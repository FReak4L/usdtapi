//! Automated `OpenAPI` 3.1.0 and Error Catalog anti-drift contract tests.
//!
//! Ensures `openapi/openapi.json` and `docs/ERRORS.md` never fall behind
//! registered Axum routes, crate version, live HTTP JSON response payloads,
//! query/header parameters, media types, or `ErrorCode` variants.

#![allow(clippy::expect_used)]

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use serde_json::Value;
use tokio::sync::{Mutex, broadcast, watch};
use tower::ServiceExt;

use usdtapi::alerts::build_webhook_client;
use usdtapi::api::AppState;
use usdtapi::api::error::ErrorCode;
use usdtapi::api::handlers::OPENAPI_JSON;
use usdtapi::api::metrics::MetricsRegistry;
use usdtapi::api::ratelimit::RateLimiter;
use usdtapi::api::router::{REGISTERED_API_PATHS, build_router};
use usdtapi::config::{EnvConfig, RuntimeConfig};
use usdtapi::domain::{
    AssetCategory, CircuitState, CryptoAsset, MarketSnapshot, RawExchangeQuote, SourceHealth,
    SourceId, SourceTier, TgjuAsset,
};
use usdtapi::jalali::{format_jalali_tehran, format_rfc3339_utc, now_unix_secs};
use usdtapi::poller::{MarketPoller, MarketStreamEvent};
use usdtapi::quality::{QualityParams, evaluate_usdt_quotes};
use usdtapi::sources::build_http_client;
use usdtapi::storage::Store;

#[test]
fn openapi_is_valid_3_1_and_matches_all_registered_routes() {
    let spec: Value = serde_json::from_str(OPENAPI_JSON).expect("valid openapi/openapi.json");

    assert_eq!(spec["openapi"].as_str(), Some("3.1.0"));
    assert_eq!(
        spec["info"]["version"].as_str(),
        Some(env!("CARGO_PKG_VERSION")),
        "openapi/openapi.json info.version must match Cargo.toml package version"
    );

    let paths_obj = spec["paths"]
        .as_object()
        .expect("openapi.json missing paths object");

    let spec_paths: BTreeSet<&str> = paths_obj.keys().map(String::as_str).collect();
    let code_paths: BTreeSet<&str> = REGISTERED_API_PATHS.iter().copied().collect();

    let missing_in_spec: Vec<&str> = code_paths.difference(&spec_paths).copied().collect();
    let extra_in_spec: Vec<&str> = spec_paths.difference(&code_paths).copied().collect();

    assert!(
        missing_in_spec.is_empty(),
        "Routes mounted in Axum but missing from openapi/openapi.json: {missing_in_spec:?}"
    );
    assert!(
        extra_in_spec.is_empty(),
        "Routes documented in openapi/openapi.json but not mounted in Axum: {extra_in_spec:?}"
    );

    // Every 200/201 operation response MUST define a typed `content` block (`CR-M18`).
    for (path, item) in paths_obj {
        let Some(methods) = item.as_object() else {
            continue;
        };
        for (method, op) in methods {
            if let Some(responses) = op["responses"].as_object() {
                for code in ["200", "201"] {
                    if let Some(resp) = responses.get(code) {
                        assert!(
                            resp.get("content")
                                .and_then(Value::as_object)
                                .is_some_and(|c| !c.is_empty()),
                            "{method} {path} response {code} is missing a content schema"
                        );
                    }
                }
            }
        }
    }

    // Verify v0.3.1 schema additions, parameters, headers, and CSV media types.
    let quorum_enum = spec["components"]["schemas"]["QuorumTier"]["enum"]
        .as_array()
        .expect("QuorumTier enum");
    assert!(
        quorum_enum.iter().any(|v| v.as_str() == Some("tier2_only")),
        "QuorumTier enum must include tier2_only"
    );
    let unit_enum = spec["components"]["schemas"]["ResponseMeta"]["properties"]
        ["default_currency_unit"]["enum"]
        .as_array()
        .expect("ResponseMeta.default_currency_unit enum");
    assert_eq!(
        unit_enum,
        &vec![Value::from("IRT"), Value::from("IRR")],
        "ResponseMeta.default_currency_unit must match IRT/IRR serialization"
    );

    let has_param = |path: &str, method: &str, name: &str, location: &str| -> bool {
        spec["paths"][path][method]["parameters"]
            .as_array()
            .is_some_and(|params| {
                params
                    .iter()
                    .any(|p| p["name"].as_str() == Some(name) && p["in"].as_str() == Some(location))
            })
    };

    assert!(has_param("/api/v1/usdt", "get", "allow_degraded", "query"));
    assert!(has_param("/api/v1/history/daily", "get", "from", "query"));
    assert!(has_param("/api/v1/history/daily", "get", "to", "query"));
    assert!(has_param("/api/v1/history/daily", "get", "format", "query"));
    assert!(has_param(
        "/api/v1/history/samples",
        "get",
        "format",
        "query"
    ));
    assert!(has_param("/api/v1/stream", "get", "events", "query"));
    assert!(has_param("/api/v1/stream", "get", "min_delta_bps", "query"));
    assert!(has_param(
        "/api/v1/stream",
        "get",
        "Last-Event-ID",
        "header"
    ));
    assert!(has_param(
        "/api/v1/admin/config/rollback",
        "post",
        "version",
        "query"
    ));

    // CSV media type support on both history endpoints.
    assert!(
        spec["paths"]["/api/v1/history/daily"]["get"]["responses"]["200"]["content"]
            .get("text/csv")
            .is_some(),
        "/api/v1/history/daily must document text/csv response"
    );
    assert!(
        spec["paths"]["/api/v1/history/samples"]["get"]["responses"]["200"]["content"]
            .get("text/csv")
            .is_some(),
        "/api/v1/history/samples must document text/csv response"
    );

    // Typed schemas on /api/v1/assets and /api/v1/convert/batch (no untyped object stubs).
    assert_eq!(
        spec["paths"]["/api/v1/assets"]["get"]["responses"]["200"]["content"]["application/json"]
            ["schema"]["$ref"]
            .as_str(),
        Some("#/components/schemas/AssetsResponse")
    );
    assert_eq!(
        spec["paths"]["/api/v1/convert/batch"]["post"]["requestBody"]["content"]
            ["application/json"]["schema"]["$ref"]
            .as_str(),
        Some("#/components/schemas/BatchConvertRequest")
    );
    assert_eq!(
        spec["paths"]["/api/v1/convert/batch"]["post"]["responses"]["200"]["content"]
            ["application/json"]["schema"]["$ref"]
            .as_str(),
        Some("#/components/schemas/BatchConvertResponse")
    );
}

#[test]
fn openapi_and_error_docs_cover_every_error_code_variant() {
    let spec: Value = serde_json::from_str(OPENAPI_JSON).expect("valid openapi/openapi.json");

    let enum_vals: BTreeSet<&str> = spec["components"]["schemas"]["ErrorCode"]["enum"]
        .as_array()
        .expect("missing ErrorCode enum in openapi.json")
        .iter()
        .filter_map(Value::as_str)
        .collect();

    let errors_md = include_str!("../docs/ERRORS.md");

    for code in ErrorCode::ALL {
        assert!(
            enum_vals.contains(code.as_str()),
            "ErrorCode::{} missing from openapi/openapi.json ErrorCode enum",
            code.as_str()
        );
        let anchor = format!("### `{}`", code.slug());
        assert!(
            errors_md.contains(&anchor),
            "ErrorCode::{} anchor '{anchor}' missing from docs/ERRORS.md",
            code.as_str()
        );
    }
    assert_eq!(enum_vals.len(), ErrorCode::ALL.len());
}

const TEST_ADMIN_KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

async fn build_seeded_router() -> axum::Router {
    let now = now_unix_secs();
    let store = Store::open(":memory:").expect("in-memory sqlite");
    let runtime_cfg = RuntimeConfig::default();

    // Seed quotes that exercise trusted, excluded (outlier), and bad_bids (inverted bid).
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
            bid_toman: 310_000, // Inverted bid (> ask) -> triggers bad_bids entry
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
            bid_toman: 298_300,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: Some(now - 25),
            url: "https://ompfinex.com/markets/usdt-irr".to_owned(),
        },
        RawExchangeQuote {
            slug: "tabdeal".to_owned(),
            name: "تبدیل".to_owned(),
            source: SourceId::Tabdeal,
            tier: SourceTier::Tier1Direct,
            ask_toman: 420_000, // Extreme outlier -> triggers excluded entry
            bid_toman: 419_000,
            high_toman: None,
            low_toman: None,
            change_24h_pct: None,
            quoted_at_unix: Some(now - 5),
            url: "https://tabdeal.org/buy-usdt".to_owned(),
        },
    ];

    let usdt_snap = evaluate_usdt_quotes(raw_quotes, &QualityParams::default(), now, None);
    store
        .record_sample(now, usdt_snap.stats.clone())
        .await
        .expect("seed history sample");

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
        sources: Arc::from([SourceHealth {
            id: SourceId::Nobitex,
            tier: SourceTier::Tier1Direct,
            enabled: true,
            poll_interval_sec: 30,
            timeout_ms: 6_000,
            circuit_state: CircuitState::Closed,
            consecutive_failures: 0,
            last_success_unix: Some(now),
            last_success_utc: Some(format_rfc3339_utc(now)),
            last_error: None,
            last_latency_ms: Some(42),
            last_quote_count: 1,
            etag_hits: 0,
            next_retry_unix: None,
        }]),
    };

    let (snap_tx, snap_rx) = watch::channel(Arc::new(snap));
    let (cfg_tx, cfg_rx) = watch::channel(Arc::new(runtime_cfg.clone()));
    let (poller_tx, poller_rx) = watch::channel(Arc::new(runtime_cfg.to_poller_settings()));
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, _) = broadcast::channel::<MarketStreamEvent>(16);

    let http = build_http_client(None).expect("http client");
    let webhook = build_webhook_client().expect("webhook client");
    let metrics = Arc::new(MetricsRegistry::new());
    let poller = Arc::new(MarketPoller::new(
        http,
        snap_tx,
        event_tx.clone(),
        poller_rx,
    ));

    let state = AppState {
        env: Arc::new(EnvConfig {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
            db_path: ":memory:".to_owned(),
            admin_api_key: Some(TEST_ADMIN_KEY.to_owned()),
            metrics_token: None,
            webhook_secret: None,
            upstream_proxy_url: None,
            trusted_proxies: Vec::new(),
            log_format: "text".to_owned(),
            cors_origins: "*".to_owned(),
        }),
        snapshot_rx: snap_rx,
        event_tx,
        config_rx: cfg_rx,
        config_tx: cfg_tx,
        poller_settings_tx: poller_tx,
        config_write_lock: Arc::new(Mutex::new(())),
        store,
        poller,
        rate_limiter: Arc::new(RateLimiter::new()),
        metrics,
        webhook_client: webhook,
        shutdown_rx,
    };

    build_router(state)
}

fn resolve_schema<'a>(spec: &'a Value, schema: &'a Value) -> &'a Value {
    if let Some(ref_path) = schema.get("$ref").and_then(Value::as_str) {
        let name = ref_path
            .strip_prefix("#/components/schemas/")
            .expect("supported local schema ref");
        &spec["components"]["schemas"][name]
    } else {
        schema
    }
}

fn assert_value_matches_schema(spec: &Value, schema: &Value, value: &Value, ctx: &str) {
    let resolved = resolve_schema(spec, schema);

    if let Some(any_of) = resolved.get("anyOf").and_then(Value::as_array) {
        if value.is_null() {
            assert!(
                any_of.iter().any(|s| s["type"].as_str() == Some("null")),
                "{ctx}: got null but anyOf does not allow null"
            );
            return;
        }
        let non_null = any_of
            .iter()
            .find(|s| s["type"].as_str() != Some("null"))
            .expect("non-null branch in anyOf");
        assert_value_matches_schema(spec, non_null, value, ctx);
        return;
    }

    if let Some(one_of) = resolved.get("oneOf").and_then(Value::as_array) {
        let matched = one_of.iter().any(|branch| {
            let b = resolve_schema(spec, branch);
            let Some(props) = b.get("properties").and_then(Value::as_object) else {
                return false;
            };
            let Some(obj) = value.as_object() else {
                return false;
            };
            let all_keys_known = obj.keys().all(|k| props.contains_key(k));
            let all_required_present =
                b.get("required")
                    .and_then(Value::as_array)
                    .is_none_or(|reqs| {
                        reqs.iter()
                            .filter_map(Value::as_str)
                            .all(|r| obj.contains_key(r))
                    });
            all_keys_known && all_required_present
        });
        assert!(
            matched,
            "{ctx}: value does not match any oneOf branch in schema"
        );
        return;
    }

    if value.is_null() {
        let allows_null = match resolved.get("type") {
            Some(Value::String(s)) => s == "null",
            Some(Value::Array(arr)) => arr.iter().any(|v| v.as_str() == Some("null")),
            _ => false,
        };
        assert!(
            allows_null,
            "{ctx}: unexpected null value for non-nullable schema {resolved}"
        );
        return;
    }

    if let Some(enum_vals) = resolved.get("enum").and_then(Value::as_array) {
        assert!(
            enum_vals.contains(value),
            "{ctx}: value {value} not in schema enum {enum_vals:?}"
        );
        return;
    }

    if let Some(obj) = value.as_object() {
        if let Some(props) = resolved.get("properties").and_then(Value::as_object) {
            if let Some(reqs) = resolved.get("required").and_then(Value::as_array) {
                for req in reqs.iter().filter_map(Value::as_str) {
                    assert!(
                        obj.contains_key(req),
                        "{ctx}: required schema field '{req}' missing in live JSON response (keys={:?})",
                        obj.keys().collect::<Vec<_>>()
                    );
                }
            }
            for (k, v) in obj {
                assert!(
                    props.contains_key(k),
                    "{ctx}: live JSON field '{k}' missing from OpenAPI schema properties (schema keys={:?})",
                    props.keys().collect::<Vec<_>>()
                );
                if let Some(prop_schema) = props.get(k) {
                    assert_value_matches_schema(spec, prop_schema, v, &format!("{ctx}.{k}"));
                }
            }
        } else if let Some(addl) = resolved.get("additionalProperties") {
            for (k, v) in obj {
                assert_value_matches_schema(spec, addl, v, &format!("{ctx}.{k}"));
            }
        }
    } else if let Some(arr) = value.as_array()
        && let Some(item_schema) = resolved.get("items")
    {
        for (idx, item) in arr.iter().enumerate() {
            assert_value_matches_schema(spec, item_schema, item, &format!("{ctx}[{idx}]"));
        }
    }
}

async fn request_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    auth: bool,
    body_json: Option<&str>,
    expected_status: StatusCode,
) -> Value {
    let mut builder = Request::builder().method(method).uri(uri);
    if auth {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {TEST_ADMIN_KEY}"));
    }
    let req = if let Some(raw) = body_json {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(raw.to_owned()))
            .expect("request")
    } else {
        builder.body(Body::empty()).expect("request")
    };

    let res = app.clone().oneshot(req).await.expect("oneshot");
    assert_eq!(
        res.status(),
        expected_status,
        "unexpected status for {uri}: {}",
        res.status()
    );
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .expect("read body");
    serde_json::from_slice(&bytes).expect("valid JSON response")
}

#[tokio::test]
async fn live_http_responses_match_openapi_component_schemas_with_zero_drift() {
    let spec: Value = serde_json::from_str(OPENAPI_JSON).expect("valid openapi/openapi.json");
    let app = build_seeded_router().await;

    let get_cases = [
        ("/api/v1/usdt", "UsdtSummaryResponse", false),
        ("/api/v1/usdt/exchanges", "UsdtExchangesResponse", false),
        (
            "/api/v1/usdt/exchanges/nobitex",
            "ExchangeDetailResponse",
            false,
        ),
        ("/api/v1/usdt/top", "UsdtTopResponse", false),
        ("/api/v1/usdt/excluded", "UsdtExcludedResponse", false),
        ("/api/v1/usdt/validators", "UsdtValidatorsResponse", false),
        ("/api/v1/usdt/arbitrage", "UsdtArbitrageResponse", false),
        ("/api/v1/assets", "AssetsResponse", false),
        ("/api/v1/markets", "MarketsOverviewResponse", false),
        ("/api/v1/markets/crypto", "AssetListResponse", false),
        ("/api/v1/markets/gold", "AssetListResponse", false),
        ("/api/v1/markets/fiat", "AssetListResponse", false),
        ("/api/v1/markets/crypto/BTC", "SingleAssetResponse", false),
        (
            "/api/v1/convert?amount=10&from=USDT&to=IRT",
            "ConvertResponse",
            false,
        ),
        ("/api/v1/history/daily", "DailyHistoryResponse", false),
        ("/api/v1/history/samples", "SamplesHistoryResponse", false),
        ("/api/v1/admin/config", "RuntimeConfig", true),
        ("/health/live", "HealthLiveResponse", false),
        ("/health/ready", "HealthReadyResponse", false),
    ];

    for (uri, schema_name, auth) in get_cases {
        let payload = request_json(&app, Method::GET, uri, auth, None, StatusCode::OK).await;
        let schema = &spec["components"]["schemas"][schema_name];
        assert!(
            schema.is_object(),
            "missing schema {schema_name} in openapi.json"
        );
        assert_value_matches_schema(&spec, schema, &payload, &format!("GET {uri}"));
    }

    // Verify POST /api/v1/convert/batch live response against BatchConvertResponse.
    let batch_payload = request_json(
        &app,
        Method::POST,
        "/api/v1/convert/batch",
        false,
        Some(r#"{"items":[{"id":"1","amount":10,"from":"USDT","to":"IRT"}]}"#),
        StatusCode::OK,
    )
    .await;
    assert_value_matches_schema(
        &spec,
        &spec["components"]["schemas"]["BatchConvertResponse"],
        &batch_payload,
        "POST /api/v1/convert/batch",
    );

    // Verify POST /api/v1/alerts & GET /api/v1/alerts live responses against AlertRule / AlertsListResponse.
    let created_alert = request_json(
        &app,
        Method::POST,
        "/api/v1/alerts",
        true,
        Some(
            r#"{"label":"contract-test","asset":"USDT","direction":"above","target_toman":400000}"#,
        ),
        StatusCode::CREATED,
    )
    .await;
    assert_value_matches_schema(
        &spec,
        &spec["components"]["schemas"]["AlertRule"],
        &created_alert,
        "POST /api/v1/alerts",
    );

    let alerts_list = request_json(
        &app,
        Method::GET,
        "/api/v1/alerts",
        true,
        None,
        StatusCode::OK,
    )
    .await;
    assert_value_matches_schema(
        &spec,
        &spec["components"]["schemas"]["AlertsListResponse"],
        &alerts_list,
        "GET /api/v1/alerts",
    );
}
