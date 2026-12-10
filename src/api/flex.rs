#![allow(clippy::items_after_statements)]
//! Flexible additive `v1` endpoints: unified `/api/v1/assets` discovery with
//! `?unit=` and allowlisted sparse `?fields=`, single-asset & single-exchange detail,
//! `/api/v1/usdt/validators`, `/api/v1/usdt/arbitrage`, atomic `POST /api/v1/convert/batch`,
//! and RFC 4180 CSV export helpers.

use std::collections::HashSet;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use crate::api::AppState;
use crate::api::error::{ApiError, ApiJson, ApiPath, ApiQuery, ErrorCode};
use crate::api::handlers::{
    ResponseMeta, build_meta, build_meta_for_domain, json_with_scoped_etag, request_trace_id,
};
use crate::catalog::CatalogCategory;
use crate::convert::{ConversionMetric, ConversionResult, ConvertError, convert_assets};
use crate::domain::{AssetCategory, MarketSnapshot, SnapshotDomain};
use crate::jalali::{format_rfc3339_utc, normalize_exchange_slug, now_unix_secs};
use crate::quality::scan_arbitrage;

/// Target presentation unit for `?unit=toman|rial|usd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisplayUnit {
    Toman,
    Rial,
    Usd,
}

impl DisplayUnit {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "toman" | "irt" | "tmn" => Some(Self::Toman),
            "rial" | "irr" | "rls" => Some(Self::Rial),
            "usd" | "usdt" => Some(Self::Usd),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Toman => "toman",
            Self::Rial => "rial",
            Self::Usd => "usd",
        }
    }
}

/// Allowlisted fields accepted by `?fields=...` on `/api/v1/assets`.
const ALLOWED_ASSET_FIELDS: &[&str] = &[
    "symbol",
    "key",
    "category",
    "name_en",
    "name_fa",
    "price_toman",
    "price_micro_toman",
    "price_rial",
    "price_usd",
    "display_price",
    "display_unit",
    "unit_multiplier",
    "change_24h_pct",
    "updated_time",
];

/// Unified asset representation spanning USDT, Crypto, Gold, Coin, and Fiat.
#[derive(Debug, Clone, Serialize)]
pub struct UnifiedAsset {
    pub symbol: String,
    pub key: String,
    pub category: CatalogCategory,
    pub name_en: String,
    pub name_fa: String,
    pub price_toman: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_micro_toman: Option<i64>,
    pub price_rial: Option<i64>,
    pub price_usd: Option<f64>,
    pub display_price: Option<f64>,
    pub display_unit: &'static str,
    pub unit_multiplier: u32,
    pub change_24h_pct: Option<f64>,
    pub updated_time: String,
}

fn compute_display_price(
    unit: DisplayUnit,
    price_toman: Option<i64>,
    price_micro_toman: Option<i64>,
    price_usd: Option<f64>,
    usdt_median: Option<i64>,
) -> Option<f64> {
    let toman_f = price_micro_toman
        .filter(|&v| v > 0)
        .map(|m| (m as f64) / 1_000_000.0)
        .or_else(|| price_toman.filter(|&v| v > 0).map(|t| t as f64))
        .or_else(|| {
            let u = usdt_median.filter(|&v| v > 0)?;
            let usd = price_usd.filter(|&v| v > 0.0)?;
            Some(usd * (u as f64))
        });

    match unit {
        DisplayUnit::Toman => toman_f.map(|v| (v * 100.0).round() / 100.0),
        DisplayUnit::Rial => toman_f.map(|v| (v * 1000.0).round() / 100.0),
        DisplayUnit::Usd => price_usd.filter(|&v| v > 0.0).or_else(|| {
            let u = usdt_median.filter(|&v| v > 0)?;
            toman_f.map(|t| ((t / (u as f64)) * 1_000_000.0).round() / 1_000_000.0)
        }),
    }
}

/// Flatten all active domains in `snap` into a unified searchable asset list.
pub fn build_unified_assets(snap: &MarketSnapshot, unit: DisplayUnit) -> Vec<UnifiedAsset> {
    let usdt_median = snap
        .usdt
        .as_ref()
        .map(|u| u.stats.median_toman)
        .filter(|&m| m > 0);
    let mut out = Vec::with_capacity(1 + snap.crypto.len() + snap.gold.len() + snap.fiat.len());

    if let Some(ref usdt) = snap.usdt
        && usdt.stats.median_toman > 0
    {
        let m = usdt.stats.median_toman;
        out.push(UnifiedAsset {
            symbol: "USDT".to_owned(),
            key: "usdt".to_owned(),
            category: CatalogCategory::Stablecoin,
            name_en: "Tether (USDT/IRT Consensus)".to_owned(),
            name_fa: "تتر (میانگین صرافی‌های ایران)".to_owned(),
            price_toman: Some(m),
            price_micro_toman: Some(m.saturating_mul(1_000_000)),
            price_rial: Some(usdt.stats.median_rial),
            price_usd: Some(1.0),
            display_price: compute_display_price(unit, Some(m), None, Some(1.0), usdt_median),
            display_unit: unit.as_str(),
            unit_multiplier: 1,
            change_24h_pct: None,
            updated_time: usdt.fetched_at_utc.clone(),
        });
    }

    for c in snap.crypto.iter() {
        let p_toman = (c.price_toman > 0).then_some(c.price_toman);
        let p_rial = (c.price_rial > 0).then_some(c.price_rial);
        let p_usd = (c.price_usd > 0.0).then_some(c.price_usd);
        out.push(UnifiedAsset {
            symbol: c.symbol.clone(),
            key: c.symbol.to_ascii_lowercase(),
            category: CatalogCategory::Crypto,
            name_en: c.name.clone(),
            name_fa: c.name_fa.clone(),
            price_toman: p_toman,
            price_micro_toman: p_toman.map(|v| v.saturating_mul(1_000_000)),
            price_rial: p_rial,
            price_usd: p_usd,
            display_price: compute_display_price(unit, p_toman, None, p_usd, usdt_median),
            display_unit: unit.as_str(),
            unit_multiplier: 1,
            change_24h_pct: Some(c.change_24h_pct),
            updated_time: snap.fetched_at_utc.clone(),
        });
    }

    for a in snap.gold.iter().chain(snap.fiat.iter()) {
        let cat = match a.category {
            AssetCategory::Gold => CatalogCategory::Gold,
            AssetCategory::Coin => CatalogCategory::Coin,
            AssetCategory::Fiat => CatalogCategory::Fiat,
        };
        out.push(UnifiedAsset {
            symbol: a.symbol.clone(),
            key: a.key.clone(),
            category: cat,
            name_en: a.name_en.clone(),
            name_fa: a.name_fa.clone(),
            price_toman: a.price_toman,
            price_micro_toman: a.price_micro_toman,
            price_rial: a.price_rial,
            price_usd: a.price_usd,
            display_price: compute_display_price(
                unit,
                a.price_toman,
                a.price_micro_toman,
                a.price_usd,
                usdt_median,
            ),
            display_unit: unit.as_str(),
            unit_multiplier: a.unit_multiplier,
            change_24h_pct: Some(a.change_pct),
            updated_time: a.updated_time.clone(),
        });
    }

    out
}

fn project_asset_fields(assets: &[UnifiedAsset], fields: &[String]) -> Vec<serde_json::Value> {
    let keep: HashSet<&str> = fields.iter().map(String::as_str).collect();
    assets
        .iter()
        .filter_map(|item| {
            let mut val = serde_json::to_value(item).ok()?;
            if let Some(map) = val.as_object_mut() {
                map.retain(|k, _| keep.contains(k.as_str()));
            }
            Some(val)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// 1. GET /api/v1/assets (Unified Search, Filter, Unit & Sparse Fieldsets)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct AssetsQuery {
    pub category: Option<String>,
    pub q: Option<String>,
    pub unit: Option<String>,
    pub fields: Option<String>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

/// `GET /api/v1/assets?category=crypto,gold,coin,fiat&q=...&unit=toman|rial|usd&fields=...`
pub async fn get_assets(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<AssetsQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let default_unit = if cfg.http.default_currency_unit.eq_ignore_ascii_case("IRR") {
        DisplayUnit::Rial
    } else {
        DisplayUnit::Toman
    };
    let unit = match query.unit.as_deref() {
        Some(raw) => DisplayUnit::parse(raw).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidQueryParam,
                "unit must be one of: toman, rial, usd",
                "/api/v1/assets",
                trace_id.clone(),
            )
        })?,
        None => default_unit,
    };

    let cat_filter: Option<Vec<CatalogCategory>> = if let Some(ref raw_cats) = query.category {
        let mut parsed = Vec::new();
        for part in raw_cats.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let Some(c) = CatalogCategory::parse(part) else {
                return Err(ApiError::new(
                    ErrorCode::InvalidQueryParam,
                    format!(
                        "invalid category '{part}'; expected stablecoin, crypto, gold, coin, or fiat"
                    ),
                    "/api/v1/assets",
                    trace_id,
                ));
            };
            parsed.push(c);
        }
        Some(parsed)
    } else {
        None
    };

    let selected_fields: Option<Vec<String>> = if let Some(ref raw_fields) = query.fields {
        let mut out = Vec::new();
        for f in raw_fields
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !ALLOWED_ASSET_FIELDS.contains(&f) {
                return Err(ApiError::new(
                    ErrorCode::InvalidQueryParam,
                    format!("unsupported field '{f}' in sparse fieldset"),
                    "/api/v1/assets",
                    trace_id,
                ));
            }
            out.push(f.to_owned());
        }
        if out.is_empty() { None } else { Some(out) }
    } else {
        None
    };

    let limit = query.limit.unwrap_or(100);
    if !(1..=200).contains(&limit) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "limit must be in range 1..=200",
            "/api/v1/assets",
            trace_id,
        ));
    }
    let offset = query.offset.unwrap_or(0);

    let q_lower = query
        .q
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let mut filtered: Vec<UnifiedAsset> = build_unified_assets(&snap, unit)
        .into_iter()
        .filter(|a| {
            cat_filter
                .as_ref()
                .is_none_or(|cats| cats.contains(&a.category))
        })
        .filter(|a| {
            q_lower.as_ref().is_none_or(|q| {
                a.symbol.to_ascii_lowercase().contains(q)
                    || a.key.to_ascii_lowercase().contains(q)
                    || a.name_en.to_ascii_lowercase().contains(q)
                    || a.name_fa.contains(q.as_str())
            })
        })
        .collect();

    let total = filtered.len();
    let page: Vec<UnifiedAsset> = filtered.drain(..).skip(offset).take(limit).collect();
    let has_more = offset.saturating_add(page.len()) < total;

    let scope = format!(
        "assets|cat={}|q={}|unit={}|f={}|l={limit}|o={offset}",
        query.category.as_deref().unwrap_or(""),
        q_lower.as_deref().unwrap_or(""),
        unit.as_str(),
        query.fields.as_deref().unwrap_or(""),
    );

    #[derive(Serialize)]
    struct Pagination {
        total: usize,
        limit: usize,
        offset: usize,
        has_more: bool,
    }

    let domain = match cat_filter.as_deref() {
        Some(cats)
            if !cats.is_empty() && cats.iter().all(|c| *c == CatalogCategory::Stablecoin) =>
        {
            SnapshotDomain::Usdt
        }
        Some(cats) if !cats.is_empty() && cats.iter().all(|c| *c == CatalogCategory::Crypto) => {
            SnapshotDomain::Crypto
        }
        Some(cats)
            if !cats.is_empty()
                && cats.iter().all(|c| {
                    matches!(
                        c,
                        CatalogCategory::Gold | CatalogCategory::Coin | CatalogCategory::Fiat
                    )
                }) =>
        {
            SnapshotDomain::Tgju
        }
        _ => SnapshotDomain::All,
    };

    if let Some(ref fields) = selected_fields {
        let projected = project_asset_fields(&page, fields);
        #[derive(Serialize)]
        struct ProjectedAssetsResponse {
            meta: ResponseMeta,
            unit: &'static str,
            pagination: Pagination,
            assets: Vec<serde_json::Value>,
        }
        let body = ProjectedAssetsResponse {
            meta: build_meta_for_domain(&snap, &cfg, domain),
            unit: unit.as_str(),
            pagination: Pagination {
                total,
                limit,
                offset,
                has_more,
            },
            assets: projected,
        };
        Ok(json_with_scoped_etag(
            &scope,
            domain,
            &req_headers,
            &snap,
            &cfg,
            &body,
        ))
    } else {
        #[derive(Serialize)]
        struct AssetsResponse {
            meta: ResponseMeta,
            unit: &'static str,
            pagination: Pagination,
            assets: Vec<UnifiedAsset>,
        }
        let body = AssetsResponse {
            meta: build_meta_for_domain(&snap, &cfg, domain),
            unit: unit.as_str(),
            pagination: Pagination {
                total,
                limit,
                offset,
                has_more,
            },
            assets: page,
        };
        Ok(json_with_scoped_etag(
            &scope,
            domain,
            &req_headers,
            &snap,
            &cfg,
            &body,
        ))
    }
}

// ---------------------------------------------------------------------------
// 2. GET /api/v1/markets/{category}/{symbol}
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct UnitQuery {
    pub unit: Option<String>,
}

/// `GET /api/v1/markets/{category}/{symbol}` — Single-asset fast lookup with domain-scoped `ETag`.
pub async fn get_market_asset(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiPath((category_raw, symbol_raw)): ApiPath<(String, String)>,
    ApiQuery(query): ApiQuery<UnitQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let instance = format!("/api/v1/markets/{category_raw}/{symbol_raw}");
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let Some(cat) = CatalogCategory::parse(&category_raw) else {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            format!("unsupported market category '{category_raw}'"),
            &instance,
            trace_id,
        ));
    };

    let unit = match query.unit.as_deref() {
        Some(raw) => DisplayUnit::parse(raw).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidQueryParam,
                "unit must be one of: toman, rial, usd",
                &instance,
                trace_id.clone(),
            )
        })?,
        None => DisplayUnit::Toman,
    };

    let target = symbol_raw.trim();
    let found = build_unified_assets(&snap, unit)
        .into_iter()
        .find(|a| {
            a.category == cat
                && (a.symbol.eq_ignore_ascii_case(target) || a.key.eq_ignore_ascii_case(target))
        })
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::ResourceNotFound,
                format!(
                    "Asset '{symbol_raw}' not found in category '{}'.",
                    cat.as_str()
                ),
                &instance,
                trace_id,
            )
        })?;

    let domain = match cat {
        CatalogCategory::Stablecoin => SnapshotDomain::Usdt,
        CatalogCategory::Crypto => SnapshotDomain::Crypto,
        CatalogCategory::Gold | CatalogCategory::Coin | CatalogCategory::Fiat => {
            SnapshotDomain::Tgju
        }
    };

    #[derive(Serialize)]
    struct SingleAssetResponse {
        meta: ResponseMeta,
        asset: UnifiedAsset,
    }
    let scope = format!(
        "mkt-asset|{}|{}|{}",
        cat.as_str(),
        found.symbol,
        unit.as_str()
    );
    let body = SingleAssetResponse {
        meta: build_meta_for_domain(&snap, &cfg, domain),
        asset: found,
    };
    Ok(json_with_scoped_etag(
        &scope,
        domain,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

// ---------------------------------------------------------------------------
// 3. GET /api/v1/usdt/exchanges/{slug}
// ---------------------------------------------------------------------------

/// `GET /api/v1/usdt/exchanges/{slug}` — Deep per-exchange quote, trust score, and connector health.
pub async fn get_usdt_exchange_detail(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiPath(slug_raw): ApiPath<String>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let instance = format!("/api/v1/usdt/exchanges/{slug_raw}");
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "No USDT snapshot available yet.",
            &instance,
            trace_id,
        )
        .with_retry_after(5));
    };

    let slug = normalize_exchange_slug(&slug_raw);
    let trusted = usdt.trusted.iter().find(|t| t.slug == slug);
    let excluded = usdt.excluded.iter().find(|e| e.slug == slug);
    let bad_bid = usdt.bad_bids.iter().find(|b| b.slug == slug);
    let health = snap.sources.iter().find(|s| s.id.as_str() == slug);

    if trusted.is_none() && excluded.is_none() && health.is_none() {
        return Err(ApiError::new(
            ErrorCode::ResourceNotFound,
            format!("Exchange '{slug_raw}' not present in current snapshot."),
            &instance,
            trace_id,
        ));
    }

    let status = if trusted.is_some() {
        "trusted"
    } else if excluded.is_some() {
        "excluded"
    } else {
        "no_quote"
    };

    let body = serde_json::json!({
        "meta": build_meta(&snap, &cfg),
        "slug": slug,
        "status": status,
        "trusted": trusted,
        "excluded": excluded,
        "bad_bid": bad_bid,
        "source_health": health,
    });
    Ok(json_with_scoped_etag(
        &format!("ex-detail|{slug}"),
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

// ---------------------------------------------------------------------------
// 4. GET /api/v1/usdt/validators
// ---------------------------------------------------------------------------

/// `GET /api/v1/usdt/validators` — Live telemetry across all 10 exchange validation stages.
pub async fn get_usdt_validators(
    State(state): State<AppState>,
    req_headers: HeaderMap,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "No USDT snapshot available yet.",
            "/api/v1/usdt/validators",
            trace_id,
        )
        .with_retry_after(5));
    };

    let body = serde_json::json!({
        "meta": build_meta(&snap, &cfg),
        "volatile": usdt.stats.volatile,
        "quorum_drift": usdt.stats.quorum_drift,
        "quorum_tier": usdt.stats.quorum_tier,
        "trusted_count": usdt.stats.trusted_count,
        "excluded_count": usdt.stats.excluded_count,
        "bad_bid_count": usdt.stats.bad_bid_count,
        "thresholds": &cfg.quality,
        "validators": &usdt.validators,
    });
    Ok(json_with_scoped_etag(
        "usdt-validators",
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

// ---------------------------------------------------------------------------
// 5. GET /api/v1/usdt/arbitrage
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct ArbitrageQuery {
    pub min_bps: Option<f64>,
    pub fee_bps: Option<f64>,
}

/// `GET /api/v1/usdt/arbitrage?min_bps=10&fee_bps=35` — Net-of-fee cross-exchange arbitrage scanner.
pub async fn get_usdt_arbitrage(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiQuery(query): ApiQuery<ArbitrageQuery>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();

    let fee_bps = query.fee_bps.unwrap_or(cfg.quality.default_arb_fee_bps);
    if !fee_bps.is_finite() || !(0.0..=500.0).contains(&fee_bps) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "fee_bps must be in range 0..=500",
            "/api/v1/usdt/arbitrage",
            trace_id,
        ));
    }
    let min_bps = query.min_bps.unwrap_or(0.0);
    if !min_bps.is_finite() || !(-500.0..=5000.0).contains(&min_bps) {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "min_bps must be in range -500..=5000",
            "/api/v1/usdt/arbitrage",
            trace_id,
        ));
    }

    let Some(ref usdt) = snap.usdt else {
        return Err(ApiError::new(
            ErrorCode::UpstreamUnavailable,
            "No USDT snapshot available yet.",
            "/api/v1/usdt/arbitrage",
            trace_id,
        )
        .with_retry_after(5));
    };

    let opportunities = scan_arbitrage(&usdt.trusted, fee_bps, min_bps);
    let body = serde_json::json!({
        "meta": build_meta(&snap, &cfg),
        "fee_bps": fee_bps,
        "min_bps": min_bps,
        "count": opportunities.len(),
        "opportunities": opportunities,
    });
    Ok(json_with_scoped_etag(
        &format!("usdt-arb|{fee_bps:.2}|{min_bps:.2}"),
        SnapshotDomain::Usdt,
        &req_headers,
        &snap,
        &cfg,
        &body,
    ))
}

// ---------------------------------------------------------------------------
// 6. POST /api/v1/convert/batch (Atomic Multi-Item Conversion)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct BatchConvertRequest {
    pub items: Vec<BatchConvertItem>,
    #[serde(default)]
    pub strict: bool,
}

#[derive(Debug, Deserialize)]
pub struct BatchConvertItem {
    pub id: Option<String>,
    pub amount: f64,
    pub from: String,
    pub to: String,
    pub metric: Option<String>,
}

#[derive(Debug, Serialize)]
struct BatchConvertItemOutcome {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    conversion: Option<ConversionResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// `POST /api/v1/convert/batch` — Atomic `<= 50`-item conversion against a single snapshot.
pub async fn post_convert_batch(
    State(state): State<AppState>,
    req_headers: HeaderMap,
    ApiJson(req): ApiJson<BatchConvertRequest>,
) -> Result<Response, ApiError> {
    let trace_id = request_trace_id(&req_headers);
    if req.items.is_empty() || req.items.len() > 50 {
        return Err(ApiError::new(
            ErrorCode::InvalidQueryParam,
            "items must contain between 1 and 50 conversion entries",
            "/api/v1/convert/batch",
            trace_id,
        ));
    }

    let snap = state.snapshot_rx.borrow().clone();
    let cfg = state.config_rx.borrow().clone();
    let expires_unix = now_unix_secs().saturating_add(cfg.http.cache_max_age_sec.max(15) as i64);

    let mut outcomes = Vec::with_capacity(req.items.len());
    for item in req.items {
        let metric = match item.metric.as_deref() {
            Some(raw) => match ConversionMetric::parse(raw) {
                Some(m) => m,
                None if req.strict => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidQueryParam,
                        format!("invalid metric '{raw}'"),
                        "/api/v1/convert/batch",
                        trace_id,
                    ));
                }
                None => {
                    outcomes.push(BatchConvertItemOutcome {
                        id: item.id,
                        ok: false,
                        conversion: None,
                        error: Some(format!("invalid metric '{raw}'")),
                    });
                    continue;
                }
            },
            None => ConversionMetric::Median,
        };

        match convert_assets(&snap, item.amount, &item.from, &item.to, metric) {
            Ok(conv) => outcomes.push(BatchConvertItemOutcome {
                id: item.id,
                ok: true,
                conversion: Some(conv),
                error: None,
            }),
            Err(err) if req.strict => {
                let (code, retry_after) = match err {
                    ConvertError::InvalidAmount => (ErrorCode::InvalidQueryParam, None),
                    ConvertError::UnsupportedAsset(_) => (ErrorCode::UnsupportedAsset, None),
                    ConvertError::MarketDataUnavailable(_) => {
                        (ErrorCode::UpstreamUnavailable, Some(10))
                    }
                };
                let mut api_err =
                    ApiError::new(code, err.to_string(), "/api/v1/convert/batch", trace_id);
                if let Some(secs) = retry_after {
                    api_err = api_err.with_retry_after(secs);
                }
                return Err(api_err);
            }
            Err(err) => outcomes.push(BatchConvertItemOutcome {
                id: item.id,
                ok: false,
                conversion: None,
                error: Some(err.to_string()),
            }),
        }
    }

    Ok(Json(serde_json::json!({
        "snapshot_version": snap.version,
        "fetched_at_utc": snap.fetched_at_utc,
        "quote_expires_at_utc": format_rfc3339_utc(expires_unix),
        "count": outcomes.len(),
        "results": outcomes,
    }))
    .into_response())
}

// ---------------------------------------------------------------------------
// RFC 4180 CSV Export Helper (Formula-Injection Safe)
// ---------------------------------------------------------------------------

/// Escape a single CSV cell per RFC 4180 while neutralizing spreadsheet formula prefixes (`=+-@\t\r`).
pub fn csv_escape(cell: &str) -> String {
    let safe = if cell.starts_with(['=', '+', '-', '@', '\t', '\r']) {
        format!("'{cell}")
    } else {
        cell.to_owned()
    };
    if safe.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

/// Wrap CSV text in a proper `text/csv; charset=utf-8` response with `Vary` header.
pub fn csv_response(body: String, filename: &str) -> Response {
    let mut res = (StatusCode::OK, body).into_response();
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    res.headers_mut().insert(
        header::VARY,
        HeaderValue::from_static("Accept, Accept-Encoding"),
    );
    if let Ok(disp) = HeaderValue::from_str(&format!("inline; filename=\"{filename}\"")) {
        res.headers_mut().insert(header::CONTENT_DISPOSITION, disp);
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_escape_neutralizes_all_spreadsheet_formula_prefixes_including_tab_and_cr() {
        assert_eq!(csv_escape("=CMD|' /C calc'!A0"), "'=CMD|' /C calc'!A0");
        assert_eq!(csv_escape("+1+1"), "'+1+1");
        assert_eq!(csv_escape("-2+3"), "'-2+3");
        assert_eq!(csv_escape("@SUM(1,2)"), "\"'@SUM(1,2)\"");
        assert_eq!(csv_escape("\t=1+1"), "'\t=1+1");
        assert_eq!(csv_escape("\r=1+1"), "\"'\r=1+1\"");
        assert_eq!(csv_escape("normal_value"), "normal_value");
    }
}
