//! Automated `OpenAPI` 3.1.0 and Error Catalog anti-drift contract tests.
//!
//! Ensures `openapi/openapi.json` and `docs/ERRORS.md` never fall behind
//! registered Axum routes, crate version, response schemas, or `ErrorCode` variants.

#![allow(clippy::expect_used)]

use std::collections::BTreeSet;

use usdtapi::api::error::ErrorCode;
use usdtapi::api::handlers::OPENAPI_JSON;
use usdtapi::api::router::REGISTERED_API_PATHS;

#[test]
fn openapi_is_valid_3_1_and_matches_all_registered_routes() {
    let spec: serde_json::Value =
        serde_json::from_str(OPENAPI_JSON).expect("valid openapi/openapi.json");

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
                                .and_then(serde_json::Value::as_object)
                                .is_some_and(|c| !c.is_empty()),
                            "{method} {path} response {code} is missing a content schema"
                        );
                    }
                }
            }
        }
    }

    // Verify v0.2.0 schema additions (`tier2_only`, `default_currency_unit`, rollback `?version=`).
    let quorum_enum = spec["components"]["schemas"]["QuorumTier"]["enum"]
        .as_array()
        .expect("QuorumTier enum");
    assert!(
        quorum_enum.iter().any(|v| v.as_str() == Some("tier2_only")),
        "QuorumTier enum must include tier2_only"
    );
    assert!(
        spec["components"]["schemas"]["ResponseMeta"]["properties"]
            .get("default_currency_unit")
            .is_some(),
        "ResponseMeta must document default_currency_unit"
    );
    let rollback_params = spec["paths"]["/api/v1/admin/config/rollback"]["post"]["parameters"]
        .as_array()
        .expect("rollback parameters");
    assert!(
        rollback_params
            .iter()
            .any(|p| p["name"].as_str() == Some("version")),
        "rollback endpoint must document ?version= query parameter"
    );
}

#[test]
fn openapi_and_error_docs_cover_every_error_code_variant() {
    let spec: serde_json::Value =
        serde_json::from_str(OPENAPI_JSON).expect("valid openapi/openapi.json");

    let enum_vals: BTreeSet<&str> = spec["components"]["schemas"]["ErrorCode"]["enum"]
        .as_array()
        .expect("missing ErrorCode enum in openapi.json")
        .iter()
        .filter_map(serde_json::Value::as_str)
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
