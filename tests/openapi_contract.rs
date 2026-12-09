//! Automated `OpenAPI` 3.1.0 and Error Catalog anti-drift contract tests.
//!
//! Ensures `openapi/openapi.json` and `docs/ERRORS.md` never fall behind
//! registered Axum routes or `ErrorCode` variants.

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
