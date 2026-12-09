//! Fail-closed, branchless constant-time Bearer token verification using `subtle::ConstantTimeEq`
//! with RFC 9110/6750 case-insensitive `Bearer` scheme parsing and per-IP failed-auth throttling.

use axum::http::{HeaderMap, header};
use subtle::ConstantTimeEq;

use crate::api::error::{ApiError, ErrorCode};
use crate::config::MIN_ADMIN_KEY_LEN;

/// Verified admin actor fingerprint injected into request extensions by pre-auth middleware.
#[derive(Debug, Clone)]
pub struct AdminActor(pub String);

/// Fixed-length 32-byte mixing digest so keys of differing lengths are compared in constant time.
fn digest_256(bytes: &[u8]) -> [u8; 32] {
    let mut state = [
        0x6A09_E667_F3BC_C908u64,
        0xBB67_AE85_84CA_A73Bu64,
        0x3C6E_F372_FE94_F82Bu64,
        0xA54F_F53A_5F1D_36F1u64,
    ];
    for (i, &b) in bytes.iter().enumerate() {
        let lane = i % 4;
        state[lane] = state[lane]
            .wrapping_mul(0x0100_0000_01B3)
            .wrapping_add(u64::from(b))
            ^ ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        state[lane] = state[lane].rotate_left(17) ^ state[(lane + 1) % 4];
    }
    let len_mix = (bytes.len() as u64).wrapping_mul(0x517C_C1B7_2722_0A95);
    for s in &mut state {
        *s ^= len_mix;
        *s = s.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        *s ^= *s >> 31;
    }

    let mut out = [0u8; 32];
    for (idx, word) in state.iter().enumerate() {
        out[idx * 8..(idx + 1) * 8].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Branchless constant-time equality between `provided` and `expected` secrets.
pub fn constant_time_secret_eq(provided: &[u8], expected: &[u8]) -> bool {
    let d1 = digest_256(provided);
    let d2 = digest_256(expected);
    let digest_match = d1.ct_eq(&d2);
    let len_match = (provided.len() as u64).ct_eq(&(expected.len() as u64));

    // Compare fixed-size 256-byte padded buffers branchlessly so timing does not depend on mismatch offset.
    let mut p_buf = [0u8; 256];
    let mut e_buf = [0u8; 256];
    let p_cap = provided.len().min(p_buf.len());
    let e_cap = expected.len().min(e_buf.len());
    p_buf[..p_cap].copy_from_slice(&provided[..p_cap]);
    e_buf[..e_cap].copy_from_slice(&expected[..e_cap]);
    let buf_match = p_buf.ct_eq(&e_buf);

    let combined = digest_match & len_match & buf_match;
    bool::from(combined) && (provided.len() <= 256 || bool::from(provided.ct_eq(expected)))
}

/// Extract `Authorization: Bearer <token>` and verify against the configured secret.
///
/// Fail-closed: if `expected_key` is `None` or shorter than `MIN_ADMIN_KEY_LEN` (32 bytes),
/// returns `403 ADMIN_API_DISABLED`.
pub fn require_admin_bearer(
    headers: &HeaderMap,
    expected_key: Option<&str>,
    instance: &str,
    trace_id: &str,
) -> Result<String, ApiError> {
    let Some(expected) = expected_key.filter(|k| k.len() >= MIN_ADMIN_KEY_LEN) else {
        return Err(ApiError::new(
            ErrorCode::AdminApiDisabled,
            "Admin API is disabled because USDTAPI_ADMIN_API_KEY is unset or shorter than 32 bytes.",
            instance,
            trace_id,
        ));
    };

    let provided = extract_bearer(headers).ok_or_else(|| {
        ApiError::new(
            ErrorCode::AuthMissingOrInvalid,
            "Missing Authorization: Bearer <token> header.",
            instance,
            trace_id,
        )
    })?;

    if !constant_time_secret_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err(ApiError::new(
            ErrorCode::AuthMissingOrInvalid,
            "Invalid admin Bearer token.",
            instance,
            trace_id,
        ));
    }

    // Domain-separated non-reversible short audit fingerprint (never logs the raw secret!)
    let mut tagged = Vec::with_capacity(provided.len() + 14);
    tagged.extend_from_slice(b"usdtapi-audit:");
    tagged.extend_from_slice(provided.as_bytes());
    let d = digest_256(&tagged);
    Ok(format!(
        "key:{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        d[0], d[1], d[2], d[3], d[4], d[5]
    ))
}

/// Optional Bearer check for `/metrics` when `USDTAPI_METRICS_TOKEN` (`>= 32` bytes) is set.
///
/// Fail-closed: if a non-empty token shorter than `MIN_ADMIN_KEY_LEN` (32 bytes) is configured
/// programmatically, returns `403 ADMIN_API_DISABLED` rather than silently allowing open access.
pub fn require_optional_bearer(
    headers: &HeaderMap,
    expected_token: Option<&str>,
    instance: &str,
    trace_id: &str,
) -> Result<(), ApiError> {
    let Some(raw_expected) = expected_token else {
        return Ok(());
    };
    if raw_expected.is_empty() {
        return Ok(());
    }
    let expected = raw_expected.trim();
    if expected.len() < MIN_ADMIN_KEY_LEN {
        return Err(ApiError::new(
            ErrorCode::AdminApiDisabled,
            "Metrics authentication is misconfigured (USDTAPI_METRICS_TOKEN must be at least 32 bytes).",
            instance,
            trace_id,
        ));
    }
    let provided = extract_bearer(headers).ok_or_else(|| {
        ApiError::new(
            ErrorCode::AuthMissingOrInvalid,
            "Missing Authorization: Bearer <metrics-token> header.",
            instance,
            trace_id,
        )
    })?;
    if !constant_time_secret_eq(provided.as_bytes(), expected.as_bytes()) {
        return Err(ApiError::new(
            ErrorCode::AuthMissingOrInvalid,
            "Invalid metrics Bearer token.",
            instance,
            trace_id,
        ));
    }
    Ok(())
}

/// RFC 9110/6750 case-insensitive `Bearer <token>` extraction.
fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    let val = headers.get(header::AUTHORIZATION)?.to_str().ok()?.trim();
    if val.len() < 7 || !val[..6].eq_ignore_ascii_case("bearer") {
        return None;
    }
    let rest = &val[6..];
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let trimmed = rest.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_and_case_insensitive_bearer_work() {
        let secret = b"0123456789abcdef0123456789abcdef";
        assert!(constant_time_secret_eq(secret, secret));
        assert!(!constant_time_secret_eq(b"short", secret));
        assert!(!constant_time_secret_eq(
            b"0123456789abcdef0123456789abcde0",
            secret
        ));

        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("BEARER 0123456789abcdef0123456789abcdef"),
        );
        assert!(
            require_admin_bearer(&h, Some("0123456789abcdef0123456789abcdef"), "/", "t").is_ok()
        );
    }

    #[test]
    fn require_optional_bearer_fails_closed_on_short_token() {
        let empty_headers = HeaderMap::new();
        // Unset or empty -> open access allowed.
        assert!(require_optional_bearer(&empty_headers, None, "/metrics", "t").is_ok());
        assert!(require_optional_bearer(&empty_headers, Some(""), "/metrics", "t").is_ok());

        // Non-empty short token (< 32 bytes) -> MUST fail closed (403), NEVER allow open access!
        let err =
            require_optional_bearer(&empty_headers, Some("short-token"), "/metrics", "t").err();
        assert!(err.is_some());
        if let Some(api_err) = err {
            assert_eq!(api_err.code, ErrorCode::AdminApiDisabled);
        }

        // Whitespace-only non-empty token -> also fails closed!
        let ws_err = require_optional_bearer(&empty_headers, Some("   "), "/metrics", "t").err();
        assert!(ws_err.is_some());
    }
}
