//! Exhaustive RFC 9457 (`application/problem+json`) error catalog mapped to Axum responses.
//!
//! Guarantees zero internal stack traces or raw SQL errors ever leak to clients.

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::config::ValidationViolation;

/// Machine-readable error codes published in RFC 9457 `error_code` and `docs/ERRORS.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidQueryParam,
    UnsupportedAsset,
    AuthMissingOrInvalid,
    AdminApiDisabled,
    ResourceNotFound,
    PollInProgress,
    PayloadTooLarge,
    ConfigOutOfBounds,
    WebhookUrlBlocked,
    RateLimitExceeded,
    SseLimitReached,
    QuorumNotMet,
    UpstreamUnavailable,
    InternalError,
}

impl ErrorCode {
    /// Complete list of all error codes (used by `tests/openapi_contract.rs` to prevent doc drift).
    pub const ALL: [Self; 14] = [
        Self::InvalidQueryParam,
        Self::UnsupportedAsset,
        Self::AuthMissingOrInvalid,
        Self::AdminApiDisabled,
        Self::ResourceNotFound,
        Self::PollInProgress,
        Self::PayloadTooLarge,
        Self::ConfigOutOfBounds,
        Self::WebhookUrlBlocked,
        Self::RateLimitExceeded,
        Self::SseLimitReached,
        Self::QuorumNotMet,
        Self::UpstreamUnavailable,
        Self::InternalError,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidQueryParam => "INVALID_QUERY_PARAM",
            Self::UnsupportedAsset => "UNSUPPORTED_ASSET",
            Self::AuthMissingOrInvalid => "AUTH_MISSING_OR_INVALID",
            Self::AdminApiDisabled => "ADMIN_API_DISABLED",
            Self::ResourceNotFound => "RESOURCE_NOT_FOUND",
            Self::PollInProgress => "POLL_IN_PROGRESS",
            Self::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
            Self::ConfigOutOfBounds => "CONFIG_OUT_OF_BOUNDS",
            Self::WebhookUrlBlocked => "WEBHOOK_URL_BLOCKED",
            Self::RateLimitExceeded => "RATE_LIMIT_EXCEEDED",
            Self::SseLimitReached => "SSE_LIMIT_REACHED",
            Self::QuorumNotMet => "QUORUM_NOT_MET",
            Self::UpstreamUnavailable => "UPSTREAM_UNAVAILABLE",
            Self::InternalError => "INTERNAL_ERROR",
        }
    }

    pub const fn slug(self) -> &'static str {
        match self {
            Self::InvalidQueryParam => "invalid-query-param",
            Self::UnsupportedAsset => "unsupported-asset",
            Self::AuthMissingOrInvalid => "auth-missing-or-invalid",
            Self::AdminApiDisabled => "admin-api-disabled",
            Self::ResourceNotFound => "resource-not-found",
            Self::PollInProgress => "poll-in-progress",
            Self::PayloadTooLarge => "payload-too-large",
            Self::ConfigOutOfBounds => "config-out-of-bounds",
            Self::WebhookUrlBlocked => "webhook-url-blocked",
            Self::RateLimitExceeded => "rate-limit-exceeded",
            Self::SseLimitReached => "sse-limit-reached",
            Self::QuorumNotMet => "quorum-not-met",
            Self::UpstreamUnavailable => "upstream-unavailable",
            Self::InternalError => "internal-error",
        }
    }

    pub const fn status(self) -> StatusCode {
        match self {
            Self::InvalidQueryParam | Self::UnsupportedAsset => StatusCode::BAD_REQUEST,
            Self::AuthMissingOrInvalid => StatusCode::UNAUTHORIZED,
            Self::AdminApiDisabled => StatusCode::FORBIDDEN,
            Self::ResourceNotFound => StatusCode::NOT_FOUND,
            Self::PollInProgress => StatusCode::CONFLICT,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::ConfigOutOfBounds | Self::WebhookUrlBlocked => StatusCode::UNPROCESSABLE_ENTITY,
            Self::RateLimitExceeded => StatusCode::TOO_MANY_REQUESTS,
            Self::SseLimitReached | Self::QuorumNotMet | Self::UpstreamUnavailable => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub const fn title(self) -> &'static str {
        match self {
            Self::InvalidQueryParam => "Invalid Query or Request Parameter",
            Self::UnsupportedAsset => "Unsupported Asset Symbol",
            Self::AuthMissingOrInvalid => "Missing or Invalid Authentication",
            Self::AdminApiDisabled => "Admin API Disabled (Fail-Closed)",
            Self::ResourceNotFound => "Resource Not Found",
            Self::PollInProgress => "Manual Poll Already In Progress or Cooling Down",
            Self::PayloadTooLarge => "Request Payload Too Large",
            Self::ConfigOutOfBounds => "Configuration Value Out of Safety Bounds",
            Self::WebhookUrlBlocked => "Webhook URL Blocked by Anti-SSRF Policy",
            Self::RateLimitExceeded => "Rate Limit Exceeded",
            Self::SseLimitReached => "SSE Subscriber Capacity Reached",
            Self::QuorumNotMet => "Market Quorum Not Met",
            Self::UpstreamUnavailable => "Upstream Market Sources Unavailable",
            Self::InternalError => "Internal Server Error",
        }
    }

    pub const fn retryable(self) -> bool {
        matches!(
            self,
            Self::PollInProgress
                | Self::RateLimitExceeded
                | Self::SseLimitReached
                | Self::QuorumNotMet
                | Self::UpstreamUnavailable
                | Self::InternalError
        )
    }
}

/// RFC 9457 `application/problem+json` response body.
#[derive(Debug, Clone, Serialize)]
pub struct ProblemDetails {
    #[serde(rename = "type")]
    pub problem_type: String,
    pub title: String,
    pub status: u16,
    pub detail: String,
    pub instance: String,
    pub error_code: ErrorCode,
    pub trace_id: String,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_sec: Option<u64>,
    pub docs_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invalid_params: Option<Vec<ValidationViolation>>,
}

/// Typed HTTP error convertible directly into an RFC 9457 Axum response.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub code: ErrorCode,
    pub detail: String,
    pub instance: String,
    pub trace_id: String,
    pub retry_after_sec: Option<u64>,
    pub invalid_params: Option<Vec<ValidationViolation>>,
}

impl ApiError {
    pub fn new(
        code: ErrorCode,
        detail: impl Into<String>,
        instance: impl Into<String>,
        trace_id: impl Into<String>,
    ) -> Self {
        Self {
            code,
            detail: detail.into(),
            instance: instance.into(),
            trace_id: trace_id.into(),
            retry_after_sec: None,
            invalid_params: None,
        }
    }

    #[must_use]
    pub fn with_retry_after(mut self, secs: u64) -> Self {
        self.retry_after_sec = Some(secs);
        self
    }

    #[must_use]
    pub fn with_invalid_params(mut self, params: Vec<ValidationViolation>) -> Self {
        self.invalid_params = Some(params);
        self
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.code.status();
        let slug = self.code.slug();
        let body = ProblemDetails {
            problem_type: format!(
                "https://github.com/FReak4L/usdtapi/blob/main/docs/ERRORS.md#{slug}"
            ),
            title: self.code.title().to_owned(),
            status: status.as_u16(),
            detail: self.detail,
            instance: self.instance,
            error_code: self.code,
            trace_id: self.trace_id,
            retryable: self.code.retryable(),
            retry_after_sec: self.retry_after_sec,
            docs_url: format!("/docs#errors-{slug}"),
            invalid_params: self.invalid_params,
        };

        let json_bytes = serde_json::to_vec(&body)
            .unwrap_or_else(|_| br#"{"title":"Internal Server Error","status":500}"#.to_vec());

        let mut res = Response::new(axum::body::Body::from(json_bytes));
        *res.status_mut() = status;
        res.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json; charset=utf-8"),
        );
        if let Some(secs) = self.retry_after_sec
            && let Ok(val) = HeaderValue::from_str(&secs.to_string())
        {
            res.headers_mut().insert(header::RETRY_AFTER, val);
        }
        res
    }
}
