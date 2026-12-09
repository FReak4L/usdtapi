//! Exhaustive RFC 9457 (`application/problem+json`) error catalog and strict
//! `ApiJson`/`ApiQuery`/`ApiPath` extractors ensuring zero plain-text rejections.

use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request};
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::config::ValidationViolation;
use crate::jalali::now_unix_secs;

/// Machine-readable error codes published in RFC 9457 `error_code` and `docs/ERRORS.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidQueryParam,
    UnsupportedAsset,
    AuthMissingOrInvalid,
    AdminApiDisabled,
    ResourceNotFound,
    MethodNotAllowed,
    RequestTimeout,
    PollInProgress,
    PayloadTooLarge,
    UnsupportedMediaType,
    MalformedJson,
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
    pub const ALL: [Self; 18] = [
        Self::InvalidQueryParam,
        Self::UnsupportedAsset,
        Self::AuthMissingOrInvalid,
        Self::AdminApiDisabled,
        Self::ResourceNotFound,
        Self::MethodNotAllowed,
        Self::RequestTimeout,
        Self::PollInProgress,
        Self::PayloadTooLarge,
        Self::UnsupportedMediaType,
        Self::MalformedJson,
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
            Self::MethodNotAllowed => "METHOD_NOT_ALLOWED",
            Self::RequestTimeout => "REQUEST_TIMEOUT",
            Self::PollInProgress => "POLL_IN_PROGRESS",
            Self::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
            Self::UnsupportedMediaType => "UNSUPPORTED_MEDIA_TYPE",
            Self::MalformedJson => "MALFORMED_JSON",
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
            Self::MethodNotAllowed => "method-not-allowed",
            Self::RequestTimeout => "request-timeout",
            Self::PollInProgress => "poll-in-progress",
            Self::PayloadTooLarge => "payload-too-large",
            Self::UnsupportedMediaType => "unsupported-media-type",
            Self::MalformedJson => "malformed-json",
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
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::PollInProgress => StatusCode::CONFLICT,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::MalformedJson | Self::ConfigOutOfBounds | Self::WebhookUrlBlocked => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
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
            Self::MethodNotAllowed => "Method Not Allowed",
            Self::RequestTimeout => "Request Timeout",
            Self::PollInProgress => "Manual Poll Already In Progress or Cooling Down",
            Self::PayloadTooLarge => "Request Payload Too Large",
            Self::UnsupportedMediaType => "Unsupported Media Type",
            Self::MalformedJson => "Malformed JSON Body",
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
            Self::RequestTimeout
                | Self::PollInProgress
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
    pub status_override: Option<StatusCode>,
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
            status_override: None,
            detail: detail.into(),
            instance: instance.into(),
            trace_id: trace_id.into(),
            retry_after_sec: None,
            invalid_params: None,
        }
    }

    #[must_use]
    pub const fn with_status(mut self, status: StatusCode) -> Self {
        self.status_override = Some(status);
        self
    }

    #[must_use]
    pub const fn with_retry_after(mut self, secs: u64) -> Self {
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
        let status = self.status_override.unwrap_or_else(|| self.code.status());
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
        // RFC 9110 §15.5.2: 401 Unauthorized MUST include WWW-Authenticate challenge header.
        if status == StatusCode::UNAUTHORIZED {
            res.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        if let Some(secs) = self.retry_after_sec
            && let Ok(val) = HeaderValue::from_str(&secs.to_string())
        {
            res.headers_mut().insert(header::RETRY_AFTER, val);
        }
        res
    }
}

fn trace_from_parts(parts: &Parts) -> String {
    parts
        .headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| format!("req_{}", now_unix_secs()), ToOwned::to_owned)
}

/// RFC 9457-compliant JSON extractor rejecting malformed JSON / wrong `Content-Type`
/// as `application/problem+json` (never plain text).
#[derive(Debug)]
pub struct ApiJson<T>(pub T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let instance = req.uri().path().to_owned();
        let trace_id = req
            .headers()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map_or_else(|| format!("req_{}", now_unix_secs()), ToOwned::to_owned);

        match axum::Json::<T>::from_request(req, state).await {
            Ok(axum::Json(val)) => Ok(Self(val)),
            Err(rejection) => {
                use axum::extract::rejection::JsonRejection;
                match rejection {
                    JsonRejection::MissingJsonContentType(_) => Err(ApiError::new(
                        ErrorCode::UnsupportedMediaType,
                        "Expected request with `Content-Type: application/json`.",
                        instance,
                        trace_id,
                    )),
                    JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_) => {
                        Err(ApiError::new(
                            ErrorCode::MalformedJson,
                            "Malformed or invalid JSON request body.",
                            instance,
                            trace_id,
                        ))
                    }
                    JsonRejection::BytesRejection(ref bytes_err)
                        if bytes_err.status() == StatusCode::PAYLOAD_TOO_LARGE =>
                    {
                        Err(ApiError::new(
                            ErrorCode::PayloadTooLarge,
                            "Request body exceeds maximum allowed size of 16 KiB.",
                            instance,
                            trace_id,
                        ))
                    }
                    other => {
                        let st = other.status();
                        let code = if st == StatusCode::PAYLOAD_TOO_LARGE {
                            ErrorCode::PayloadTooLarge
                        } else {
                            ErrorCode::MalformedJson
                        };
                        Err(ApiError::new(
                            code,
                            format!("Malformed or invalid JSON request body ({})", st.as_u16()),
                            instance,
                            trace_id,
                        ))
                    }
                }
            }
        }
    }
}

/// RFC 9457-compliant Query extractor rejecting missing/invalid query params as `application/problem+json`.
#[derive(Debug)]
pub struct ApiQuery<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let instance = parts.uri.path().to_owned();
        let trace_id = trace_from_parts(parts);
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(val)) => Ok(Self(val)),
            Err(_) => Err(ApiError::new(
                ErrorCode::InvalidQueryParam,
                "Missing or malformed query parameter.",
                instance,
                trace_id,
            )),
        }
    }
}

/// RFC 9457-compliant Path extractor rejecting malformed path params as `application/problem+json`.
#[derive(Debug)]
pub struct ApiPath<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiPath<T>
where
    S: Send + Sync,
    T: DeserializeOwned + Send,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let instance = parts.uri.path().to_owned();
        let trace_id = trace_from_parts(parts);
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(val)) => Ok(Self(val)),
            Err(_) => Err(ApiError::new(
                ErrorCode::InvalidQueryParam,
                "Malformed path parameter.",
                instance,
                trace_id,
            )),
        }
    }
}
