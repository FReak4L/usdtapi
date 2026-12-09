# Exhaustive Error Handling Guide (RFC 9457 Problem Details)

Every error returned by `usdtapi` (including `404` unknown paths, `413` oversized payloads, `422` invalid runtime config, `429` rate limits, and `503` quorum degradation) conforms strictly to **[RFC 9457](https://www.rfc-editor.org/rfc/rfc9457)** with `Content-Type: application/problem+json; charset=utf-8`.

Internal stack traces, SQLite error strings, and secret tokens are **never** exposed to clients.

## Standard Envelope Structure

```json
{
  "type": "https://github.com/FReak4L/usdtapi/blob/main/docs/ERRORS.md#config-out-of-bounds",
  "title": "Configuration Value Out of Safety Bounds",
  "status": 422,
  "detail": "One or more configuration fields violate compile-time safety bounds.",
  "instance": "/api/v1/admin/config",
  "error_code": "CONFIG_OUT_OF_BOUNDS",
  "trace_id": "req_693621a0_00001c",
  "retryable": false,
  "docs_url": "/docs#errors-config-out-of-bounds",
  "invalid_params": [
    {
      "field": "sources.nobitex.poll_interval_sec",
      "reason": "must be in range 15..=3600"
    }
  ]
}
```

| Field | Type | Description |
|---|---|---|
| `type` | URI | Canonical documentation anchor for this error class |
| `title` | string | Short, stable human-readable summary |
| `status` | integer | Exact HTTP status code |
| `detail` | string | Occurrence-specific explanation safe for clients |
| `instance` | string | Request path that produced the error |
| `error_code` | enum | Stable machine-readable `SCREAMING_SNAKE_CASE` identifier |
| `trace_id` | string | Correlates with `X-Request-Id` and server `tracing` logs |
| `retryable` | boolean | Whether an automated client should retry |
| `retry_after_sec` | integer? | Wait duration in seconds (also emitted as `Retry-After` HTTP header) |
| `docs_url` | string | Interactive Scalar `/docs` anchor |
| `invalid_params` | array? | Per-field validation failures (`[{ "field", "reason" }]`) |

---

## Complete Error Code Matrix (`18` Codes)

| HTTP | `error_code` | Retryable | Exact Trigger Cause | Client Remediation |
|---:|---|:---:|---|---|
| `400` | [`INVALID_QUERY_PARAM`](#invalid-query-param) | No | Out-of-range `limit`/`days`/`n`, invalid `sort`/`order`/`metric`, bad `YYYY-MM-DD`, or non-positive `amount`/`target_toman` | Fix query/body parameters per `invalid_params` |
| `400` | [`UNSUPPORTED_ASSET`](#unsupported-asset) | No | Unknown `from`/`to` symbol on `/api/v1/convert` or `/api/v1/convert/batch`, or unsupported/quote-unit (`IRT`/`IRR`) asset on `POST /api/v1/alerts` | Use any of the 109 built-in assets (`/api/v1/assets`), `IRT`/`IRR` (converter), or configured custom watchlist |
| `401` | [`AUTH_MISSING_OR_INVALID`](#auth-missing-or-invalid) | No | Missing or mismatched `Authorization: Bearer <token>` on admin, alert, or token-protected `/metrics` endpoints | Send valid Bearer token |
| `403` | [`ADMIN_API_DISABLED`](#admin-api-disabled) | No | Fail-closed security guard: `USDTAPI_ADMIN_API_KEY` is unset or `< 32` bytes on the server | Configure a `>= 32`-byte `USDTAPI_ADMIN_API_KEY` in server ENV |
| `404` | [`RESOURCE_NOT_FOUND`](#resource-not-found) | No | Unknown route, unknown built-in `source_id`, missing `alert_id`, or no previous config version for rollback | Verify resource ID or check `/openapi.json` |
| `405` | [`METHOD_NOT_ALLOWED`](#method-not-allowed) | No | HTTP verb is not registered for the matched path (RFC 9110 `Allow` header preserved) | Use one of the HTTP methods listed in the `Allow` response header |
| `408` | [`REQUEST_TIMEOUT`](#request-timeout) | **Yes** | Request exceeded the global `30s` server execution deadline | Retry the request with backoff |
| `409` | [`POLL_IN_PROGRESS`](#poll-in-progress) | **Yes** | Concurrent `POST /api/v1/admin/poll` while a poll is already running or within `manual_poll_cooldown_sec` | Wait `Retry-After` seconds before retrying |
| `413` | [`PAYLOAD_TOO_LARGE`](#payload-too-large) | No | Request JSON body exceeds the `16 KiB` security cap | Shrink request payload below `16,384` bytes |
| `415` | [`UNSUPPORTED_MEDIA_TYPE`](#unsupported-media-type) | No | JSON endpoint called without `Content-Type: application/json` | Set `Content-Type: application/json` header |
| `422` | [`MALFORMED_JSON`](#malformed-json) | No | Request JSON body has syntax errors or fails schema deserialization | Fix JSON syntax and field types per `/openapi.json` |
| `422` | [`CONFIG_OUT_OF_BOUNDS`](#config-out-of-bounds) | No | `PATCH /api/v1/admin/config` or `/sources/{id}` violates hard compile-time `min..=max` bounds or submits an unknown source ID | Inspect `invalid_params` and adjust within [docs/CONFIGURATION.md](./CONFIGURATION.md) bounds |
| `422` | [`WEBHOOK_URL_BLOCKED`](#webhook-url-blocked) | No | Alert `webhook_url` violates anti-SSRF policy (non-HTTPS, credentials, localhost/internal host, private/loopback/CGNAT/IMDS/ULA/mapped-IPv6 IP) | Supply a globally routable `https://` endpoint |
| `429` | [`RATE_LIMIT_EXCEEDED`](#rate-limit-exceeded) | **Yes** | Client exhausted its `O(1)` token bucket (`rate_limit_rpm` / `rate_limit_burst`) or triggered per-IP failed-auth brute-force lockout (`5` failures / `60s`, including `/metrics`) | Honor `Retry-After` and IETF `RateLimit` headers |
| `503` | [`SSE_LIMIT_REACHED`](#sse-limit-reached) | **Yes** | Active `/api/v1/stream` connections reached `http.max_sse_clients` | Retry with backoff or raise `max_sse_clients` via Admin Config |
| `503` | [`QUORUM_NOT_MET`](#quorum-not-met) | **Yes** | Fewer than `quality.min_trusted` healthy exchanges passed quality checks and no cached fallback exists | Retry after `Retry-After`; inspect `/api/v1/admin/sources` and `/api/v1/usdt/excluded` |
| `503` | [`UPSTREAM_UNAVAILABLE`](#upstream-unavailable) | **Yes** | Cold-start warm-up in progress or all upstreams unreachable (`usdtapi` **never** fabricates fake fallback prices) | Retry after `Retry-After` (typically `5–15 s`) |
| `500` | [`INTERNAL_ERROR`](#internal-error) | **Yes** | Unexpected internal SQLite/runtime failure (sanitized) | Retry safely and report `trace_id` to operators |

---

## Detailed Error Reference Anchors

### `invalid-query-param`
Returned (`400`) when query strings or numeric parameters violate schema rules (e.g. `limit=500` on `/api/v1/usdt/exchanges`, `sort=invalid`, `days=999`, or `amount=-10`).

### `unsupported-asset`
Returned (`400`) by `GET /api/v1/convert`, `POST /api/v1/convert/batch` (when `strict: true`), and `POST /api/v1/alerts` when an asset symbol or alias is not recognized across all **109 built-in assets** (`USDT`, 41 cryptocurrencies, 31 gold/coin/silver/bubble assets, 36 fiat currencies), `IRT`/`IRR` (converter only — quote units cannot be monitored as alert targets), or configured custom watchlist entries (`assets.custom_crypto` / `assets.custom_tgju`).

### `auth-missing-or-invalid`
Returned (`401`) when `Authorization: Bearer <token>` is omitted or fails constant-time comparison (`subtle::ConstantTimeEq`).

### `admin-api-disabled`
Returned (`403`) by design (fail-closed) whenever `USDTAPI_ADMIN_API_KEY` is missing or shorter than 32 bytes. Prevents accidental unauthenticated admin exposure on fresh deployments.

### `resource-not-found`
Returned (`404`) for unmounted paths, unknown built-in source IDs on `PATCH /api/v1/admin/sources/{id}`, non-existent `alert_id`, or `POST /api/v1/admin/config/rollback` when fewer than 2 persisted versions exist.

### `method-not-allowed`
Returned (`405`) with the RFC 9110 §15.5.6 `Allow` header preserved when a client sends an unsupported HTTP method to an existing route (e.g. `POST /api/v1/usdt`).

### `request-timeout`
Returned (`408`, retryable) when a request exceeds the global `30s` timeout layer.

### `poll-in-progress`
Returned (`409` + `Retry-After`) by `POST /api/v1/admin/poll` to enforce singleflight execution and prevent admin-triggered cache stampedes.

### `payload-too-large`
Returned (`413`) when any request body exceeds `16 KiB` (`16,384` bytes), neutralizing JSON memory-exhaustion payloads.

### `unsupported-media-type`
Returned (`415`) when a JSON endpoint receives a request without `Content-Type: application/json`.

### `malformed-json`
Returned (`422`) when a JSON request body contains syntax errors or fails typed schema deserialization.

### `config-out-of-bounds`
Returned (`422`) with exact `invalid_params` entries whenever a runtime config patch attempts to violate compile-time safety bounds (such as `poll_interval_sec < 15`, `mad_multiplier < 1.5`, `blocklist.len() > 200`, or injecting an unlisted source key).

### `webhook-url-blocked`
Returned (`422`) when `POST /api/v1/alerts` receives a `webhook_url` targeting `http://`, non-443 ports, embedded credentials (`user:pass@`), `localhost`/`.local`/`.internal`, loopback (`127/8`, `::1`), RFC1918 (`10/8`, `172.16/12`, `192.168/16`), CGNAT (`100.64/10`), link-local/cloud IMDS (`169.254/16`, `fe80::/10`), ULA (`fc00::/7`), or IPv4-mapped IPv6 (`::ffff:127.0.0.1`). Accepted webhooks are delivered with stable retry-idempotency headers (`X-UsdtApi-Delivery-Id: dlv_{alert_id}_{fired_at_unix}`, `X-UsdtApi-Attempt: 1..=3`, `X-UsdtApi-Timestamp`, and optional `X-UsdtApi-Signature-256`) and retry up to 3 attempts strictly on transient `408`/`429`/`5xx`/network errors.

### `rate-limit-exceeded`
Returned (`429` + `Retry-After` + `RateLimit-Policy` + `RateLimit`) when the client exceeds `http.rate_limit_rpm` / `http.rate_limit_burst`, or (`429` + `Retry-After`) when an IP triggers the failed-authentication brute-force lockout (`5` failures within `60s`) on `/api/v1/admin/*`, `/api/v1/alerts*`, or token-protected `/metrics`.

### `sse-limit-reached`
Returned (`503` + `Retry-After`) when concurrent `/api/v1/stream` subscribers reach `http.max_sse_clients` (default `500`), protecting file descriptors on small VPS hosts.

### `quorum-not-met`
Returned (`503` + `Retry-After`) when healthy trusted exchanges drop below `quality.min_trusted` and no healthy last-known-good snapshot exists.

### `upstream-unavailable`
Returned (`503` + `Retry-After`) during the initial startup warm-up window or complete upstream outage. Unlike `tetherify` (which fell back to a hardcoded `255,000` Toman constant), `usdtapi` refuses to fabricate financial prices.

### `internal-error`
Returned (`500`) on unexpected internal errors. Detailed diagnostics are logged server-side under the matching `trace_id`.
