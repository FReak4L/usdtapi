# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.3.x` | Yes |
| `0.2.x` | Security fixes via upgrade to `0.3.x` |
| `< 0.2.0` | No |

## Security Architecture Invariants

`usdtapi` enforces defense-in-depth by default across all 34 HTTP/SSE routes and 14 upstream connectors:

1. **Zero `unsafe` & Zero Panic Policy:** `#![forbid(unsafe_code)]`, `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::todo, clippy::unimplemented)]` across all production code.
2. **Fail-Closed Pre-Auth Middleware:**
   - All `/api/v1/admin/*` and `/api/v1/alerts*` routes are disabled (`403 ADMIN_API_DISABLED`) unless `USDTAPI_ADMIN_API_KEY` is explicitly configured with length `>= 32` bytes.
   - Constant-time Bearer verification (`subtle::ConstantTimeEq` over fixed-size digests, case-insensitive RFC 9110 `Bearer` scheme) runs **before** JSON, Query, or Path extractors execute.
   - Per-IP failed-authentication brute-force throttling locks out repeated invalid tokens (`5` failures / `60s` → `429 RATE_LIMIT_EXCEEDED` + `Retry-After`) across `/api/v1/admin/*`, `/api/v1/alerts*`, and token-protected `/metrics`, backed by a bounded `10,000`-IP failure table.
   - `SetSensitiveRequestHeadersLayer` redacts `Authorization` and `Cookie` headers before HTTP tracing spans can log them.
   - Optional `USDTAPI_METRICS_TOKEN` (`>= 32` bytes if set) protects `GET /metrics` with constant-time verification and the same per-IP brute-force lockout.
3. **Loopback Default Binding & Trusted-Proxy Boundaries:**
   - The server binds to `127.0.0.1:8080` by default (or `0.0.0.0:$PORT` only when PaaS `PORT` is explicitly set and `USDTAPI_BIND_ADDR` is unset). Public exposure requires explicit `USDTAPI_BIND_ADDR` behind a TLS-terminating reverse proxy.
   - `USDTAPI_TRUSTED_PROXIES` accepts exact IP literals **and CIDR prefixes** (`IpNet`, including IPv4-mapped IPv6). Multiple `X-Forwarded-For` header instances are concatenated in arrival order and walked from the rightmost untrusted hop **only** when the TCP peer IP matches `USDTAPI_TRUSTED_PROXIES`.
4. **Anti-SSRF & Signed Outbound Webhooks:**
   - Upstream connectors use fixed, compile-time allowlisted hostnames — arbitrary upstream URLs can never be injected via Runtime Config.
   - Optional outbound HTTP/HTTPS proxy routing (`UPSTREAM_PROXY_URL`) is read exclusively from process environment variables.
   - Alert webhook URLs enforce WHATWG URL canonicalization (`https://`, port `443` only, zero credentials, zero HTTP redirects) and reject loopback (`127.0.0.0/8`, `::1`), RFC 1918 (`10/8`, `172.16/12`, `192.168/16`), CGNAT (`100.64/10`), link-local/cloud metadata (`169.254/16`, `fe80::/10`), ULA (`fc00::/7`), NAT64, 6to4, Teredo, and IPv4-mapped IPv6 addresses.
   - `SsrfSafeDnsResolver` re-validates resolved IP addresses at **TCP connect time** on every delivery attempt, defeating DNS rebinding.
   - When `USDTAPI_WEBHOOK_SECRET` (`>= 16` bytes, redacted in `Debug`) is configured, outbound deliveries are signed with pure-Rust **RFC 2104 HMAC-SHA256** (`X-UsdtApi-Signature-256: sha256=<hex>` over `"{timestamp}.{body}"`) alongside `X-UsdtApi-Timestamp`, stable retry-idempotent `X-UsdtApi-Delivery-Id`, and `X-UsdtApi-Attempt`.
5. **Bounded Resource Guards & Output Safety:**
   - Compile-time hard `min..=max` bounds on every hot-reloadable Runtime Config parameter (`422 CONFIG_OUT_OF_BOUNDS`), with **18** exhaustive RFC 9457 `application/problem+json` error codes (including `405 METHOD_NOT_ALLOWED` preserving `Allow`, `408 REQUEST_TIMEOUT`, `415 UNSUPPORTED_MEDIA_TYPE`, and `422 MALFORMED_JSON`).
   - Strict `16 KiB` request body limit (`413 PAYLOAD_TOO_LARGE`) and `30s` global request timeout (`408 REQUEST_TIMEOUT`), normalized to RFC 9457 `application/problem+json`.
   - Bounded in-memory rate limiter (`50,000`-IP token bucket cap + `10,000`-IP `auth_failures` cap), bounded SSE subscriber cap (`500`), and bounded `64`-event SSE replay ring.
   - RFC 4180 CSV exports neutralize spreadsheet formula injection (`=`, `+`, `-`, `@`, `\t`, `\r`).
   - Strict Content-Security-Policy on `/docs` pinned to `@scalar/api-reference@1.25.120`.
6. **Pure-Rust TLS & Supply-Chain Auditing:** `reqwest` with `rustls` only (`openssl-sys` banned in `deny.toml`), `12` direct crates total, plus automated `cargo-deny`, `osv-scanner`, `gitleaks`, and `clippy --pedantic` verification in CI.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for undisclosed security vulnerabilities.
Report vulnerabilities privately via GitHub Security Advisories (`Security -> Advisories -> Report a vulnerability`) on `FReak4L/usdtapi`. We aim to acknowledge reports within 48 hours.
