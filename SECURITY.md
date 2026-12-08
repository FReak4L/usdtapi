# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.1.x` | Yes |

## Security Architecture Invariants

`usdtapi` enforces defense-in-depth by default:

1. **Zero `unsafe` & Zero Panic Policy:** `#![forbid(unsafe_code)]`, `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]` across all production code.
2. **Fail-Closed Admin API:** All `/api/v1/admin/*` endpoints are disabled (`403 ADMIN_API_DISABLED`) unless `USDTAPI_ADMIN_API_KEY` is explicitly configured with length `>= 32` bytes. Tokens are verified with `subtle::ConstantTimeEq` over fixed-size digests to eliminate length and byte timing side-channels.
3. **Loopback Default Binding:** The server binds to `127.0.0.1:8080` by default. Public exposure requires explicit `USDTAPI_BIND_ADDR` configuration behind a TLS-terminating reverse proxy.
4. **Anti-SSRF Enforcement:**
   - Upstream exchange connectors use fixed, compile-time allowlisted hostnames — arbitrary upstream URLs can never be injected via Runtime Config.
   - Optional proxy routing (`UPSTREAM_PROXY_URL`) is read exclusively from process environment variables.
   - Alert webhook targets are strictly validated: HTTPS-only, zero HTTP redirects, and rejection of loopback (`127.0.0.0/8`, `::1`), RFC1918 (`10/8`, `172.16/12`, `192.168/16`), CGNAT (`100.64/10`), link-local/cloud metadata (`169.254/16`, `fe80::/10`), ULA (`fc00::/7`), and IPv4-mapped IPv6 (`::ffff:0:0/96`) addresses.
5. **Bounded Resource Guards:**
   - Compile-time hard `min..=max` bounds on every Runtime Config parameter (preventing `poll_interval_sec = 0` self-DDoS or `mad_multiplier = 0` total outage).
   - `16 KiB` JSON body cap on write routes (`413 PAYLOAD_TOO_LARGE`).
   - Bounded in-memory rate limiter (`50,000` IP cap) and bounded SSE subscriber cap (`500`).
6. **Pure-Rust TLS & Supply-Chain Auditing:** `reqwest` with `rustls` only (`openssl-sys` banned in `deny.toml`), plus automated `cargo-deny`, `gitleaks`, and `clippy --pedantic` in CI.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for undisclosed security vulnerabilities.
Report vulnerabilities privately via GitHub Security Advisories (`Security -> Advisories -> Report a vulnerability`) on `FReak4L/usdtapi`. We aim to acknowledge reports within 48 hours.
