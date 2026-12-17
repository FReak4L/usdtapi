<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./docs/assets/brand/logo-wordmark-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="./docs/assets/brand/logo-wordmark-light.svg" />
  <img alt="usdtapi — Minimal Flat Brand Wordmark" src="./docs/assets/brand/logo-wordmark-dark.svg" width="280" />
</picture>

<br />

**Ultra-lean, security-hardened Rust financial market aggregation REST & SSE API for Iranian USDT/IRT exchanges, cryptocurrencies, gold/coins, and forex.**

[![CI](https://github.com/FReak4L/usdtapi/actions/workflows/ci.yml/badge.svg)](https://github.com/FReak4L/usdtapi/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/FReak4L/usdtapi?sort=semver)](https://github.com/FReak4L/usdtapi/releases)
[![Rust MSRV](https://img.shields.io/badge/rust-1.89%2B-orange?logo=rust)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)
[![Unsafe Forbidden](https://img.shields.io/badge/unsafe-forbid-brightgreen.svg)](./Cargo.toml)
[![Direct Crates](https://img.shields.io/badge/direct%20crates-12-informational.svg)](./Cargo.toml)

[Quickstart](#quickstart) • [Live Market Board](#live-market-board) • [Capabilities](#capabilities--live-coverage) • [Visual Showcase](#visual-showcase) • [Architecture](#architecture) • [API Reference](#api-endpoint-map)

</div>

---

<!-- market-board:start -->

## Live Market Board

![Updated](https://img.shields.io/badge/updated-2026--12--17%2020%3A15%20UTC-0F172A?style=flat-square) ![Cadence](https://img.shields.io/badge/refresh-every%204h-10B981?style=flat-square) ![Coverage](https://img.shields.io/badge/coverage-5%20fiats%20%C2%B7%2010%20cryptos%20%C2%B7%205%20equities-334155?style=flat-square) ![Feeds](https://img.shields.io/badge/feeds-3%2F3%20live-10B981?style=flat-square)

### Fiat Currencies (5)

| Currency | Code | Iran Free Market (IRT) | Global FX (per 1 USD) |
|---|---:|---:|---:|
| **US Dollar** | `USD` | **`286,500`** | `1.0000` (Base) |
| **Euro** | `EUR` | **`310,420`** | `0.9353` EUR |
| **British Pound** | `GBP` | **`369,700`** | `0.7834` GBP |
| **UAE Dirham** | `AED` | **`78,881`** | `3.6725` AED |
| **Turkish Lira** | `TRY` | **`5,640`** | `51.3102` TRY |

### Top Cryptocurrencies (10)

| Asset | Price (USD) | 24h Change | 24h Range | 24h Volume |
|---|---:|---:|---:|---:|
| **Bitcoin** `BTC` | **`$45,959.32`** | `▲ +5.07%` | `$43,713.48` – `$46,493.32` | `$1.29B` |
| **Ethereum** `ETH` | **`$1,491.69`** | `▲ +10.27%` | `$1,348.03` – `$1,508.54` | `$632.5M` |
| **Solana** `SOL` | **`$57.94`** | `▲ +7.46%` | `$53.77` – `$58.65` | `$148.8M` |
| **BNB** `BNB` | **`$446.00`** | `▲ +4.61%` | `$425.77` – `$446.77` | `$61.3M` |
| **XRP** `XRP` | **`$0.7843`** | `▲ +7.16%` | `$0.7261` – `$0.7844` | `$96.3M` |
| **Dogecoin** `DOGE` | **`$0.04734`** | `▲ +8.38%` | `$0.04341` – `$0.04802` | `$26.2M` |
| **Cardano** `ADA` | **`$0.1301`** | `▲ +8.51%` | `$0.1189` – `$0.1315` | `$20.6M` |
| **TRON** `TRX` | **`$0.2809`** | `▲ +0.50%` | `$0.2778` – `$0.2817` | `$25.6M` |
| **Chainlink** `LINK` | **`$7.65`** | `▲ +11.11%` | `$6.84` – `$7.68` | `$13.8M` |
| **Avalanche** `AVAX` | **`$6.03`** | `▲ +7.45%` | `$5.58` – `$6.08` | `$9.1M` |

### Global Equities (5)

| Company | Ticker | Price (USD) | Day Change | Day Range |
|---|---:|---:|---:|---:|
| **Apple** | `AAPL` | **`$328.23`** | `▲ +0.51%` | `$324.96` – `$329.90` |
| **NVIDIA** | `NVDA` | **`$138.25`** | `▲ +12.15%` | `$130.39` – `$138.46` |
| **Microsoft** | `MSFT` | **`$440.68`** | `▲ +4.35%` | `$431.20` – `$441.96` |
| **Alphabet** | `GOOGL` | **`$280.07`** | `▲ +5.29%` | `$270.91` – `$280.58` |
| **Amazon** | `AMZN` | **`$259.53`** | `▲ +3.69%` | `$253.87` – `$260.30` |

> [!NOTE]
> Auto-refreshed every **4 hours** via GitHub Actions (`2026-12-17 20:15 UTC`). Sources: Fiat (TGJU + Open ER-API) · Crypto (Binance Vision) · Equities (Yahoo Finance). Informational snapshot only; not financial advice.

<!-- market-board:end -->

---

## Overview

`usdtapi` is a single-binary, zero-`unsafe` Rust HTTP/2 + Server-Sent Events (SSE) service that aggregates real-time **USDT/IRT** quotes across **11 Tier-1 direct Iranian exchanges** (**7 L2 orderbooks + 4 OTC brokers**) and **Tier-2 TGJU enrichment**, alongside **109 built-in live assets** spanning global cryptocurrencies, Iranian gold/coins/bubbles, and global fiat currencies.

Designed for low-RAM production servers, isolated serverless runtimes, and WASM-ready core embedding, `usdtapi` combines:

- **10-stage composable validator & net-of-fee arbitrage engine** (`v1_blocklist` through `v10_trust_and_arb`) with liquidity-weighted MAD outlier filtering, flash-volatility guards, frozen-quote & tick-velocity detection, quorum-drift guard, and EWMA trust scoring.
- **Exact integer money math** (`i64` Toman/Rial, micro-USD `10^-6`, micro-Toman `10^-6`, widened `i128` cross-conversion) with zero IEEE-754 rounding drift.
- **Standards-first API surface (34 routes)**: **OpenAPI 3.1.0** (`/docs` Scalar UI & `/openapi.json`, live-response contract tested), **18 RFC 9457 Problem Details** error codes, domain-scoped Weak `ETag`/`304`, **IETF `RateLimit` headers**, **RFC 4180 formula-safe CSV**, **Smart SSE** (`Last-Event-ID` replay + delta thresholds), and **Prometheus `0.0.4`** logarithmic latency histograms.
- **Hot-reloadable Runtime Configuration** persisted in embedded SQLite WAL with compile-time hard safety bounds, `?dry_run=true`, atomic rollback, and an immutable audit log.
- **Fail-closed security & signed webhooks**: constant-time pre-extractor Bearer auth, CIDR-aware `USDTAPI_TRUSTED_PROXIES`, failed-auth IP lockout (including `/metrics`), WHATWG + connect-time DNS anti-SSRF protection, and pure-Rust **RFC 2104 HMAC-SHA256** webhook signatures.

---

## Capabilities & Live Coverage

| Domain | Coverage | Sourcing & Precision Details |
|---|---|---|
| **Tier-1 Direct Orderbooks (7)** | `Nobitex`, `Wallex`, `Bitpin`, `OMPFinex`, `Tabdeal`, `Exir`, `Bit24 Pro` | Liquidity weight `100`; native L2 orderbook / ticker parsers; inverted book & IRR/IRT unit guards |
| **Tier-1 Direct OTC/Brokers (4)** | `TetherLand`, `AbanTether`, `OK-EX`, `Sarmayex` | Liquidity weight `40`; independent circuit breakers & per-source min-poll rate floors |
| **Tier-2 Aggregator (1)** | `TGJU USDT (#assets1)` | Liquidity weight `25`; zero-regex $O(N)$ streaming HTML scanner; deduplicated preferring fresh Tier-1 direct quotes |
| **Cryptocurrencies (41)** | `BTC`, `ETH`, `SOL`, `TON`, `XRP`, `BNB`, `TRX`, `DOGE`, `ADA`, `AVAX`, + 31 more | `data-api.binance.vision` (2×20 gzip batches, `BREAK`/stale ticker filter) + zero-cost `TON` piggyback; exact micro-USD (`1e-6`) |
| **Gold, Coins & Bubbles (31)** | `GERAM18`, `GERAM24`, `MESGHAL`, `SEKKEH`, `BAHAR`, `NIM`, `ROB`, `GERAMI`, `ONS`, `SILVER`, + 5 bubble indices | `call.tgju.org/ajax.json` with conditional `If-None-Match` -> `HTTP 304 Not Modified` |
| **Fiat Currencies (36)** | `USD`, `EUR`, `GBP`, `AED`, `TRY`, `CNY`, `JPY`, `CHF`, `CAD`, `AUD`, `SAR`, `IQD`, `KRW`, + 23 more | Exact `unit_multiplier` handling (`JPY ÷ 1000`, `IQD`/`AMD`/`KRW ÷ 10`) with `price_micro_toman` precision |
| **Quality & Arbitrage Engine** | **10 Composable Stages (`v1`..`v10`)** | Pre-filtered staleness, 10x unit rescale, 12-tick `QualityMemory` frozen/velocity guards, liquidity-weighted MAD + $\ln(P_i/M)$, book integrity, quorum-drift guard, net-of-fee arbitrage |
| **Multi-Asset Alerts & Webhooks** | `USDT`, Crypto, Gold/Coins, Fiat & Custom Assets | Zero-write RAM watermark pre-filter, atomic SQLite one-shot/cooldown triggers, pure-Rust **HMAC-SHA256**, 3-attempt transient retry, connect-time anti-SSRF |

### Verified Production Footprint (`v0.3.1`)

Measured directly on the stripped `--release --locked` Linux `x86_64` binary with all **14/14 live upstream feeds** active, **109/109 live assets** indexed, embedded SQLite WAL, and Axum HTTP/2 + SSE serving:

| Metric | Measured Value |
|---|---|
| **Direct Rust Dependencies** | **12 crates** full server (**4 crates** core-only via `--no-default-features`; zero OpenSSL, zero CMake, zero regex/chrono/utoipa bloat) |
| **Stripped Release Binary** | **8.0 MiB** (`8,353,800 bytes`, includes bundled SQLite + `rustls`) |
| **Live Memory Footprint (`VmRSS`)** | **14.2 – 14.3 MiB** (`14,528 – 14,656 KiB` with all 14 live feeds + 109 assets + SQLite WAL) |
| **HTTP Snapshot Read Complexity** | **$O(1)$ lock-free** (`tokio::sync::watch<Arc<MarketSnapshot>>`, zero upstream I/O on request path) |
| **API & Error Contract** | **34** live-contract-tested routes · **18** exhaustive RFC 9457 error codes (`application/problem+json`) |
| **Static & Supply-Chain Audit** | `0` Clippy warnings (`--all-targets` & `--no-default-features`), `0` CVEs (`osv-scanner`), `0` leaks (`gitleaks`), `0` findings (`cargo-deny` across all 3 lockfiles) |
| **Automated Test Suite** | **125/125 tests passing** (`103` root Rust [incl. `54` core-only `--no-default-features`], `5` AWS Lambda, `5` Vercel Rust, `12` Python Market Board) |

---

## Visual Showcase

Every visual below uses live `v0.3.x` telemetry (`14/14` live upstreams, `109` live assets, secrets redacted).

![Live USDT Market Summary](./docs/assets/screenshots/02-usdt-live-price.png)

<details>
<summary><strong>Explore All Live Visuals (Scalar OpenAPI 3.1, 11 Exchanges, 10 Validators, Arbitrage, 109 Assets, SSE/HMAC &amp; Ops)</strong></summary>

#### Interactive OpenAPI 3.1 Reference (`/docs` — Live Scalar UI)
![Scalar OpenAPI 3.1 Live Docs](./docs/assets/screenshots/01-scalar-docs-live.png)

#### 11 Live Direct Iranian Exchanges (`/api/v1/usdt/exchanges`)
![11 Direct Iranian Exchanges](./docs/assets/screenshots/03-exchanges-11-live.png)

#### 10-Stage Composable Validator Pipeline (`/api/v1/usdt/validators`)
![10-Stage Validator Pipeline](./docs/assets/screenshots/04-validators-10-stages.png)

#### Live Net-of-Fee Cross-Exchange Arbitrage (`/api/v1/usdt/arbitrage`)
![Live Net Arbitrage](./docs/assets/screenshots/05-arbitrage-live.png)

#### 109-Asset Catalog &amp; Atomic Batch Converter (`/api/v1/assets` &amp; `POST /api/v1/convert/batch`)
![109 Assets and Batch Convert](./docs/assets/screenshots/06-assets-109-and-convert.png)

#### Smart SSE Stream &amp; Pure-Rust HMAC-SHA256 Signed Alerts
![Smart SSE and HMAC Alerts](./docs/assets/screenshots/07-sse-and-hmac-alerts.png)

#### Live Operations Health, Latency &amp; Footprint (`14/14` Sources · `8.0 MiB` Binary)
![Operations Health and Footprint](./docs/assets/screenshots/08-ops-health-and-footprint.png)

</details>

---

## Architecture

![usdtapi v0.3.1 Minimal Architecture](./docs/assets/screenshots/09-architecture-minimal.png)

<details>
<summary><strong>View Mermaid Text Diagram</strong></summary>

```mermaid
flowchart LR
    subgraph Upstreams["14 Live Upstreams (Declarative SOURCE_SPECS)"]
        OB["7 Tier-1 Orderbooks<br/>Nobitex · Wallex · Bitpin · OMPFinex<br/>Tabdeal · Exir · Bit24 Pro"]
        OTC["4 Tier-1 OTC Brokers<br/>TetherLand · AbanTether<br/>OK-EX · Sarmayex"]
        MK["Tier-2 & Markets<br/>TGJU HTML · TGJU Ajax 304<br/>Binance Vision (2x20 Gzip)"]
    end

    Upstreams --> P["14 Per-Source Circuit Breakers<br/>(Exp. Backoff + Full Jitter)"]
    P --> Q["10-Stage Quality Engine (v1..v10)<br/>Weighted MAD · Ring Memory · Arbitrage"]
    Q -->|"Per-Domain Arc Slices"| W["Lock-Free watch&lt;Arc&lt;MarketSnapshot&gt;&gt;"]
    Q -->|"64-Event Replay Ring"| SSE["Smart SSE Fan-Out"]
    W --> API["Axum 0.8 REST + SSE (34 Routes)<br/>OpenAPI 3.1 · RFC 9457 · ETag/304 · RateLimit · /metrics"]
    SSE --> API
    W --> WM["RAM Watermark Pre-Filter"]
    WM -->|"Crossed Only"| DB[("SQLite WAL Single-Writer<br/>samples · daily · alerts · config_audit")]
    DB -->|"HMAC-SHA256 + Anti-SSRF"| WH["Bounded Webhook Dispatcher"]
```

</details>

---

## Quickstart

### Build & Run from Source

Requires Rust **1.89+** (`cargo` only; no system OpenSSL or CMake required — `.cargo/config.toml` keeps builds RAM-safe on constrained servers):

```bash
git clone https://github.com/FReak4L/usdtapi.git
cd usdtapi
cp .env.example .env

# Optional: enable Admin & Alerts endpoints (fail-closed 403 if unset or < 32 bytes)
export USDTAPI_ADMIN_API_KEY="$(openssl rand -hex 32)"

# Optional: sign outbound alert webhooks with HMAC-SHA256 (>= 16 bytes)
export USDTAPI_WEBHOOK_SECRET="$(openssl rand -hex 32)"

cargo run --release --locked
```

### Production, Serverless & Core-Only Library Mode

- **Always-on VPS, Docker, `systemd` & Fly.io:** See [`docs/DEPLOYMENT.md`](./docs/DEPLOYMENT.md) (`~$2.09/mo` Fly.io profile, Caddy/Nginx SSE, SQLite backups, Prometheus alerts).
- **Isolated Serverless Adapters (`serverless/`):** Standalone packages with **zero serverless crates added to the root `Cargo.toml`/`Cargo.lock`** — **[Google Cloud Run](./serverless/cloud-run/README.md)** (`0` LOC Rust, stock `8.0 MiB` binary, native 60-min SSE), **[AWS Lambda](./serverless/aws-lambda/README.md)** (`lambda_http 1.3.2`, `arm64` Function URLs), and **[Vercel Rust](./serverless/vercel/README.md)** (`vercel_runtime 2.4.1`, Fluid Compute). See [`serverless/README.md`](./serverless/README.md).
- **4-Crate Core-Only Library (`--no-default-features`):** Embed the pure-Rust domain models, V1–V10 consensus quality engine, 109-asset catalog, exact converter, and Jalali calendar without `axum`, `tokio`, `reqwest`, or `rusqlite` (WASM-ready):

```bash
cargo check --locked --no-default-features --lib
cargo test  --locked --no-default-features --lib
```

### Verify Your Running Instance

```bash
# Readiness probe & live USDT summary
curl -s "http://127.0.0.1:8080/health/ready"
curl -s "http://127.0.0.1:8080/api/v1/usdt"

# Browse all 109 live assets or filter by category/query/fields
curl -s "http://127.0.0.1:8080/api/v1/assets?category=gold&q=geram"

# Interactive OpenAPI 3.1 Scalar documentation
open "http://127.0.0.1:8080/docs"
```

---

## API Endpoint Map

Every response includes `X-API-Version: 1` and `X-Request-Id`. All **34 routes** are contract-tested against [`openapi/openapi.json`](./openapi/openapi.json).

| Group | Method & Path | Access | Highlights |
|---|---|---|---|
| **USDT** | `GET /api/v1/usdt` | Public | Aggregated median, best buy/sell, log dispersion, quorum (`?allow_degraded=true`) |
| **USDT** | `GET /api/v1/usdt/exchanges` | Public | Filterable (`?q=`, `?source=`), sortable (`ask\|bid\|stale\|dev`), paginated list |
| **USDT** | `GET /api/v1/usdt/exchanges/{slug}` | Public | Single-exchange forensic view (`trust_score`, spread, flags, status) |
| **USDT** | `GET /api/v1/usdt/top` | Public | Top `N` cheapest buys (lowest ask) & highest sells (highest bid) |
| **USDT** | `GET /api/v1/usdt/excluded` | Public | Full transparency into rejected quotes, bad bids & active MAD bands |
| **USDT** | `GET /api/v1/usdt/validators` | Public | Live 10-stage validator pipeline breakdown (`v1_blocklist`..`v10_trust_and_arb`) |
| **USDT** | `GET /api/v1/usdt/arbitrage` | Public | Live net-of-fee cross-exchange arbitrage scanner (`?fee_bps=`, `?min_bps=`) |
| **Assets & Markets** | `GET /api/v1/assets` | Public | Unified 109-asset catalog (`?category=`, `?q=`, `?unit=toman\|rial\|usd`, `?fields=`) |
| **Assets & Markets** | `GET /api/v1/markets` | Public | Full multi-market dashboard (USDT + 41 crypto + 31 gold/coin + 36 fiat) |
| **Assets & Markets** | `GET /api/v1/markets/{crypto\|gold\|fiat}` | Public | Domain-scoped category endpoints with independent `ETag` versions |
| **Assets & Markets** | `GET /api/v1/markets/{category}/{symbol}` | Public | Direct single-asset lookup by symbol or alias (e.g. `/markets/gold/GERAM18`) |
| **Conversion** | `GET /api/v1/convert` | Public | Exact `i128` cross-asset converter (`?amount=&from=&to=&metric=`) |
| **Conversion** | `POST /api/v1/convert/batch` | Public | Atomic multi-leg batch conversion (up to 50 items against one snapshot) |
| **History & Stream** | `GET /api/v1/history/{daily\|samples}` | Public | SQLite WAL daily OHLC (with Jalali dates) & intraday samples (`?from=`, `?to=`, `?format=csv`) |
| **History & Stream** | `GET /api/v1/stream` | Public | Smart SSE (`?events=`, `?min_delta_bps=`, bounded 64-event `Last-Event-ID` replay) |
| **Alerts** | `GET / POST /api/v1/alerts` | Admin Bearer | Multi-asset atomic crossing alerts (`USDT`, `BTC`, `GERAM18`, `USD`, custom) |
| **Alerts** | `DELETE /api/v1/alerts/{id}` | Admin Bearer | Remove an alert rule and refresh RAM watermarks |
| **Alerts** | `POST /api/v1/alerts/{id}/test` | Admin Bearer | Non-mutating synthetic **HMAC-SHA256** test webhook delivery (`usdtapi.alert.test`) |
| **Admin** | `GET / PATCH /api/v1/admin/config` | Admin Bearer | Hot-reload runtime config with compile-time bounds & `?dry_run=true` |
| **Admin** | `POST /api/v1/admin/config/{reset\|rollback}` | Admin Bearer | Reset defaults or roll back to previous / explicit `?version=N` |
| **Admin** | `GET /api/v1/admin/config/audit` | Admin Bearer | Immutable configuration change audit trail |
| **Admin** | `GET / PATCH /api/v1/admin/sources[/{id}]` | Admin Bearer | Inspect & tune all 14 sources (enable/disable, poll interval, timeout) live |
| **Admin** | `POST /api/v1/admin/poll` & `GET /api/v1/admin/raw` | Admin Bearer | Singleflight manual refresh & raw unnormalized quote inspection |
| **Operations** | `GET /health/live`, `/health/ready`, `/metrics` | Public / Token | Liveness/readiness probes & contiguous Prometheus `0.0.4` metrics |
| **Operations** | `GET /openapi.json`, `GET /docs` | Public | Machine-readable OpenAPI 3.1.0 spec & strict-CSP Scalar UI |

---

## Configuration & Security Posture

- **Two-Tier Config Separation:** Network bind address (`127.0.0.1:8080` default; `0.0.0.0:$PORT` PaaS fallback when `PORT` is set), secrets, exact-IP/CIDR `USDTAPI_TRUSTED_PROXIES`, and optional HTTP/HTTPS `UPSTREAM_PROXY_URL` are immutable startup environment variables (`.env.example`); operational polling, 10-stage validator thresholds, asset watchlists, storage retention, and rate limits are hot-reloadable via `/api/v1/admin/config` within compile-time hard bounds.
- **Fail-Closed Pre-Auth Middleware:** `/api/v1/admin/*` and `/api/v1/alerts*` return `403 ADMIN_API_DISABLED` when `USDTAPI_ADMIN_API_KEY` is unset or `< 32` bytes. Constant-time Bearer verification (`subtle::ConstantTimeEq`) and per-IP failed-auth lockout (`5` failures / `60s`, bounded `10,000`-IP map, shared with token-protected `/metrics`) execute **before** request body/query extractors run.
- **Anti-SSRF & Signed Webhooks:** Outbound alert webhooks require `https://` on port `443`, enforce WHATWG URL canonicalization blocking private/loopback/link-local/NAT64/IPv6-mapped ranges, re-validate resolved IPs at TCP connect time (`SsrfSafeDnsResolver`) to defeat DNS rebinding, and sign `"{timestamp}.{body}"` with pure-Rust **HMAC-SHA256** (`X-UsdtApi-Signature-256`, `X-UsdtApi-Timestamp`, retry-idempotent `X-UsdtApi-Delivery-Id`, `X-UsdtApi-Attempt`).
- **Memory & Supply-Chain Hardening:** `#![forbid(unsafe_code)]`, `#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`, `16 KiB` body cap, `30s` request timeout, `50,000`-IP bounded token-bucket rate limiter, hardened multi-header `X-Forwarded-For` parsing, `SetSensitiveRequestHeadersLayer` log redaction, and `deny.toml` + `osv-scanner` + `gitleaks` CI gates.

---

## Documentation Index

| Document | Description |
|---|---|
| [`openapi/openapi.json`](./openapi/openapi.json) | Machine-readable **OpenAPI 3.1.0** specification (live at `/openapi.json` & `/docs`, CI contract-tested) |
| [`docs/API.md`](./docs/API.md) | Practical cURL cookbook covering public market, asset catalog, batch convert, CSV, SSE, alerts & admin endpoints |
| [`docs/ALGORITHMS.md`](./docs/ALGORITHMS.md) | Mathematical derivations for all 10 validator stages, weighted MAD, $\ln(P_i/M)$, HMAC-SHA256, Hinnant/Borkowski calendars, and Big-O complexity tables |
| [`docs/CONFIGURATION.md`](./docs/CONFIGURATION.md) | Complete startup ENV and hot-reload Runtime Config reference with compile-time `min..=max` safety bounds |
| [`docs/DEPLOYMENT.md`](./docs/DEPLOYMENT.md) | Production deployment & SRE runbook: Fly.io (`fly.toml`), Docker/Compose, `systemd`, Caddy/Nginx SSE, SQLite backups, HMAC verification & Prometheus alerts |
| [`serverless/README.md`](./serverless/README.md) | Isolated serverless adapters & manifests: Google Cloud Run, AWS Lambda (`lambda_http`), and Vercel Rust (`vercel_runtime`) |
| [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) | System topology, per-domain immutable snapshot architecture, circuit breaker state machine, and ADRs |
| [`docs/ERRORS.md`](./docs/ERRORS.md) | Exhaustive **RFC 9457** error catalog (`18` typed `ErrorCode` variants, causes, JSON payloads & retry policies) |
| [`SECURITY.md`](./SECURITY.md) | Threat model, fail-closed auth invariants, anti-SSRF rules, supply-chain policy, and vulnerability disclosure |

---

## Contributing

Contributions, bug reports, and exchange connector proposals are welcome:

1. Open an issue first describing the proposed change, connector API contract, or bug reproduction.
2. Keep dependencies within the minimal crate philosophy and preserve `#![forbid(unsafe_code)]` plus zero `.unwrap()`/`.expect()` in production paths.
3. Verify locally before opening a Pull Request:

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

---

## License & Acknowledgments

Licensed under the [MIT License](./LICENSE).

### Inspiration & Attribution

The initial concept of aggregating Iranian USDT/IRT exchange quotes alongside domestic gold/coin, fiat, and crypto markets was inspired by [`mohamadkhoshnava/tetherify`](https://github.com/mohamadkhoshnava/tetherify) (MIT). `usdtapi` is an independent, clean-room Rust implementation built from scratch for high-throughput, multi-source REST and SSE workloads; see [`NOTICE`](./NOTICE) for attribution details.

> **Disclaimer:** `usdtapi` provides informational market aggregation only and does not constitute financial, trading, or investment advice.
