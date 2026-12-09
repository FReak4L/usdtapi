# usdtapi

**Ultra-lean, high-performance, security-hardened Rust financial market & Iranian USDT aggregation REST + SSE API.**

Clean-room Rust rewrite and architectural evolution inspired by [`mohamadkhoshnava/tetherify`](https://github.com/mohamadkhoshnava/tetherify) (MIT) — engineered with **12 direct crates**, zero OpenSSL, zero regex/DOM/date bloat, exact integer money math (`i64`), hardened MAD + logarithmic dispersion filtering, **OpenAPI 3.1.0**, **RFC 9457 Problem Details**, **IETF RateLimit**, **SSE**, **Prometheus** logarithmic latency histograms, and **hot-reloadable Runtime Configuration**.

---

## Why `usdtapi`? (Empirical Comparison vs `tetherify`)

| Capability | Original `tetherify` (JS) | `usdtapi` (Rust) |
|---|---|---|
| **USDT Upstreams** | Single source (`tgju.org` HTML) — collapses when TGJU freezes | **4 Tier-1 Direct JSON APIs** (Nobitex, Wallex, Bitpin, OMPFinex) + **Tier-2 TGJU HTML** deduplicated by freshest quote |
| **Crypto Upstream** | `api.binance.com` (`HTTP 451` geo-blocked on US VPS) | **`data-api.binance.vision`** (`HTTP 200`, zero geo-block) |
| **Gold/Coin & Forex** | `call.tgju.org/ajax.json` full download every poll | Conditional **`If-None-Match` -> `HTTP 304 Not Modified`** |
| **Quality Math (`MAD`)** | Computes `median`/`MAD` *before* dropping stale rows; no MAD cap; future-clock poison | Drops `STALE`/`NO_QUOTE`/`BLOCKED` **first**; clamps future skew; bounded MAD + **log-return** $\ln(P_i/M)$ + Modified Z-score + flash-volatility Tier-1 guard |
| **Outage Fallback** | Fabricates hardcoded `255,000` Toman price | **Zero fake prices** — preserves last-known-good snapshot or returns RFC 9457 `503` |
| **Money Arithmetic** | IEEE-754 `Number` float drift | Exact `i64` Toman/Rial + micro-USD (`1e-6`) + `i128` cross-conversion |
| **Cache Stampede** | Inline fetch on TTL expiry | Decoupled background pollers + lock-free $O(1)$ `tokio::sync::watch` reads |
| **Runtime Config** | Limited Telegram bot commands | Full **REST Runtime Config API** (per-source intervals, timeouts, MAD/stale/spread/blocklist, `?dry_run`, rollback, audit log) with compile-time safety bounds |
| **Error Contract** | Ad-hoc strings | Exhaustive **RFC 9457 (`application/problem+json`)** (`14` typed codes) |
| **Dependencies & Safety** | JS runtime | **12 direct crates**, `#![forbid(unsafe_code)]`, zero `.unwrap()`/`.expect()`, `rustls` only |

---

## Architecture Overview

```mermaid
flowchart LR
    T1["Tier-1 Direct Exchanges<br/>Nobitex · Wallex · Bitpin · OMPFinex"] --> P["Circuit-Breaker Poller<br/>(Exp. Backoff + Full Jitter)"]
    T2["Tier-2 & Markets<br/>TGJU HTML · TGJU Ajax 304 · Binance Vision"] --> P
    P --> Q["Hardened Quality Engine<br/>(Pre-filter Stale · 10x Rescale · MAD · ln(P/M))"]
    Q --> W["Lock-Free watch&lt;Arc&lt;MarketSnapshot&gt;&gt;"]
    W --> API["Axum 0.8 REST + SSE (/api/v1)<br/>OpenAPI 3.1 · RFC 9457 · ETag/304 · IETF RateLimit · /metrics"]
    API <--> DB[("SQLite WAL Single-Writer<br/>samples · daily · alerts · config_audit")]
```

---

## Quickstart (English & فارسی)

### Build & Run
```bash
git clone https://github.com/FReak4L/usdtapi.git
cd usdtapi
cp .env.example .env

# Generate a >= 32-byte admin key (optional; admin/alert routes stay fail-closed 403 if unset)
export USDTAPI_ADMIN_API_KEY="$(openssl rand -hex 32)"

# Build & run (CMake-free, VPS RAM-safe via .cargo/config.toml)
cargo run --release
```

### راه‌اندازی سریع (فارسی)
1. کلون کردن مخزن و کپی `.env.example` به `.env`.
2. برای فعال‌کردن مسیرهای مدیریت لحظه‌ای (`/api/v1/admin/*`) و هشدارها (`/api/v1/alerts`)، متغیر `USDTAPI_ADMIN_API_KEY` را با حداقل ۳۲ کاراکتر ست کنید (در غیر این صورت به‌صورت امن غیرفعال و `403` است).
3. پس از اجرا، مستندات تعاملی **OpenAPI 3.1** روی `http://127.0.0.1:8080/docs` و متریک پرومتئوس روی `/metrics` در دسترس است.

---

## Documentation Index

| Document | Contents |
|---|---|
| [`openapi/openapi.json`](./openapi/openapi.json) | Machine-readable **OpenAPI 3.1.0** spec (served live at `/openapi.json` & `/docs`, CI drift-checked) |
| [`docs/ALGORITHMS.md`](./docs/ALGORITHMS.md) | Mathematical derivations, logarithms ($\ln(P_i/M)$, $\sigma_{\log,\text{bps}}$, Modified Z-Score, log latency buckets), Jalali/Hinnant calendar, backoff & Big-O tables |
| [`docs/ERRORS.md`](./docs/ERRORS.md) | Exhaustive **RFC 9457** error catalog (`14` codes, causes, JSON samples, retry policies, remediation) |
| [`docs/CONFIGURATION.md`](./docs/CONFIGURATION.md) | Complete ENV + **Hot-Reload Runtime Config** manual with compile-time hard `min..=max` bounds |
| [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) | System diagrams, circuit breaker state machine, lock-free snapshot design & ADRs |
| [`docs/API.md`](./docs/API.md) | Practical cURL cookbook for all 27 public, SSE, alert, admin, and ops endpoints |
| [`SECURITY.md`](./SECURITY.md) | Fail-closed auth, anti-SSRF policy, supply-chain bans (`deny.toml`), and disclosure |

---

## License & Attribution

Licensed under the [MIT License](./LICENSE). See [`NOTICE`](./NOTICE) for clean-room attribution to [`mohamadkhoshnava/tetherify`](https://github.com/mohamadkhoshnava/tetherify) (MIT).

> **Disclaimer:** `usdtapi` provides informational market aggregation only and does not constitute financial or investment advice.
