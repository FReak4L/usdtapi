# Architecture & Design Decisions (`v0.3.1`)

## System Topology

```mermaid
flowchart TB
    subgraph Upstreams["14 Multi-Tier Live Upstreams (Declarative SOURCE_SPECS in src/domain.rs)"]
        OB["7 Tier-1 Direct Orderbook Exchanges (Weight 100)<br/>Nobitex · Wallex · Bitpin L2 · OMPFinex L2 · Tabdeal · Exir · Bit24 Pro"]
        OTC["4 Tier-1 Direct OTC/Broker Exchanges (Weight 40)<br/>TetherLand · AbanTether · OK-EX · Sarmayex"]
        T2["Tier-2 Aggregator (Weight 25)<br/>TGJU USDT HTML (#assets1)"]
        MK["Global & Domestic Markets (109 Built-In Assets)<br/>Binance Vision (2x20 Gzip, 40+TON) · TGJU Ajax (ETag/304, 31 Gold/Coin + 36 Fiat)"]
    end

    subgraph Poller["Decoupled Background Poller (Tokio)"]
        CB["14 Independent Per-Source Circuit Breakers<br/>(Exponential Backoff + Full Jitter + SourceId-Seeded PRNG)"]
        QE["10-Stage Composable Quality Engine (V1..V10)<br/>(QualityMemory Ring · Weighted MAD · Book Integrity · Arbitrage)"]
        CB --> QE
    end

    Upstreams --> CB
    QE -->|"Arc<MarketSnapshot> (Per-Domain Versions)"| WATCH["tokio::sync::watch<br/>(Lock-Free O(1) Reads)"]
    QE -->|"MarketStreamEvent + 64-Event Replay Ring"| BCAST["tokio::sync::broadcast<br/>(Smart SSE Fan-Out)"]

    subgraph Store["Embedded SQLite WAL + RAM Pre-Filter"]
        WM["RwLock<Vec<AlertWatermark>><br/>(Zero-Write Idle Tick Filter)"]
        MPSC["Bounded mpsc (256)"] --> WR["Single Writer Thread<br/>WAL + Hourly Checkpoint"]
    end

    WATCH -->|"Intraday Samples & Crossing Alerts"| WM
    WM -->|"Threshold Crossed"| MPSC
    MPSC -->|"HMAC-SHA256 Signed + SSRF-Safe DNS"| WH["Bounded Webhook Dispatcher (3x Retry)"]
    ADMIN["Admin Runtime Config API"] -->|"Compile-Time Bounds"| MPSC
    MPSC -->|"Hot-Reload watch<Arc<RuntimeConfig>>"| Poller

    subgraph HTTP["Axum 0.8 HTTP/SSE Layer (34 Routes)"]
        MW["Sensitive-Header Redact -> Trace -> CORS -> Gzip -> Request-ID -> RateLimit -> 16KiB -> 30s Timeout"]
        PUB["Public REST + Smart SSE (/api/v1/usdt*, /assets, /markets*, /convert*, /history*, /stream)"]
        ADM["Admin & Multi-Asset Alerts (/api/v1/admin/*, /api/v1/alerts* — Pre-Auth Bearer)"]
        OPS["Ops & Docs (/health/live, /health/ready, /metrics, /openapi.json, /docs)"]
        MW --> PUB
        MW --> ADM
        MW --> OPS
    end

    WATCH --> PUB
    BCAST --> PUB
```

---

## Architecture Decision Records (ADRs)

### ADR-001: 11 Tier-1 Direct Iranian Connectors + Declarative `SOURCE_SPECS` + Weight Hierarchy
- **Context:** Single-source aggregators (`tgju.org`) suffer prolonged stalls where dozens of rows freeze simultaneously. Meanwhile, direct Iranian exchange APIs differ in liquidity depth: L2 orderbooks (`Nobitex`, `Wallex`, `Bitpin`, `OMPFinex`, `Tabdeal`, `Exir`, `Bit24 Pro`) reflect live matched liquidity, whereas OTC/broker quotes (`TetherLand`, `AbanTether`, `OK-EX`, `Sarmayex`) carry broker spreads and slower refresh rates.
- **Decision:** Model all 14 sources declaratively in `SOURCE_SPECS` (`src/domain.rs`) with `ExchangeKind` weights (`Orderbook = 100`, `OtcBroker = 40`, `Aggregator = 25`), per-source minimum poll floors (`15s` standard; `30s` for `sarmayex`, `tgju_usdt`, and `tgju_market`), and canonical slug deduplication preferring fresh Tier-1 direct quotes over Tier-2 scrapes.

### ADR-002: Strict 12-Crate Minimal Budget & 4-Crate Core-Only Library Mode
- **Context:** Target deployment includes constrained `4 GiB` Linux VPS hosts without `cmake`/`clang` as well as lightweight serverless/WASM consumers, and every extra dependency widens supply-chain attack surface.
- **Decision:** Hold the exact **12 direct crates** (`axum`, `tokio`, `reqwest(rustls)`, `serde(derive,rc)`, `serde_json`, `rusqlite(bundled)`, `tower-http`, `tracing`, `tracing-subscriber`, `thiserror`, `subtle`, `futures-core`) in the full `server` build, and expose a **`--no-default-features` core-only mode** depending on just **4 pure-Rust crates** (`serde`, `serde_json`, `subtle`, `thiserror`) for embedding the domain models, V1–V10 quality engine, asset catalog, converter, and Jalali calendar in `wasm32` or lightweight workers. Isolated serverless adapters live in standalone packages under [`serverless/`](../serverless/README.md) (Google Cloud Run `0 LOC`, AWS Lambda `lambda_http`, Vercel Rust `vercel_runtime`) so zero serverless crates enter the root `Cargo.toml`/`Cargo.lock`. Pure-Rust audited std modules replace heavy crates:
  - HTML table scanner (`src/sources/tgju_html.rs`): single-pass zero-regex parser.
  - Calendar (`src/jalali.rs`): Hinnant Gregorian + Borkowski Jalali + RFC 3339 parser in $O(1)$ integer math.
  - Crypto signing (`src/alerts.rs`): FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 verified against RFC 4231 vectors.
  - Metrics (`src/api/metrics.rs`): lock-free atomic Prometheus `0.0.4` exposition with contiguous family output.
  - OpenAPI (`openapi/openapi.json` + `tests/openapi_contract.rs`): design-first spec verified in CI for 1:1 route, schema, and live response field parity.

### ADR-003: Per-Domain Immutable Snapshots, Lock-Free `watch` & Zero-Write Alert Watermarks
- **Context:** Polling 14 sources across 109 built-in assets (plus custom watchlist) would cause unnecessary `ETag` invalidations and SQLite lock traffic if all domains shared a single version counter or evaluated alert SQL queries on every tick.
- **Decision:** Store slices as `Arc<[T]>` with independent domain versions (`usdt_version`, `crypto_version`, `tgju_version`) so Binance ticks never invalidate `/api/v1/usdt` `304` caches. Maintain an in-memory `RwLock<Vec<AlertWatermark>>` cache synchronized by the SQLite writer thread so quiet ticks execute **zero** SQLite transactions.

### ADR-004: Fail-Closed Security, Pre-Auth Middleware & Connect-Time Anti-SSRF
- **Decision:** Bind `127.0.0.1:8080` by default (with `0.0.0.0:$PORT` PaaS fallback only when `PORT` is explicitly set); fail-closed (`403`) on `/api/v1/admin/*` and `/api/v1/alerts*` unless `USDTAPI_ADMIN_API_KEY >= 32` bytes; verify Bearer tokens via `subtle::ConstantTimeEq` **before** JSON/Path/Query extractors run; throttle failed auth attempts per `IpAddr` (including `/metrics`) inside a bounded `10,000`-IP table; support exact IP and CIDR `USDTAPI_TRUSTED_PROXIES` with hardened multi-header `X-Forwarded-For` parsing; forbid runtime-supplied upstream URLs; validate webhook URLs via WHATWG URL parsing plus connect-time `SsrfSafeDnsResolver` on every delivery attempt.
