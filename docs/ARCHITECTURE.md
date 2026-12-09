# Architecture & Design Decisions (`v0.3.0`)

## System Topology

```mermaid
flowchart TB
    subgraph Upstreams["14 Multi-Tier Live Upstreams (Declarative SOURCE_SPECS)"]
        OB["6 Tier-1 Direct Orderbook Exchanges (Weight 100)<br/>Nobitex · Wallex · Bitpin L2 · OMPFinex L2 · Tabdeal · Exir"]
        OTC["5 Tier-1 Direct OTC/Broker Exchanges (Weight 40)<br/>Bit24 Pro · TetherLand · AbanTether · OK-EX · Sarmayex"]
        T2["Tier-2 Aggregator (Weight 25)<br/>TGJU USDT HTML (#assets1)"]
        MK["Global & Domestic Markets (108+ Assets)<br/>Binance Vision (2x20 Gzip, 40+TON) · TGJU Ajax (ETag/304, 31 Gold + 36 Fiat)"]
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
- **Context:** Single-source aggregators (`tgju.org`) suffer prolonged stalls where dozens of rows freeze simultaneously. Meanwhile, direct Iranian exchange APIs differ in liquidity depth: L2 orderbooks (`Nobitex`, `Wallex`, `Bitpin`, `OMPFinex`, `Tabdeal`, `Exir`) reflect live matched liquidity, whereas OTC/broker quotes (`Bit24 Pro`, `TetherLand`, `AbanTether`, `OK-EX`, `Sarmayex`) carry broker spreads and slower refresh rates.
- **Decision:** Model all 14 sources declaratively in `SOURCE_SPECS` (`src/sources/mod.rs`) with `ExchangeKind` weights (`Orderbook = 100`, `OtcBroker = 40`, `Aggregator = 25`), per-source minimum poll floors (e.g., `Sarmayex min_poll_sec = 30`), and canonical slug deduplication preserving the fresher or higher-tier quote.

### ADR-002: Strict 12-Crate Minimal Budget (Zero OpenSSL, Zero CMake, Zero Macro Bloat)
- **Context:** Target deployment includes constrained `4 GiB` Linux VPS hosts without `cmake`/`clang`, and every extra dependency widens supply-chain attack surface.
- **Decision:** Hold the exact **12 direct crates** (`axum`, `tokio`, `reqwest(rustls)`, `serde(derive,rc)`, `serde_json`, `rusqlite(bundled)`, `tower-http`, `tracing`, `tracing-subscriber`, `thiserror`, `subtle`, `futures-core`) across the entire `v0.3.0` expansion. Pure-Rust audited std modules replace heavy crates:
  - HTML table scanner (`src/sources/tgju_html.rs`): single-pass zero-regex parser.
  - Calendar (`src/jalali.rs`): Hinnant Gregorian + Borkowski Jalali + RFC 3339 parser in $O(1)$ integer math.
  - Crypto signing (`src/alerts.rs`): FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 verified against RFC 4231 vectors.
  - Metrics (`src/api/metrics.rs`): lock-free atomic Prometheus `0.0.4` exposition with contiguous family output.
  - OpenAPI (`openapi/openapi.json` + `tests/openapi_contract.rs`): design-first spec verified in CI for 1:1 route & schema parity.

### ADR-003: Per-Domain Immutable Snapshots, Lock-Free `watch` & Zero-Write Alert Watermarks
- **Context:** Polling 14 sources across 108+ assets would cause unnecessary `ETag` invalidations and SQLite lock traffic if all domains shared a single version counter or evaluated alert SQL queries on every tick.
- **Decision:** Store slices as `Arc<[T]>` with independent domain versions (`usdt_version`, `crypto_version`, `tgju_version`) so Binance ticks never invalidate `/api/v1/usdt` `304` caches. Maintain an in-memory `RwLock<Vec<AlertWatermark>>` cache synchronized by the SQLite writer thread so quiet ticks execute **zero** SQLite transactions.

### ADR-004: Fail-Closed Security, Pre-Auth Middleware & Connect-Time Anti-SSRF
- **Decision:** Bind `127.0.0.1:8080` by default; fail-closed (`403`) on `/api/v1/admin/*` and `/api/v1/alerts*` unless `USDTAPI_ADMIN_API_KEY >= 32` bytes; verify Bearer tokens via `subtle::ConstantTimeEq` **before** JSON/Path/Query extractors run; throttle failed auth attempts per `IpAddr`; forbid runtime-supplied upstream URLs; validate webhook URLs via WHATWG URL parsing plus connect-time `SsrfSafeDnsResolver` on every delivery attempt.
