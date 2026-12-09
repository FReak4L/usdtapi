# Architecture & Design Decisions

## System Topology

```mermaid
flowchart TB
    subgraph Upstreams["Multi-Tier Upstream Providers"]
        T1A["Nobitex API (IRR -> IRT)"]
        T1B["Wallex API (USDTTMN)"]
        T1C["Bitpin Tickers (173 KB)"]
        T1D["OMPFinex API (IRR Guard)"]
        T2["TGJU USDT HTML (#assets1)"]
        M1["TGJU Ajax JSON (ETag / 304)"]
        M2["Binance Vision (9 Cryptos)"]
    end

    subgraph Poller["Decoupled Background Poller (Tokio)"]
        CB["Per-Source Circuit Breakers<br/>(Exponential Backoff + Full Jitter)"]
        QE["Hardened Quality Engine<br/>(Pre-filter Stale -> Unit Rescale -> MAD + Log-Return)"]
        CB --> QE
    end

    Upstreams --> CB
    QE -->|"Arc<MarketSnapshot>"| WATCH["tokio::sync::watch<br/>(Lock-Free O(1) Reads)"]
    QE -->|"MarketStreamEvent"| BCAST["tokio::sync::broadcast<br/>(SSE Fan-Out)"]

    subgraph Store["Embedded SQLite WAL"]
        MPSC["Bounded mpsc (256)"] --> WR["Single Writer Thread<br/>WAL + Hourly Checkpoint"]
    end

    WATCH -->|"Intraday Samples & Alerts"| MPSC
    ADMIN["Admin Runtime Config API"] -->|"Validated Bounds"| MPSC
    MPSC -->|"Hot-Reload watch"| Poller

    subgraph HTTP["Axum 0.8 HTTP/SSE Layer"]
        MW["Request-ID -> RateLimit (IETF) -> 16KiB Limit -> Gzip -> Log-Bucket Metrics"]
        PUB["/api/v1/usdt, /markets, /convert, /history, /stream"]
        ADM["/api/v1/admin/* & /api/v1/alerts (Fail-Closed Constant-Time Auth)"]
        OPS["/health/live, /health/ready, /metrics, /openapi.json, /docs"]
        MW --> PUB
        MW --> ADM
        MW --> OPS
    end

    WATCH --> PUB
    BCAST --> PUB
```

---

## Architecture Decision Records (ADRs)

### ADR-001: Multi-Tier Direct Iranian Connectors + TGJU Enrichment
- **Context:** Live verification on `2026-12-08` proved `tgju.org/crypto/exchanges/local/asset/usdt` returned `HTTP 200` with 55 rows, yet **53/55 exchanges were >8 days stale**, collapsing `tetherify`'s quorum (`1 < 5`). Simultaneously `api.binance.com` returned `HTTP 451` on US VPS hosts.
- **Decision:** Elevate 4 live-verified Iranian JSON APIs (`Nobitex`, `Wallex`, `Bitpin /mkt/tickers/`, `OMPFinex`) to **Tier-1 Direct** sources, retain TGJU HTML as **Tier-2 Enrichment** (deduplicated by canonical slug keeping the fresher quote), set default `min_trusted = 3` with `quorum_tier: "full" | "tier1_only" | "degraded"`, and switch default crypto feed to **`data-api.binance.vision`**.

### ADR-002: Strict 12-Crate Minimal Budget (Zero OpenSSL, Zero CMake, Zero Macro Bloat)
- **Context:** Target deployment includes constrained `4 GiB` Linux VPS hosts without `cmake`/`clang`.
- **Decision:** Keep exactly **12 direct crates** (`axum`, `tokio`, `reqwest(rustls)`, `serde`, `serde_json`, `rusqlite(bundled)`, `tower-http`, `tracing`, `tracing-subscriber`, `thiserror`, `subtle`, `futures-core`). Replace heavy crates with small audited pure-std modules:
  - HTML parsing: ~150 LOC zero-regex streaming scanner (saves `scraper`/`html5ever`/`regex`).
  - Calendar: ~160 LOC Hinnant + Borkowski integer math (saves `chrono`/`time`/`tzdata`).
  - Metrics: ~180 LOC atomic Prometheus `0.0.4` formatter (saves `prometheus`).
  - OpenAPI: Design-first `openapi/openapi.json` + automated `tests/openapi_contract.rs` anti-drift test (saves `utoipa` proc-macro compile RAM).

### ADR-003: Lock-Free `watch` Snapshots & Single-Writer SQLite Actor
- **Context:** Inline upstream fetching on cache expiry triggers cache stampedes (Thundering Herd) and IP bans; concurrent async SQLite writes cause `SQLITE_BUSY`.
- **Decision:** Public HTTP handlers **never** execute upstream HTTP calls or SQLite writes; they clone `Arc<MarketSnapshot>` in $O(1)$ from `tokio::sync::watch`. All SQLite writes serialize cleanly through one dedicated OS thread over a bounded `SyncSender`.

### ADR-004: Fail-Closed Security & Anti-SSRF Boundaries
- **Decision:** Bind `127.0.0.1:8080` by default; disable admin/alert routes (`403`) if `USDTAPI_ADMIN_API_KEY` is `< 32` bytes; verify tokens with `subtle::ConstantTimeEq`; forbid arbitrary runtime upstream URLs; validate webhook URLs against all non-globally-routable IPv4/IPv6 ranges.
