# Configuration Manual (Environment + Hot-Reload Runtime Config, `v0.3.1`)

`usdtapi` separates configuration into **two strict security tiers**:

1. **Static Bootstrap ENV (Immutable at Runtime):** Network bind address, secrets, SQLite file path, trusted proxies, and optional outbound HTTP/HTTPS proxy. Never exposed or editable over HTTP.
2. **Hot-Reload Runtime Config (`schema_version = 3`, Persisted in SQLite + Lock-Free `watch<Arc<RuntimeConfig>>`):** Every operational polling, 10-stage validator, asset watchlist, storage, and HTTP parameter — editable live via `PATCH /api/v1/admin/config` or `PATCH /api/v1/admin/sources/{id}` with **compile-time hard bounds**, `?dry_run=true`, atomic rollback (including explicit `?version=N`), and an immutable audit log. Upgrading from `v0.2.0` SQLite databases automatically backfills newly added `v0.3.x` sources and defaults without data loss.

---

## 1. Environment Variables (Process Startup)

| Variable | Default | Required | Security / Behavior |
|---|---|---:|---|
| `USDTAPI_BIND_ADDR` | `127.0.0.1:8080` | No | Defaults to loopback-only when `PORT` is also unset; set `0.0.0.0:8080` behind a TLS reverse proxy |
| `PORT` | *(unset)* | No | PaaS / Cloud Run port fallback: when `USDTAPI_BIND_ADDR` is unset and `PORT` is `1..=65535`, auto-binds `0.0.0.0:$PORT` |
| `USDTAPI_DB_PATH` | `./data/usdtapi.db` | No | SQLite WAL file path (`:memory:` supported for tests) |
| `USDTAPI_ADMIN_API_KEY` | *(unset)* | For Admin/Alerts | **Fail-closed:** must be `>= 32` bytes or `/api/v1/admin/*` and `/api/v1/alerts*` return `403 ADMIN_API_DISABLED` |
| `USDTAPI_METRICS_TOKEN` | *(unset)* | No | Optional Bearer token (`>= 32` bytes if set) protecting `GET /metrics` (shares per-IP auth-failure lockout) |
| `USDTAPI_WEBHOOK_SECRET` | *(unset)* | No | Optional HMAC-SHA256 signing key (`>= 16` bytes if set) emitting `X-UsdtApi-Signature-256: sha256=<hex>` over `"{ts}.{body}"`; redacted in `Debug` |
| `USDTAPI_TRUSTED_PROXIES` | *(unset)* | No | Comma-separated exact IPs **and CIDR prefixes** (e.g. `10.0.0.0/8,169.254.0.0/16,127.0.0.1/32,::1/128`, IPv4-mapped IPv6 supported) permitted to supply `X-Forwarded-For` / `X-Real-IP` |
| `UPSTREAM_PROXY_URL` | *(unset)* | No | Optional **HTTP/HTTPS** proxy (`http://...` or `https://...`) for upstream connectors ONLY (never settable via API) |
| `RUST_LOG` | `usdtapi=info,tower_http=info` | No | Standard `tracing_subscriber` EnvFilter |
| `USDTAPI_LOG_FORMAT` | `text` | No | `text` or `json` structured logs |
| `USDTAPI_CORS_ORIGINS` | `*` | No | Comma-separated allowed origins or `*` |

---

## 2. Runtime Configuration Keys & Compile-Time Safety Bounds

Every key below can be modified live without restarting `usdtapi`. Out-of-bounds updates are atomically rejected with `HTTP 422 CONFIG_OUT_OF_BOUNDS` and structured `invalid_params`.

### 2.1 Per-Source Polling Controls (`sources.<id>.*`)
Allowed built-in `<id>` values (**14 total**, defined in `SOURCE_SPECS` in `src/domain.rs`):
- **Tier-1 Orderbook (7):** `nobitex`, `wallex`, `bitpin`, `ompfinex`, `tabdeal`, `exir`, `bit24`
- **Tier-1 OTC/Broker (4):** `tetherland`, `abantether`, `okex`, `sarmayex`
- **Tier-2 & Markets (3):** `tgju_usdt`, `tgju_market`, `binance_vision`

| Key | Default | Hard Bounds (`min..=max`) | Effect |
|---|---|---|---|
| `sources.<id>.enabled` | `true` | `bool` | Live enable/disable any exchange or market feed |
| `sources.<id>.poll_interval_sec` | `30` (7 Orderbooks) / `45` (`tetherland`, `abantether`, `okex`) / `60` (`sarmayex`, `binance_vision`) / `120` (`tgju_usdt`, `tgju_market`) | `min_poll_sec ..= 3600` (`15` standard; `30` for `sarmayex`, `tgju_usdt`, `tgju_market`) | Exact polling cadence per upstream (seconds) |
| `sources.<id>.timeout_ms` | `6000` (all 14 sources) | `1500 ..= 30000` | Per-request timeout (milliseconds) |

### 2.2 10-Stage Quality & Validator Controls (`quality.*`)

| Key | Default | Hard Bounds (`min..=max`) | Effect |
|---|---|---|---|
| `quality.dev_tolerance_pct` | `2.5` | `0.5 ..= 15.0` | Minimum outlier band floor (%) (`V7`) |
| `quality.mad_multiplier` | `3.5` | `1.5 ..= 10.0` | Adaptive MAD band multiplier $k_{\text{MAD}}$ (`V7`) |
| `quality.max_band_pct` | `12.0` | `3.0 ..= 25.0` | Upper safety ceiling for adaptive band ($\ge$ `dev_tolerance_pct`) (`V7`) |
| `quality.max_stale_minutes` | `360` | `5 ..= 4320` | Drop quotes older than this BEFORE median/MAD (`V3`) |
| `quality.stale_warn_minutes` | `90` | `1 ..= 1440` | Flag quotes as `delayed` ($\le$ `max_stale_minutes`) (`V3`) |
| `quality.max_future_skew_minutes` | `15` | `1 ..= 120` | Clamp upstream clocks ahead of server time (`V3`) |
| `quality.max_spread_pct` | `5.0` | `0.5 ..= 25.0` | Drop `bid` (`bad_bid_dropped`) when ask-bid spread exceeds limit (`V8`) |
| `quality.min_trusted` | `3` | `1 ..= 30` | Minimum trusted exchanges required for `quorum_ok = true` (`V9`) |
| `quality.max_frozen_polls` | `10` | `3 ..= 100` | Exclude a stuck connector (`FROZEN_QUOTE`) after $N$ consecutive fresh polls with identical `(ask, bid, high, low)` while Orderbook peers moved $\ge 50\text{ bps}$ (`V5`) |
| `quality.max_velocity_bps` | `300.0` | `50.0 ..= 5000.0` | Exclude unilateral tick-to-tick jumps (`VELOCITY_SPIKE`) exceeding threshold within $\le 60\text{s}$ without Orderbook peer confirmation (`V6`) |
| `quality.default_arb_fee_bps` | `35.0` | `0.0 ..= 500.0` | Default round-trip exchange fee assumption (bps) for `/api/v1/usdt/arbitrage` (`V10`) |
| `quality.blocklist` | `["پول نو"]` | `<= 200` items, `1..=64` B | Exclude exchanges by Persian/English name or slug (`V1`) |
| `quality.allowlist` | `[]` | `<= 200` items, `1..=64` B | Force-include specific exchanges across staleness/outlier filters (`V1`) |

### 2.3 Dynamic Asset Watchlists (`assets.*`)

| Key | Default | Hard Bounds | Effect |
|---|---|---|---|
| `assets.disabled` | `[]` | `<= 200` symbols | Hide built-in crypto/gold/fiat symbols from responses |
| `assets.custom_crypto` | `[]` | `<= 50` entries (`^[A-Z0-9]{2,12}$`) | Add extra live Binance Vision USDT pairs dynamically at runtime |
| `assets.custom_tgju` | `[]` | `<= 50` entries (`key`: `^[a-z0-9_-]{2,40}$`, `symbol`: `^[A-Z0-9][A-Z0-9_]{1,15}$`) | Add extra live TGJU `ajax.json` keys dynamically at runtime |

### 2.4 Storage & HTTP Controls (`storage.*`, `http.*`)

| Key | Default | Hard Bounds (`min..=max`) | Effect |
|---|---|---|---|
| `storage.snapshot_interval_min` | `20` | `1 ..= 1440` | Intraday SQLite sample persistence interval |
| `storage.retention_days` | `90` | `7 ..= 730` | Automatic pruning window + hourly `wal_checkpoint(TRUNCATE)` |
| `http.cache_max_age_sec` | `15` | `0 ..= 600` | `Cache-Control: public, max-age=...` |
| `http.stale_while_revalidate_sec` | `60` | `0 ..= 3600` | `Cache-Control: stale-while-revalidate=...` |
| `http.max_fresh_age_sec` | `180` | `15 ..= 7200` | Threshold between `X-Data-Freshness: fresh` and `stale` |
| `http.rate_limit_rpm` | `120` | `10 ..= 10000` | Per-IP token bucket refill rate (requests/min) |
| `http.rate_limit_burst` | `30` | `5 ..= 500` | Per-IP burst capacity |
| `http.max_sse_clients` | `500` | `1 ..= 2000` | Concurrent `/api/v1/stream` subscriber cap |
| `http.manual_poll_cooldown_sec` | `10` | `5 ..= 600` | Cooldown between `POST /api/v1/admin/poll` calls |
| `http.default_currency_unit` | `"IRT"` | `"IRT" \| "IRR"` | Default display unit preference |
| `http.digest_hour` | `21` | `0 ..= 23` | Daily summary hour (Tehran time) |

---

## 3. Hot-Reload Examples

```bash
export KEY="your-32-plus-byte-admin-secret-key-here"

# 1. Dry-run validate faster Tabdeal polling + tighter tick-velocity threshold (bps)
curl -s -X PATCH "http://127.0.0.1:8080/api/v1/admin/config?dry_run=true" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"sources":{"tabdeal":{"poll_interval_sec":20}},"quality":{"max_velocity_bps":250.0}}'

# 2. Tune a single exchange directly
curl -s -X PATCH "http://127.0.0.1:8080/api/v1/admin/sources/sarmayex" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"enabled":true,"poll_interval_sec":60,"timeout_ms":8000}'

# 3. Roll back to the previous config version (or specify ?version=N)
curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/config/rollback" \
  -H "Authorization: Bearer $KEY"

# 4. Inspect immutable audit trail
curl -s "http://127.0.0.1:8080/api/v1/admin/config/audit?limit=20" \
  -H "Authorization: Bearer $KEY"
```
