# Configuration Manual (Environment + Hot-Reload Runtime Config)

`usdtapi` separates configuration into **two strict security tiers**:

1. **Static Bootstrap ENV (Immutable at Runtime):** Network bind address, secrets, SQLite file path, and optional outbound proxy. Never exposed or editable over HTTP.
2. **Hot-Reload Runtime Config (Persisted in SQLite + Broadcast via `watch`):** Every operational polling, quality, storage, and HTTP parameter — editable live via `PATCH /api/v1/admin/config` or `PATCH /api/v1/admin/sources/{id}` with **compile-time hard bounds**, `?dry_run=true`, atomic rollback, and an immutable audit log.

---

## 1. Environment Variables (Process Startup)

| Variable | Default | Required | Security / Behavior |
|---|---|---:|---|
| `USDTAPI_BIND_ADDR` | `127.0.0.1:8080` | No | Defaults to loopback-only; set `0.0.0.0:8080` behind TLS reverse proxy |
| `USDTAPI_DB_PATH` | `./data/usdtapi.db` | No | SQLite WAL file path (`:memory:` supported for tests) |
| `USDTAPI_ADMIN_API_KEY` | *(unset)* | For Admin/Alerts | **Fail-closed:** must be `>= 32` bytes or `/api/v1/admin/*` and `/api/v1/alerts` return `403 ADMIN_API_DISABLED` |
| `USDTAPI_METRICS_TOKEN` | *(unset)* | No | Optional Bearer token protecting `GET /metrics` |
| `UPSTREAM_PROXY_URL` | *(unset)* | No | Optional HTTP/SOCKS proxy for upstream connectors ONLY (never settable via API) |
| `RUST_LOG` | `usdtapi=info,tower_http=info` | No | Standard `tracing_subscriber` EnvFilter |
| `USDTAPI_LOG_FORMAT` | `text` | No | `text` or `json` structured logs |
| `USDTAPI_CORS_ORIGINS` | `*` | No | Comma-separated allowed origins or `*` |

---

## 2. Runtime Configuration Keys & Compile-Time Safety Bounds

Every key below can be modified at runtime without restarting `usdtapi`. Out-of-bounds updates are atomically rejected with `HTTP 422 CONFIG_OUT_OF_BOUNDS` and `invalid_params`.

### 2.1 Per-Source Polling Controls (`sources.<id>.*`)
Allowed built-in `<id>` values: `nobitex`, `wallex`, `bitpin`, `ompfinex`, `tgju_usdt`, `tgju_market`, `binance_vision`.

| Key | Default | Hard Bounds (`min..=max`) | Effect |
|---|---|---|---|
| `sources.<id>.enabled` | `true` | `bool` | Live enable/disable any exchange or market feed |
| `sources.<id>.poll_interval_sec` | `30` (Tier-1) / `60` (Binance) / `120` (TGJU) | `15 ..= 3600` | Exact polling cadence per upstream (seconds) |
| `sources.<id>.timeout_ms` | `6000` | `1500 ..= 30000` | Per-request timeout (milliseconds) |

### 2.2 Quality Engine Controls (`quality.*`)

| Key | Default | Hard Bounds (`min..=max`) | Effect |
|---|---|---|---|
| `quality.dev_tolerance_pct` | `2.5` | `0.5 ..= 15.0` | Minimum outlier band floor (%) |
| `quality.mad_multiplier` | `3.5` | `1.5 ..= 10.0` | Adaptive MAD band multiplier $k_{\text{MAD}}$ |
| `quality.max_band_pct` | `12.0` | `3.0 ..= 25.0` | Upper safety ceiling for adaptive band ($\ge$ `dev_tolerance_pct`) |
| `quality.max_stale_minutes` | `360` | `5 ..= 4320` | Drop quotes older than this BEFORE median/MAD |
| `quality.stale_warn_minutes` | `90` | `1 ..= 1440` | Flag quotes as `delayed` ($\le$ `max_stale_minutes`) |
| `quality.max_future_skew_minutes` | `15` | `1 ..= 120` | Clamp upstream clocks ahead of server time |
| `quality.max_spread_pct` | `5.0` | `0.5 ..= 25.0` | Drop `bid` (`BAD_BID_DROPPED`) when ask-bid spread exceeds limit |
| `quality.min_trusted` | `3` | `1 ..= 30` | Minimum trusted exchanges required for `quorum_ok = true` |
| `quality.blocklist` | `["پول نو"]` | `<= 200` items, `1..=64` B | Exclude exchanges by Persian/English name or slug |
| `quality.allowlist` | `[]` | `<= 200` items, `1..=64` B | Force-include specific exchanges across staleness/outlier filters |

### 2.3 Storage & HTTP Controls (`storage.*`, `http.*`)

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

# 1. Dry-run validate a faster Nobitex poll interval (20s) + tighter MAD cap
curl -s -X PATCH "http://127.0.0.1:8080/api/v1/admin/config?dry_run=true" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"sources":{"nobitex":{"poll_interval_sec":20}},"quality":{"max_band_pct":10.0}}'

# 2. Tune a single exchange directly
curl -s -X PATCH "http://127.0.0.1:8080/api/v1/admin/sources/tgju_usdt" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"enabled":true,"poll_interval_sec":180,"timeout_ms":8000}'

# 3. Roll back to the previous config version in one request
curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/config/rollback" \
  -H "Authorization: Bearer $KEY"

# 4. Inspect immutable audit trail
curl -s "http://127.0.0.1:8080/api/v1/admin/config/audit?limit=20" \
  -H "Authorization: Bearer $KEY"
```
