# API Cookbook & Endpoint Reference (`v0.3.1`)

Interactive **OpenAPI 3.1.0** UI is served live at `GET /docs` and the machine-readable schema at `GET /openapi.json`.
Every HTTP response carries `X-API-Version: 1` and `X-Request-Id`. Public market endpoints also emit domain-scoped Weak `ETag`, `Cache-Control`, `Age`, `X-Data-Freshness`, and `X-Source-Status` headers.

## 1. Public USDT, Validators & Arbitrage

```bash
# Aggregated USDT/IRT summary (supports ?allow_degraded=true with Cache-Control: no-store)
curl -i "http://127.0.0.1:8080/api/v1/usdt"
curl -s "http://127.0.0.1:8080/api/v1/usdt?allow_degraded=true"

# Conditional GET -> HTTP 304 Not Modified (zero JSON serialization)
curl -i -H 'If-None-Match: W/"v1-0123456789abcdef"' "http://127.0.0.1:8080/api/v1/usdt"

# Filterable, sortable, paginated trusted exchange list
curl -s "http://127.0.0.1:8080/api/v1/usdt/exchanges?sort=ask&order=asc&limit=10&offset=0"

# Single-exchange forensic breakdown (trust_score, bid/ask, spread, validator history)
curl -s "http://127.0.0.1:8080/api/v1/usdt/exchanges/nobitex"

# Top N cheapest buy & highest sell exchanges
curl -s "http://127.0.0.1:8080/api/v1/usdt/top?n=5"

# Excluded quotes, bad bids & active MAD thresholds (full transparency)
curl -s "http://127.0.0.1:8080/api/v1/usdt/excluded"

# Live 10-stage validator pipeline report (V1..V10 pass/flag/exclude counts)
curl -s "http://127.0.0.1:8080/api/v1/usdt/validators"

# Live net-of-fee cross-exchange arbitrage scanner (supports ?fee_bps=35&min_bps=15)
curl -s "http://127.0.0.1:8080/api/v1/usdt/arbitrage?fee_bps=35&min_bps=15"
```

## 2. Unified Asset Catalog & Multi-Market Endpoints (109 Built-In Live Assets)

```bash
# Unified searchable asset catalog (?category=stablecoin|crypto|gold|coin|fiat, ?q=, ?unit=toman|rial|usd, ?fields=)
curl -s "http://127.0.0.1:8080/api/v1/assets?category=gold&q=geram&unit=toman"
curl -s "http://127.0.0.1:8080/api/v1/assets?category=fiat&fields=symbol,name_en,price_toman,unit_multiplier"

# Unified multi-market dashboard (USDT + 41 Cryptos + 31 Gold/Coins + 36 Fiats)
curl -s "http://127.0.0.1:8080/api/v1/markets"
curl -s "http://127.0.0.1:8080/api/v1/markets/crypto"
curl -s "http://127.0.0.1:8080/api/v1/markets/gold"
curl -s "http://127.0.0.1:8080/api/v1/markets/fiat"

# Direct single-asset lookup by category and symbol/alias
curl -s "http://127.0.0.1:8080/api/v1/markets/crypto/BTC"
curl -s "http://127.0.0.1:8080/api/v1/markets/gold/GERAM18"
curl -s "http://127.0.0.1:8080/api/v1/markets/fiat/JPY"
```

## 3. Exact Conversion, History (JSON/CSV) & Smart SSE

```bash
# Single exact conversion (uses micro-USD & micro-Toman i128 math; pure fiat pairs work without USDT)
curl -s "http://127.0.0.1:8080/api/v1/convert?amount=100&from=USDT&to=IRT&metric=best_buy"
curl -s "http://127.0.0.1:8080/api/v1/convert?amount=1000&from=JPY&to=USD"

# Batch conversion (up to 50 legs in one atomic request)
curl -s -X POST "http://127.0.0.1:8080/api/v1/convert/batch" \
  -H "Content-Type: application/json" \
  -d '{"items":[{"amount":100,"from":"USDT","to":"IRT"},{"amount":1,"from":"GERAM18","to":"USD"}]}'

# Historical daily OHLC rollups & intraday samples (JSON or RFC 4180 formula-safe CSV; ?from=&?to=)
curl -s "http://127.0.0.1:8080/api/v1/history/daily?days=30"
curl -s "http://127.0.0.1:8080/api/v1/history/daily?from=2026-12-01&to=2026-12-09&format=csv"
curl -s "http://127.0.0.1:8080/api/v1/history/samples?day=2026-12-09&limit=50&format=csv"

# Smart Server-Sent Events (SSE) with event filter, min delta bps threshold & Last-Event-ID replay
curl -N "http://127.0.0.1:8080/api/v1/stream?events=market_update,snapshot&min_delta_bps=10"
curl -N -H "Last-Event-ID: 42" "http://127.0.0.1:8080/api/v1/stream"
```

## 4. Multi-Asset Alerts, HMAC Webhooks & Admin Control Plane

All `/api/v1/alerts*` and `/api/v1/admin/*` routes are **fail-closed (`403`)** unless `USDTAPI_ADMIN_API_KEY` (`>= 32` bytes) is configured.

```bash
export KEY="replace-with-your-32-byte-secret-key"

# Create a multi-asset crossing alert (USDT, BTC, GERAM18, USD, or any configured custom asset)
curl -s -X POST "http://127.0.0.1:8080/api/v1/alerts" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"label":"18K Gold > 26M","asset":"GERAM18","direction":"above","target_toman":26000000,"one_shot":true,"webhook_url":"https://hooks.example.com/alerts"}'

# Trigger a non-mutating synthetic HMAC-SHA256 test webhook delivery
curl -s -X POST "http://127.0.0.1:8080/api/v1/alerts/1/test" \
  -H "Authorization: Bearer $KEY"

# Inspect all 14 source connectors, latency, ETag 304 hits & circuit breaker state
curl -s "http://127.0.0.1:8080/api/v1/admin/sources" \
  -H "Authorization: Bearer $KEY"

# Hot-reload runtime config (source intervals, validator knobs, custom asset watchlists)
curl -s -X PATCH "http://127.0.0.1:8080/api/v1/admin/config?dry_run=true" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"sources":{"tabdeal":{"poll_interval_sec":20}},"assets":{"disabled":["SHIB"]}}'

# Trigger guarded singleflight manual refresh & observability endpoints
curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/poll" -H "Authorization: Bearer $KEY"
curl -s "http://127.0.0.1:8080/health/live"
curl -s "http://127.0.0.1:8080/health/ready"
curl -s "http://127.0.0.1:8080/metrics"
```
