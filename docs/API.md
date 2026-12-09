# API Cookbook & Endpoint Reference

Interactive OpenAPI 3.1.0 UI is served live at `GET /docs` and raw schema at `GET /openapi.json`.

## Public Market Queries

```bash
# 1. Aggregated USDT/IRT summary (with ETag + freshness headers)
curl -i "http://127.0.0.1:8080/api/v1/usdt"

# 2. Conditional GET -> HTTP 304 Not Modified (zero JSON serialization)
curl -i -H 'If-None-Match: "v1-1796760000-298500-4"' "http://127.0.0.1:8080/api/v1/usdt"

# 3. Trusted exchanges sorted by lowest ask, paginated
curl -s "http://127.0.0.1:8080/api/v1/usdt/exchanges?sort=ask&order=asc&limit=10&offset=0"

# 4. Top 5 cheapest buy & highest sell exchanges
curl -s "http://127.0.0.1:8080/api/v1/usdt/top?n=5"

# 5. Excluded quotes, bad bids & active MAD thresholds (full transparency)
curl -s "http://127.0.0.1:8080/api/v1/usdt/excluded"

# 6. Unified multi-market dashboard (USDT + 9 Cryptos + 8 Gold/Coins + 7 Fiat)
curl -s "http://127.0.0.1:8080/api/v1/markets"
curl -s "http://127.0.0.1:8080/api/v1/markets/crypto"
curl -s "http://127.0.0.1:8080/api/v1/markets/gold"
curl -s "http://127.0.0.1:8080/api/v1/markets/fiat"

# 7. Exact multi-asset conversion calculator
curl -s "http://127.0.0.1:8080/api/v1/convert?amount=100&from=USDT&to=IRT&metric=best_buy"
curl -s "http://127.0.0.1:8080/api/v1/convert?amount=0.25&from=BTC&to=GERAM18&metric=median"

# 8. Historical daily OHLC rollups (with Jalali dates) & intraday samples
curl -s "http://127.0.0.1:8080/api/v1/history/daily?days=7"
curl -s "http://127.0.0.1:8080/api/v1/history/samples?day=2026-12-08&limit=50"

# 9. Real-time Server-Sent Events (SSE) stream
curl -N "http://127.0.0.1:8080/api/v1/stream"
```

## Alerts & Admin Operations (Requires `USDTAPI_ADMIN_API_KEY >= 32 bytes`)

```bash
export KEY="replace-with-your-32-byte-secret-key"

# Create a one-shot crossing alert
curl -s -X POST "http://127.0.0.1:8080/api/v1/alerts" \
  -H "Authorization: Bearer $KEY" \
  -H "Content-Type: application/json" \
  -d '{"label":"USDT > 305k","metric":"median","direction":"above","target_toman":305000,"one_shot":true}'

# Inspect per-source health, latency, ETag 304 hits & circuit breaker state
curl -s "http://127.0.0.1:8080/api/v1/admin/sources" \
  -H "Authorization: Bearer $KEY"

# Trigger guarded singleflight manual refresh
curl -s -X POST "http://127.0.0.1:8080/api/v1/admin/poll" \
  -H "Authorization: Bearer $KEY"

# Observability probes & Prometheus metrics
curl -s "http://127.0.0.1:8080/health/live"
curl -s "http://127.0.0.1:8080/health/ready"
curl -s "http://127.0.0.1:8080/metrics"
```
