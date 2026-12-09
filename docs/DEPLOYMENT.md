# Production Deployment & SRE Operations Runbook (`v0.3.1`)

This runbook provides production-ready, standards-compliant deployment templates and operational procedures for running **`usdtapi`** reliably across **Fly.io**, **Docker / Docker Compose**, **Linux `systemd`**, **Google Cloud Run**, **AWS Lambda**, **Vercel Rust**, **Caddy / Nginx** TLS reverse proxies, and **GitHub Pages** static documentation portals.

---

## 1. Architecture & Runtime Footprint Constraints

`usdtapi` is engineered as a **stateful single-binary service** (`8.0 MiB` stripped binary, `14.2 – 14.3 MiB` live RSS across all 14 live feeds and 109 built-in assets):

- **Always-on background pollers (`tokio::spawn`):** Polling runs continuously off the HTTP request path so public reads stay $O(1)$ lock-free via `tokio::sync::watch`.
- **Embedded SQLite WAL (`rusqlite`):** Persists intraday samples, daily OHLC rollups, crossing alerts, and hot-reloadable `RuntimeConfig` audit trails through a single writer thread.
- **Long-lived SSE streams (`/api/v1/stream`):** Requires a host and reverse proxy that allow long-lived `text/event-stream` responses without response buffering or short idle timeouts.

### Platform Compatibility Matrix

| Target | Suitability | Full Features (SSE, SQLite, Alerts, Admin) | Typical Cost |
|---|---|---|---|
| **Linux VPS (`systemd`)** | **Recommended** | Yes (100%, persistent SQLite WAL + unlimited SSE) | Existing VPS (`>= 256 MiB` RAM) |
| **Docker / Docker Compose** | **Recommended** | Yes (100%, persistent volume + unlimited SSE) | Existing Docker host |
| **Fly.io (Apps v2, 1 Machine + Volume)** | **Recommended** | Yes (100%, persistent NVMe volume + unlimited SSE) | `~$2.09/mo` (fits inside Fly's `$5/mo` Free Plan credit) |
| [**Google Cloud Run** (`serverless/cloud-run/`)](../serverless/cloud-run/README.md) | **Supported (0 LOC)** | Stock `8.0 MiB` binary, native SSE up to `3600s`, ephemeral `/tmp` SQLite WAL | Always-free tier (`2M` req, `1 GiB` NA egress/mo — pair with Cloudflare CDN) |
| [**AWS Lambda (`arm64`)** (`serverless/aws-lambda/`)](../serverless/aws-lambda/README.md) | **Supported (Adapter)** | Isolated `lambda_http` adapter, lazy singleflight refresh, ephemeral `/tmp` SQLite; SSE billed & timeout-capped | Always-free tier (`1M` req + `400k` GB-s/mo) |
| [**Vercel Rust (Fluid Compute)** (`serverless/vercel/`)](../serverless/vercel/README.md) | **Supported (Adapter)** | Isolated `vercel_runtime` adapter, lazy refresh, SSE up to `300s`, ephemeral `/tmp` SQLite | Hobby `$0` hard cap (non-commercial ToS); Pro for commercial |
| **Monolithic Cloudflare Workers (`workers-rs`)** | Not natively supported | Ephemeral WASM runtime lacks `rusqlite`, `UPSTREAM_PROXY_URL`, and ArvanCloud-safe egress; **4-crate core library (`--no-default-features`) compiles cleanly for `wasm32`** for hybrid edge reads | — |
| **GitHub Pages (`github.io`)** | Docs / OpenAPI UI only | Static Scalar `/docs` portal pointing at a live `usdtapi` backend | Free |

> See [`serverless/README.md`](../serverless/README.md) for detailed trade-offs, deployment manifests, and isolated Cargo packages for Cloud Run, AWS Lambda, and Vercel Rust.

---

## 2. Deploying on Fly.io (Apps v2 — Single Machine + SQLite Volume)

### 2.1 Free Plan Economics & Hard Rules
- **Machine:** `1 × shared-cpu-1x` (`256 MB` RAM, always running) ≈ **`$1.94/month`**.
- **Volume:** `1 GB` NVMe persistent volume mounted at `/data` ≈ **`$0.15/month`**.
- **Total:** **`~$2.09/month`**, comfortably within Fly.io's `$5/month` Free Plan credit (requires a verified Fly.io account with card on file; without a card, Fly provides only a 7-day `$1` trial).
- **Mandatory SQLite Single-Machine Invariants:**
  1. Always pass **`--ha=false`** to `fly deploy` so Fly does not auto-provision a second Machine (a SQLite persistent volume can only mount to one active writer).
  2. Set **`auto_stop_machines = "off"`** and **`min_machines_running = 1`** so background pollers, crossing alerts, intraday snapshots, and SSE clients never hibernate.
  3. Set **`kill_signal = "SIGTERM"`** and **`kill_timeout = "15s"`** so `usdtapi` drains SSE clients cleanly and joins its SQLite writer thread before shutdown.

### 2.2 Production `fly.toml` Template

Save as `fly.toml` in your deployment repository:

```toml
app = "usdtapi"
primary_region = "fra" # Frankfurt: low latency to Iranian exchanges & zero Binance Vision geo-block

[build]
  dockerfile = "Dockerfile"

[env]
  USDTAPI_BIND_ADDR = "0.0.0.0:8080"
  USDTAPI_DB_PATH = "/data/usdtapi.db"
  USDTAPI_LOG_FORMAT = "json"
  RUST_LOG = "usdtapi=info,tower_http=info"

[deploy]
  strategy = "immediate" # Releases SQLite volume lock cleanly before starting the replacement machine

[http_service]
  internal_port = 8080
  force_https = true
  auto_stop_machines = "off"
  auto_start_machines = true
  min_machines_running = 1

  [http_service.concurrency]
    type = "connections"
    soft_limit = 400
    hard_limit = 600

  [[http_service.checks]]
    grace_period = "15s"
    interval = "30s"
    method = "GET"
    timeout = "5s"
    path = "/health/live"

[[mounts]]
  source = "usdtapi_data"
  destination = "/data"
  initial_size = "1gb"

[[vm]]
  size = "shared-cpu-1x"
  memory = "256mb"

kill_signal = "SIGTERM"
kill_timeout = "15s"
```

> **Operational Note on Rate Limiting Behind Fly Proxy (`v0.3.1`):**
> `USDTAPI_TRUSTED_PROXIES` supports both exact IPs and **CIDR prefixes** (e.g., `10.0.0.0/8,169.254.0.0/16,127.0.0.1/32,::1/128`, including IPv4-mapped IPv6) before walking concatenated `X-Forwarded-For` headers, and does not yet parse Fly's `Fly-Client-IP` header directly. Configure your internal proxy CIDR in `USDTAPI_TRUSTED_PROXIES` (or tune `http.rate_limit_rpm` and `http.rate_limit_burst` via `PATCH /api/v1/admin/config`) so public clients behind Fly Proxy receive isolated per-IP rate-limit buckets.

### 2.3 Step-by-Step Fly.io Launch & Rollback

```bash
# 1. Authenticate locally
fly auth login

# 2. Register app without auto-deploying yet
fly apps create usdtapi --org personal

# 3. Create the persistent 1 GB SQLite NVMe volume in Frankfurt
fly volumes create usdtapi_data --region fra --size 1 --app usdtapi

# 4. Set secrets (never stored in fly.toml or Git; >= 32 bytes for Admin/Metrics, >= 16 bytes for Webhooks)
fly secrets set --app usdtapi \
  USDTAPI_ADMIN_API_KEY="$(openssl rand -hex 32)" \
  USDTAPI_METRICS_TOKEN="$(openssl rand -hex 32)" \
  USDTAPI_WEBHOOK_SECRET="$(openssl rand -hex 32)"

# 5. Deploy strictly as a single-machine app (SQLite-safe, Free-Plan-safe)
fly deploy --ha=false --app usdtapi

# Verify live health & market data
curl -sf https://usdtapi.fly.dev/health/live
curl -sf https://usdtapi.fly.dev/health/ready
curl -sf https://usdtapi.fly.dev/api/v1/usdt | jq '.stats | {median_toman, trusted_count, quorum_tier}'

# Instant 1-command rollback if a release ever misbehaves
fly releases --app usdtapi
fly releases rollback <previous-version> --app usdtapi
```

### 2.4 Automated Fly.io Deployment via GitHub Actions

Create `.github/workflows/deploy-fly.yml` and store a scoped deploy token (`fly tokens create deploy -a usdtapi`) in **Repository Settings → Secrets and variables → Actions → `FLY_API_TOKEN`**:

```yaml
name: Deploy to Fly.io

on:
  workflow_dispatch:
  release:
    types: [published]

concurrency:
  group: fly-deploy-production
  cancel-in-progress: false

jobs:
  deploy:
    name: Build & Deploy Single-Machine Fly App
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - name: Checkout repository
        uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4

      - name: Setup flyctl
        uses: superfly/flyctl-actions/setup-flyctl@master

      - name: Deploy with single-machine SQLite guard
        env:
          FLY_API_TOKEN: ${{ secrets.FLY_API_TOKEN }}
        run: |
          test -n "$FLY_API_TOKEN" || { echo "FLY_API_TOKEN secret is not configured"; exit 1; }
          flyctl deploy --remote-only --ha=false

      - name: Post-deploy liveness verification
        run: |
          for i in $(seq 1 12); do
            if curl -sf "https://usdtapi.fly.dev/health/live" >/dev/null; then
              echo "Fly.io deployment is live"
              exit 0
            fi
            sleep 5
          done
          echo "Health check failed after 60s" >&2
          exit 1
```

---

## 3. Production Docker & Docker Compose Templates

### 3.1 Multi-Stage Hardened `Dockerfile`

Zero system OpenSSL or CMake required (`AWS_LC_SYS_CMAKE_BUILDER=0`), reproducible `--locked` build, non-root UID `10001`:

```dockerfile
# syntax=docker/dockerfile:1.7

FROM rust:1.89-slim-bookworm AS builder
WORKDIR /build

ENV AWS_LC_SYS_CMAKE_BUILDER=0 \
    CARGO_BUILD_JOBS=2

COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY src ./src
COPY openapi ./openapi

RUN cargo build --release --locked --bin usdtapi

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 usdtapi \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin usdtapi \
    && mkdir -p /data \
    && chown 10001:10001 /data

COPY --from=builder /build/target/release/usdtapi /usr/local/bin/usdtapi

USER 10001:10001
WORKDIR /data

ENV USDTAPI_BIND_ADDR=0.0.0.0:8080 \
    USDTAPI_DB_PATH=/data/usdtapi.db \
    USDTAPI_LOG_FORMAT=json

EXPOSE 8080
VOLUME ["/data"]
STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/usdtapi"]
```

### 3.2 Production `docker-compose.yml`

```yaml
services:
  usdtapi:
    build:
      context: .
      dockerfile: Dockerfile
    image: usdtapi:0.3.1
    restart: unless-stopped
    read_only: true
    security_opt:
      - no-new-privileges:true
    cap_drop:
      - ALL
    ports:
      - "127.0.0.1:8080:8080"
    env_file:
      - .env
    environment:
      USDTAPI_BIND_ADDR: "0.0.0.0:8080"
      USDTAPI_DB_PATH: "/data/usdtapi.db"
      USDTAPI_LOG_FORMAT: "json"
    volumes:
      - usdtapi_data:/data
    deploy:
      resources:
        limits:
          memory: 128M
          cpus: "0.50"
    stop_grace_period: 15s

volumes:
  usdtapi_data:
```

---

## 4. Hardened Linux `systemd` Unit (Bare-Metal / VPS)

```ini
# /etc/systemd/system/usdtapi.service
[Unit]
Description=usdtapi — Financial Market & Iranian USDT REST/SSE API
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/usdtapi
EnvironmentFile=/etc/usdtapi/usdtapi.env
Environment=USDTAPI_BIND_ADDR=127.0.0.1:8080
Environment=USDTAPI_DB_PATH=/var/lib/usdtapi/usdtapi.db
Environment=USDTAPI_LOG_FORMAT=json

# Process isolation & sandboxing
DynamicUser=yes
StateDirectory=usdtapi
StateDirectoryMode=0750
WorkingDirectory=/var/lib/usdtapi
NoNewPrivileges=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectSystem=strict
ProtectHome=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
MemoryMax=128M

# Clean SSE drain & SQLite WAL shutdown
KillSignal=SIGTERM
TimeoutStopSec=15
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Install & verify:

```bash
sudo install -m 0755 target/release/usdtapi /usr/local/bin/usdtapi
sudo install -d -m 0750 /etc/usdtapi
sudo install -m 0600 .env /etc/usdtapi/usdtapi.env
sudo systemctl daemon-reload
sudo systemctl enable --now usdtapi
sudo systemctl status usdtapi
```

---

## 5. Reverse Proxy TLS & SSE Configuration (Caddy & Nginx)

Always terminate TLS at a reverse proxy while keeping `usdtapi` bound to `127.0.0.1:8080` and setting `USDTAPI_TRUSTED_PROXIES=127.0.0.1,::1`.

### 5.1 Caddy (`Caddyfile`) — Automatic HTTPS + Zero-Buffering SSE

```caddyfile
api.example.com {
    encode gzip

    # Optional: block public /metrics if USDTAPI_METRICS_TOKEN is unset
    @metrics path /metrics
    respond @metrics 403

    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1 # Mandatory for real-time /api/v1/stream SSE ticks
    }
}
```

### 5.2 Nginx — Dedicated SSE Location + Security Headers

```nginx
server {
    listen 443 ssl http2;
    server_name api.example.com;

    add_header Strict-Transport-Security "max-age=31536000; includeSubDomains" always;
    add_header X-Content-Type-Options "nosniff" always;

    # Dedicated SSE block: disable buffering & extend read timeout
    location = /api/v1/stream {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_buffering off;
        proxy_cache off;
        proxy_read_timeout 3600s;
    }

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 35s;
    }
}
```

---

## 6. Hosting Static OpenAPI 3.1 Docs on GitHub Pages (`github.io`)

Because `openapi/openapi.json` is design-first and CI-verified, you can publish a zero-cost static Scalar API portal on `https://<user>.github.io/usdtapi/` pointing at your live Fly.io or VPS backend:

1. Copy `openapi/openapi.json` into a `site/` artifact during CI (updating `servers[0].url` to your production HTTPS URL if desired).
2. Serve a minimal `site/index.html` loading the pinned `@scalar/api-reference@1.25.120` script against `./openapi.json`.
3. Deploy via GitHub Actions `actions/upload-pages-artifact` + `actions/deploy-pages` (requires **Settings → Pages → Source: GitHub Actions**).

---

## 7. SQLite WAL Backups, Restore & Secret Rotation

### 7.1 Safe Online Backup & Integrity Verification
Never copy a live SQLite WAL file with plain `cp` while writes are active. Always use SQLite's online backup API:

```bash
# Safe hot backup (consistent snapshot with zero downtime)
sqlite3 /var/lib/usdtapi/usdtapi.db ".backup '/var/backups/usdtapi-$(date -u +%Y%m%d-%H%M%S).db'"

# Verify backup integrity immediately
sqlite3 /var/backups/usdtapi-*.db "PRAGMA integrity_check;"
```

On **Fly.io**, Fly takes automatic daily volume snapshots (`fly volumes snapshots list <vol-id>`), and you can pull an on-demand consistent backup via `fly ssh console -C "sqlite3 /data/usdtapi.db '.backup /tmp/bk.db'"` + `fly sftp get /tmp/bk.db`.

### 7.2 Restore Procedure
1. Stop the running process cleanly (`systemctl stop usdtapi` or `fly machine stop`).
2. Remove stale `-wal` and `-shm` sidecar files alongside the target `.db`.
3. Copy the verified backup into place (`chown 10001:10001` or `StateDirectory` ownership).
4. Start the service and confirm `GET /health/ready` returns `200 OK` and `GET /api/v1/admin/config/audit` shows intact history.

### 7.3 Secret Rotation & HMAC-SHA256 Webhook Verification
- **Rotating `USDTAPI_ADMIN_API_KEY` / `USDTAPI_METRICS_TOKEN` / `USDTAPI_WEBHOOK_SECRET`:** Update the secret in `/etc/usdtapi/usdtapi.env` (or `fly secrets set`), restart the process, and verify via `POST /api/v1/alerts/{id}/test`.
- **Verifying Outbound `X-UsdtApi-Signature-256` on Your Webhook Receiver:**
  `usdtapi` computes `HMAC-SHA256(USDTAPI_WEBHOOK_SECRET, "{X-UsdtApi-Timestamp}.{raw_utf8_json_body}")` and rejects replay attacks when you check `abs(now - timestamp) <= 300`:

```python
# Python webhook receiver verification (constant-time)
import hashlib, hmac, time

def verify_usdtapi_webhook(secret: str, timestamp: str, raw_body: bytes, sig_header: str) -> bool:
    if abs(int(time.time()) - int(timestamp)) > 300:
        return False
    expected = "sha256=" + hmac.new(
        secret.encode("utf-8"),
        timestamp.encode("utf-8") + b"." + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, sig_header)
```

```javascript
// Node.js webhook receiver verification (constant-time)
import crypto from "node:crypto";

export function verifyUsdtApiWebhook(secret, timestamp, rawBodyBuffer, sigHeader) {
  if (Math.abs(Math.floor(Date.now() / 1000) - Number(timestamp)) > 300) return false;
  const expected = "sha256=" + crypto
    .createHmac("sha256", secret)
    .update(`${timestamp}.`)
    .update(rawBodyBuffer)
    .digest("hex");
  const a = Buffer.from(expected), b = Buffer.from(sigHeader || "");
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
```

---

## 8. Observability: Prometheus Scrape & Alerting Rules

```yaml
# prometheus.yml
scrape_configs:
  - job_name: usdtapi
    scrape_interval: 15s
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/secrets/usdtapi_metrics_token
    static_configs:
      - targets: ["127.0.0.1:8080"]
```

```yaml
# usdtapi-alerts.yml
groups:
  - name: usdtapi
    rules:
      - alert: UsdtApiQuorumLost
        expr: usdtapi_usdt_trusted_exchanges < 3
        for: 2m
        labels: { severity: critical }
        annotations:
          summary: "usdtapi USDT quorum degraded ({{ $value }} trusted exchanges)"

      - alert: UsdtApiSourceCircuitOpen
        expr: usdtapi_source_consecutive_failures >= 3
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "Upstream connector {{ $labels.source }} circuit breaker open"

      - alert: UsdtApiHighLatencyP99
        expr: histogram_quantile(0.99, sum by (le) (rate(usdtapi_http_request_duration_seconds_bucket[5m]))) > 0.25
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "usdtapi p99 HTTP latency exceeded 250ms"

      - alert: UsdtApiWebhookDeliveryFailures
        expr: increase(usdtapi_webhooks_failed_total[15m]) > 0
        labels: { severity: warning }
        annotations:
          summary: "Alert webhook deliveries failed in the last 15m"
```

---

## 9. Incident Response & Troubleshooting Playbook

| Symptom | Root Cause | Immediate Remediation |
|---|---|---|
| `403 ADMIN_API_DISABLED` on `/api/v1/admin/*` or `/alerts` | `USDTAPI_ADMIN_API_KEY` unset or `< 32` bytes (fail-closed by design) | Generate `openssl rand -hex 32`, set env var, restart service |
| `503 QUORUM_NOT_MET` on `GET /api/v1/usdt` | `< min_trusted` exchanges passed 10-stage quality pipeline | Inspect `GET /api/v1/admin/sources` & `GET /api/v1/usdt/excluded`; callers needing degraded reads can pass `?allow_degraded=true` |
| Multiple Iranian exchanges timing out from cloud ASN | Hosting datacenter IP throttled by specific exchange WAF | Configure `UPSTREAM_PROXY_URL` in process env or switch region (`fra`/`ams`), or temporarily disable failing connector via `PATCH /api/v1/admin/sources/{id}` |
| SSE `/api/v1/stream` buffers or drops after 60s | Reverse proxy buffering enabled or short `proxy_read_timeout` | Set `proxy_buffering off; proxy_read_timeout 3600s;` (Nginx) or `flush_interval -1` (Caddy) |
| Unexpected `429 RATE_LIMIT_EXCEEDED` behind proxy | Reverse proxy IP missing from `USDTAPI_TRUSTED_PROXIES` | Add proxy IP to `USDTAPI_TRUSTED_PROXIES` and ensure proxy sets `X-Forwarded-For` |

---

## 10. Future-Proofing & Scaling Roadmap

`usdtapi`'s clean separation between immutable snapshots, single-writer SQLite WAL, and domain-scoped `ETag` headers enables progressive scaling with zero breaking API changes:

1. **Zero-RPO Continuous Backups (Litestream):** Run [Litestream](https://litestream.io/) alongside `/data/usdtapi.db` to stream SQLite WAL frames continuously to S3 / Cloudflare R2 with sub-second RPO.
2. **Global Read Scaling via Edge CDN:** Public `/api/v1/usdt`, `/api/v1/assets`, and `/api/v1/markets/*` already emit `Cache-Control: public, max-age=15, stale-while-revalidate=60` and domain-scoped Weak `ETags` — Cloudflare / Fastly absorbs tens of thousands of RPS in front of a single `256 MB` origin.
3. **Multi-Region Read Replicas (LiteFS):** For sub-20ms global reads with local SQLite history queries, mount `/data` on Fly.io **LiteFS** (1 primary writer in `fra` + read replicas in edge regions).
4. **Native Edge Proxy Header Support:** Future minor releases can add opt-in `Fly-Client-IP` / `CF-Connecting-IP` extraction gated strictly on trusted proxy CIDRs.
