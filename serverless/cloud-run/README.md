# `usdtapi` on Google Cloud Run (0 LOC Adapter)

Runs the unmodified `8.0 MiB` `usdtapi` binary natively on **Google Cloud Run** (`gen2`), keeping full background polling, `/api/v1/stream` SSE (up to `3600s` per connection), and `/tmp/usdtapi.db` SQLite WAL with **zero adapter code**.

## Prerequisites

- Google Cloud CLI (`gcloud`) authenticated with a project (`gcloud config set project PROJECT_ID`)
- Cloud Run & Artifact Registry APIs enabled:
  ```bash
  gcloud services enable run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com
  ```

## Quick Deploy (Build & Deploy from Repository Root)

Run from the **repository root** (so the multi-stage Dockerfile can copy `Cargo.toml`, `Cargo.lock`, `src/`, and `openapi/`):

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export REGION="us-central1" # Free-tier eligible North America region (or europe-west1 for lower latency to Iran)
export IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/usdtapi/usdtapi:0.3.1"

# 1. Create an Artifact Registry repo (one-time)
gcloud artifacts repositories create usdtapi \
  --repository-format=docker \
  --location="${REGION}"

# 2. Build and push the pinned non-root image
docker build -f serverless/cloud-run/Dockerfile -t "${IMAGE}" .
docker push "${IMAGE}"

# 3. Deploy to Cloud Run
gcloud run deploy usdtapi \
  --image="${IMAGE}" \
  --region="${REGION}" \
  --platform=managed \
  --allow-unauthenticated \
  --execution-environment=gen2 \
  --cpu=1 \
  --memory=256Mi \
  --concurrency=80 \
  --timeout=3600 \
  --min-instances=0 \
  --max-instances=1 \
  --set-env-vars="^@^USDTAPI_DB_PATH=/tmp/usdtapi.db@USDTAPI_LOG_FORMAT=json@USDTAPI_TRUSTED_PROXIES=169.254.0.0/16,10.0.0.0/8,127.0.0.1/32,::1/128"
```

Alternatively, replace `PROJECT_ID` and `REGION` in [`service.yaml`](./service.yaml) and apply declaratively:

```bash
gcloud run services replace serverless/cloud-run/service.yaml --region="${REGION}"
```

### Passing Secrets via Secret Manager

Never embed keys in `service.yaml` or shell history. Store them in Google Secret Manager and mount them with `--set-secrets`:

```bash
printf '%s' "$(openssl rand -hex 32)" | gcloud secrets create usdtapi-admin-api-key --data-file=-
gcloud run services update usdtapi \
  --region="${REGION}" \
  --set-secrets="USDTAPI_ADMIN_API_KEY=usdtapi-admin-api-key:latest"
```

## Free-Tier Egress Tip (Cloudflare Free CDN `s-maxage=15`)

Google Cloud Run's always-free tier includes generous compute (`2M` requests, `180k` vCPU-seconds, `360k` GiB-seconds/month), **but only `1 GiB/month` of free North America network egress**.

To stay comfortably inside `1 GiB/month` under public traffic:

1. Put your custom domain in front of Cloud Run using **Cloudflare Free (proxied DNS)**.
2. Add a Cloudflare **Cache Rule** matching `/api/v1/usdt*`, `/api/v1/markets*`, and `/api/v1/assets` with **Eligible for cache** and **Edge TTL = 15s** (equivalent to `Cache-Control: public, s-maxage=15`).
3. Bypass cache for `/api/v1/stream` (SSE), `/api/v1/admin/*`, `/api/v1/alerts*`, and `/metrics`.

With a `15s` edge cache TTL, even thousands of requests per minute collapse into ~4 origin fetches per minute per Cloudflare PoP, keeping Cloud Run egress well below `1 GiB/month`.

## Operational Notes

- **Native `PORT` handling:** `usdtapi`'s `EnvConfig` automatically binds `0.0.0.0:$PORT` whenever `USDTAPI_BIND_ADDR` is unset, matching Cloud Run's port contract out of the box.
- **Iranian Exchange Geo-Blocking (`UPSTREAM_PROXY_URL`):** If Iranian exchanges throttle GCP IP ranges in your region, bind `UPSTREAM_PROXY_URL` from Secret Manager to route upstream polls through an HTTP/HTTPS proxy.
- **Trusted Proxy CIDRs (`USDTAPI_TRUSTED_PROXIES`):** `service.yaml` configures `169.254.0.0/16,10.0.0.0/8,127.0.0.1/32,::1/128` so Cloud Run / GFE proxy peers preserve real client IPs for per-IP rate limiting and auth lockout.
- **CPU Allocation (`cpu-throttling: "false"`):** `service.yaml` uses instance-based billing while warm so background polling stays alive between requests, while `minScale: "0"` still scales to zero when idle.
- **Ephemeral `/tmp` SQLite:** `/tmp/usdtapi.db` is stored in-memory (`tmpfs` in gen2) and resets on scale-to-zero cold starts. For durable multi-day SQLite history, deploy on a persistent host (Fly.io volume / VPS).
