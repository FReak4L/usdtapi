# `usdtapi` on Vercel Rust (Fluid Compute + Axum 0.8)

Standalone Vercel Rust adapter (`usdtapi-vercel`) built on the official [`vercel_runtime`](https://crates.io/crates/vercel_runtime) (`2.4.1`, `axum` feature) and **Fluid Compute** (`fluid: true`).

## Architecture Highlights

- **Fluid Compute instance reuse:** Bootstraps `AppState` once per warm Fluid Compute instance, serving concurrent requests in-memory without re-initializing SQLite or HTTP connection pools.
- **No `127.0.0.1` rate-limit collapse:** Extracts the real caller IP from `x-vercel-forwarded-for` (falling back to `x-real-ip` and `x-forwarded-for`), adds loopback (`127.0.0.1` / `::1`) to `trusted_proxies`, and injects `ConnectInfo<SocketAddr>` before `usdtapi`'s router executes.
- **Lazy singleflight refresh:** Skips background polling loops; `/health/live` never polls, and non-health requests refresh lazily via `MarketPoller::poll_due(false)` under a singleflight mutex only when the in-memory snapshot is empty or older than `USDTAPI_SERVERLESS_REFRESH_SEC` (`15..=600`, default `30`).
- **Read-only filesystem safe:** Defaults `USDTAPI_DB_PATH` to `/tmp/usdtapi.db` and `USDTAPI_LOG_FORMAT` to `json` when unset.

## Quick Deploy

Because `serverless/vercel/Cargo.toml` depends on the root `usdtapi` library crate (`path = "../.."`), deploy via **Git monorepo integration** (recommended) with Vercel's **Root Directory** set to `serverless/vercel`, **"Include files outside the root directory in the Build Step"** enabled, and build environment variable **`AWS_LC_SYS_CMAKE_BUILDER=0`** set in Vercel Project Settings (so `aws-lc-sys` compiles cleanly without requiring CMake):

```bash
# 1. Install and authenticate the Vercel CLI
npm i -g vercel
vercel login

# 2. Link the project (set Root Directory to: serverless/vercel)
vercel link

# 3. Configure build & optional runtime environment variables (never commit .env files)
vercel env add AWS_LC_SYS_CMAKE_BUILDER production         # set value: 0
vercel env add USDTAPI_SERVERLESS_REFRESH_SEC production   # e.g. 30
# vercel env add UPSTREAM_PROXY_URL production             # optional HTTP/HTTPS proxy
# vercel env add USDTAPI_ADMIN_API_KEY production          # optional >=32-byte Bearer token

# 4. Deploy to production
vercel deploy --prod
```

## Plan & Operational Notes

- **Vercel Hobby Plan (`$0` hard cap, non-commercial ToS):** Vercel Hobby provides a hard `$0` spending ceiling with Fluid Compute enabled (`maxDuration: 300`), making it safe from surprise bills, **but Hobby is strictly limited to personal / non-commercial use under Vercel's Terms of Service**. Commercial deployments require a Vercel Pro plan.
- **Iranian Exchange Geo-Blocking (`UPSTREAM_PROXY_URL`):** Vercel Functions run on AWS-backed regions where several Iranian exchanges throttle or geo-block cloud egress IPs. If quorum drops, configure an outbound HTTP/HTTPS proxy via `UPSTREAM_PROXY_URL` in Vercel Environment Variables.
- **Ephemeral `/tmp` Storage & SSE (`maxDuration: 300`):** `/tmp/usdtapi.db` is ephemeral per instance, and Fluid Compute caps individual SSE (`/api/v1/stream`) connections at `maxDuration` (`300s`). For persistent intraday SQLite history or multi-hour SSE streams, prefer **Google Cloud Run** or a persistent container.

## Environment Variables

| Variable | Default | Notes |
| --- | --- | --- |
| `AWS_LC_SYS_CMAKE_BUILDER` | `0` (Build ENV) | Set to `0` in Vercel Project Settings so `aws-lc-sys` builds without CMake. |
| `USDTAPI_DB_PATH` | `/tmp/usdtapi.db` | Ephemeral per-instance SQLite path. |
| `USDTAPI_SERVERLESS_REFRESH_SEC` | `30` | Lazy snapshot refresh TTL in seconds (clamped `15..=600`). |
| `UPSTREAM_PROXY_URL` | *(unset)* | Optional outbound HTTP/HTTPS proxy (`http://...`, `https://...`) for upstream exchange connectors. |
| `USDTAPI_ADMIN_API_KEY` | *(unset)* | `>=32` bytes for `/api/v1/admin/*` and `/api/v1/alerts`; fail-closed `403` when unset. |
| `USDTAPI_METRICS_TOKEN` | *(unset)* | Optional `>=32`-byte Bearer token for `/metrics`. |
| `USDTAPI_LOG_FORMAT` | `json` | Structured JSON logs (`json` or `text`). |

## Local Verification

```bash
cd serverless/vercel
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo deny check
```
