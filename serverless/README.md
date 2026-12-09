# `usdtapi` Serverless Deployment Targets

Three isolated, zero-bloat serverless targets built on the unmodified `usdtapi` core crate (the root `Cargo.toml` and `Cargo.lock` remain completely untouched):

| Target | Adapter LOC | Free Tier | SSE (`/api/v1/stream`) | Cold Start | `UPSTREAM_PROXY_URL` |
| --- | --- | --- | --- | --- | --- |
| [**Google Cloud Run**](./cloud-run/) | **0 LOC** (stock `7.9 MiB` binary) | Always-free (`2M` req, `180k` vCPU-s, `360k` GiB-s, **`1 GiB` NA egress/mo** — pair with Cloudflare Free `s-maxage=15`) | Full native SSE (`timeoutSeconds: 3600`, up to 60 min) | `~150–400 ms` | Full HTTP/HTTPS/SOCKS5 |
| [**AWS Lambda**](./aws-lambda/) | Isolated Rust adapter (`lambda_http`, `arm64`) | Always-free (`1M` req + `400k` GB-s/mo; Function URLs free) | Streaming via Function URL `RESPONSE_STREAM` (billed for open duration; capped by timeout) | `~40–120 ms` | Full HTTP/HTTPS/SOCKS5 |
| [**Vercel Rust**](./vercel/) | Isolated Rust adapter (`vercel_runtime 2.4.1` + Fluid Compute) | Hobby hard **`$0` cap** (**non-commercial ToS only**; commercial requires Pro) | Supported via Fluid Compute (`maxDuration: 300`, up to 5 min) | `~80–250 ms` | Full HTTP/HTTPS/SOCKS5 |

## Which Target Should You Pick?

- **Google Cloud Run (`serverless/cloud-run/`):** Best default for production APIs that need **long-lived SSE (`/api/v1/stream`)**, continuous background polling while warm, and zero adapter maintenance. Add Cloudflare Free CDN (`s-maxage=15`) to stay inside the `1 GiB/mo` egress free tier.
- **AWS Lambda (`serverless/aws-lambda/`):** Best for bursty REST/JSON traffic inside an existing AWS account with minimal cold-start latency (`arm64` Graviton2) and lazy singleflight snapshot refresh.
- **Vercel Rust (`serverless/vercel/`):** Best for personal/non-commercial projects wanting one-command `vercel deploy --prod` with Fluid Compute instance reuse and a hard `$0` Hobby bill ceiling.

## Why Cloudflare Workers (`workers-rs`) Is Intentionally Excluded

Direct monolithic polling of Iranian exchanges on **Cloudflare Workers** is deliberately **not** shipped here for four hard technical reasons:

1. **ArvanCloud / Cloudflare Egress Blocking:** Many Iranian exchanges sit behind ArvanCloud or regional WAFs that drop, tarpit, or challenge Cloudflare Workers egress IPs (`error 1000`/WAF blocks).
2. **No `UPSTREAM_PROXY_URL` Support:** Workers' `fetch()` runtime cannot dial arbitrary HTTP `CONNECT` or SOCKS5 proxies (`UPSTREAM_PROXY_URL`), leaving no workaround when an exchange blocks Workers egress.
3. **`10 ms` Free-Plan CPU Budget:** Aggregating, parsing, and scoring up to 14 upstream market feeds (including HTML scraping) on cold misses risks exceeding the Cloudflare Workers Free plan's `10 ms` CPU time ceiling per invocation.
4. **No Embedded `rusqlite`:** `usdtapi`'s storage layer uses bundled C SQLite (`rusqlite`), which does not compile to `wasm32-unknown-unknown`.

**WASM-Ready Core (`--no-default-features`):** Even without a monolithic Workers target, `usdtapi` compiles cleanly with `--no-default-features` (disabling `server`, `tokio`, `reqwest`, and `rusqlite`), keeping the pure-Rust domain models, V1–V10 consensus quality engine, Jalali calendar, and currency converter **WASM-ready** for a future **hybrid edge architecture** (e.g., a thin read-only Cloudflare Worker serving cached snapshots published from a Cloud Run or VPS origin).
