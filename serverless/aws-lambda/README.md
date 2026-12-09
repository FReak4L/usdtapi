# `usdtapi` on AWS Lambda (`arm64` / `provided.al2023`)

Standalone AWS Lambda adapter for [`usdtapi`](../../README.md) supporting **Lambda Function URLs (`RESPONSE_STREAM`)**, **API Gateway HTTP/REST APIs**, and **Application Load Balancers (ALB)**.

## Serverless Highlights

- **Zero shared-bucket rate-limit bug:** Extracts the AWS-verified caller IP from Lambda `RequestContext` (`ApiGatewayV2` / Function URLs and `ApiGatewayV1`) into Axum's `ConnectInfo<SocketAddr>` before `usdtapi`'s router runs, isolating per-IP rate limiting and auth lockouts.
- **Lazy on-demand snapshot refresh:** No idle background polling loop. Warm hits serve directly from RAM (`< 2 ms`); cold starts or snapshots older than `USDTAPI_SERVERLESS_REFRESH_SEC` (`15..=600`, default `30`) refresh lazily through `MarketPoller::poll_due(false)` with singleflight deduplication.
- **Read-only filesystem safe:** Automatically defaults `USDTAPI_DB_PATH` to `/tmp/usdtapi.db` when unset.

## Prerequisites

- Rust `1.89+` and [`cargo-lambda`](https://www.cargo-lambda.info/)
- AWS CLI configured with credentials (`aws configure`)
- Optional: AWS SAM CLI (`sam`) for Infrastructure-as-Code deployment

## Quick Deploy with `cargo-lambda`

Run from `serverless/aws-lambda/`:

```bash
# 1. Cross-compile a lean arm64 (Graviton2) bootstrap binary
cargo lambda build --release --arm64

# 2. Deploy with a public streaming Function URL
cargo lambda deploy usdtapi-lambda \
  --enable-function-url \
  --env-var USDTAPI_DB_PATH=/tmp/usdtapi.db \
  --env-var USDTAPI_LOG_FORMAT=json \
  --env-var USDTAPI_SERVERLESS_REFRESH_SEC=30
```

## Deploy with AWS SAM (`template.yaml`)

> Run native `sam build` (without `--use-container`) so Cargo can resolve the sibling `../../` root crate path cleanly via `cargo-lambda`.

```bash
cd serverless/aws-lambda
sam build
sam deploy --guided
```

Optional SAM parameters (for production secrets, prefer AWS Secrets Manager dynamic references such as `{{resolve:secretsmanager:usdtapi/admin-key:SecretString}}` rather than plaintext parameters):
- `RefreshIntervalSec`: `15..=600` (default `30`)
- `UpstreamProxyUrl`: optional HTTP/HTTPS proxy URL (`http://...` or `https://...`)
- `AdminApiKey`: optional `>=32`-byte Bearer token (empty = fail-closed `403` on admin/alert routes)
- `EnableWarmer`: `'true'` to attach a 5-minute EventBridge `/health/live` warmer rule

## Environment Variables

| Variable | Default | Notes |
| --- | --- | --- |
| `USDTAPI_DB_PATH` | `/tmp/usdtapi.db` | Ephemeral per-sandbox SQLite path (mount EFS for persistence). |
| `USDTAPI_SERVERLESS_REFRESH_SEC` | `30` | On-demand refresh TTL in seconds (clamped to `15..=600`). |
| `UPSTREAM_PROXY_URL` | *(unset)* | Optional upstream HTTP/HTTPS proxy (`http://...`, `https://...`). |
| `USDTAPI_ADMIN_API_KEY` | *(unset)* | `>=32` bytes for `/api/v1/admin/*` and `/api/v1/alerts`; fail-closed if unset. |
| `USDTAPI_LOG_FORMAT` | `json` (in SAM) | `json` (recommended for CloudWatch) or `text`. |

## Operational Notes

- **Iranian Exchange Geo-Blocking (`UPSTREAM_PROXY_URL`):** Several Iranian exchange APIs rate-limit or geo-block AWS IP ranges outside Iran. If upstream polls fail or lose quorum from your AWS region, configure an HTTP/HTTPS proxy via `UPSTREAM_PROXY_URL` (for example in `me-south-1` or an Iran-reachable egress).
- **SSE (`/api/v1/stream`) Cost & Timeout Warning:** Function URLs with `RESPONSE_STREAM` support streaming responses, but AWS Lambda bills for the entire duration a connection remains open (GB-seconds) and terminates invocations at `Timeout` (`30s` in `template.yaml`, hard AWS limit `15 min`). For long-lived SSE subscribers, prefer short-interval REST polling (`/api/v1/usdt` with `ETag` / `304`) or deploy `usdtapi` on Cloud Run / a persistent container.

## Local Verification

```bash
cd serverless/aws-lambda
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo deny check
```
