# syntax=docker/dockerfile:1.7
# Multi-stage digest-pinned non-root Cloud Run build for the unmodified `usdtapi` binary (0 LOC adapter).
# Build from the repository root:
#   docker build -f serverless/cloud-run/Dockerfile -t usdtapi-cloud-run .

FROM rust:1.89-slim-bookworm@sha256:d7fc7de78bb8c1469933aeecbf801314d30d7d6e9f0578bba4cfa285bfa37fe6 AS builder
WORKDIR /build

# Pure cc/gcc build of non-FIPS aws-lc-sys without requiring CMake or Clang
ENV AWS_LC_SYS_CMAKE_BUILDER=0 \
    CARGO_BUILD_JOBS=2

COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY src ./src
COPY openapi ./openapi

RUN cargo build --release --locked --bin usdtapi

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 usdtapi \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin usdtapi

COPY --from=builder /build/target/release/usdtapi /usr/local/bin/usdtapi

USER 10001:10001
WORKDIR /tmp

# Leave USDTAPI_BIND_ADDR unset so `EnvConfig` binds `0.0.0.0:$PORT` natively on Cloud Run.
ENV PORT=8080 \
    USDTAPI_DB_PATH=/tmp/usdtapi.db \
    USDTAPI_LOG_FORMAT=json \
    RUST_LOG=usdtapi=info,tower_http=info

EXPOSE 8080
STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/usdtapi"]
