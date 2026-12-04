# syntax=docker/dockerfile:1
#
# Static musl build in one image: `cachette` and nothing else in the final layer.
#
#   docker build -t cachette .
#   docker run -d --stop-timeout 60 -p 8080:8080 -v cachette-data:/data \
#     -v "$PWD/tokens.toml:/etc/cachette/tokens.toml:ro" \
#     -e CACHETTE_TOKENS=/etc/cachette/tokens.toml cachette
#
# `--stop-timeout` matters: on SIGTERM the server drains in-flight requests for up to 30 s, and
# Docker's default of 10 s would SIGKILL it first.

ARG SOURCE=build

FROM rust:1-alpine AS build
# A C compiler for the bundled SQLite, ring and mimalloc, all built against musl.
RUN apk add --no-cache build-base
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p cachette-cli \
    && cp target/release/cachette /cachette \
    # Scratch has no shell: the data directory is made here.
    && mkdir /data

# Packages prebuilt static musl binaries (compiled natively in CI) without QEMU emulation.
FROM --platform=$BUILDPLATFORM alpine:3 AS prebuilt
ARG TARGETPLATFORM
COPY dist/${TARGETPLATFORM}/cachette /cachette
RUN mkdir /data

FROM ${SOURCE} AS artifact

FROM scratch
LABEL org.opencontainers.image.title="cachette" \
      org.opencontainers.image.description="Multi-protocol build and action cache with strict trust domains" \
      org.opencontainers.image.source="https://github.com/mediavee/cachette" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

# Numeric: scratch has no /etc/passwd. A fresh named volume copies this ownership.
COPY --from=artifact --chown=65532:65532 /data /data
COPY --from=artifact --chmod=0555 /cachette /cachette
USER 65532:65532

# Loopback by default, which no published port can reach.
ENV CACHETTE_LISTEN=0.0.0.0:8080 \
    CACHETTE_DATA_DIR=/data
VOLUME /data
EXPOSE 8080

# Exec form: cachette is PID 1 and receives SIGTERM itself.
ENTRYPOINT ["/cachette"]
CMD ["serve"]
