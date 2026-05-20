# syntax=docker/dockerfile:1.6
#
# Multi-stage build for the Shasta Cloud telemetry stream service.
#
# confluent-kafka-go/v2 vendors a matching librdkafka (pinned to the
# module's exact version) and statically links it via cgo. We rely on
# that bundled copy rather than the OS package, because Debian's
# librdkafka1 lags behind the version the Go module requires
# (>= 2.6.1) — using the bundled copy avoids a "version mismatch"
# build error and keeps the runtime image free of extra apt deps.
#
# Build from this directory:
#   docker build -t telemetry-stream-pipeline .

# ---- build stage --------------------------------------------------
FROM golang:1.25-bookworm AS build

ENV CGO_ENABLED=1 \
    GOFLAGS=-mod=readonly

# gcc + musl/zstd headers are needed because confluent-kafka-go's
# bundled librdkafka still cgo-compiles a small shim during the Go
# build. ca-certificates is required at runtime for TLS to brokers.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        gcc \
        libc6-dev \
        libsasl2-dev \
        libzstd-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Cache module downloads.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

# Copy the rest of the source.
COPY . .

# Build the streaming binary. No -tags dynamic: link against the
# librdkafka bundled inside confluent-kafka-go.
RUN --mount=type=cache,target=/go/pkg/mod \
    go build -trimpath \
        -o /out/stream ./cmd/stream

# ---- runtime stage ------------------------------------------------
FROM debian:bookworm-slim AS runtime

# librdkafka is statically linked; runtime only needs CA certs (TLS),
# tini (signal forwarding), and the SASL/zstd shared libs the bundled
# library still dlopens lazily.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        tini \
        libsasl2-2 \
        libzstd1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 1000 stream \
    && useradd  --system --uid 1000 --gid stream --home-dir /app stream

WORKDIR /app
COPY --from=build /out/stream /app/stream
COPY --from=build /src/migrations /app/migrations

USER stream:stream

# tini reaps zombies and forwards SIGTERM cleanly to the Go binary.
ENTRYPOINT ["/usr/bin/tini", "--", "/app/stream"]
