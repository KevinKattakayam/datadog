# ── Build stage ──────────────────────────────────────────────
FROM rust:1.95.0-bookworm AS builder

# Install build dependencies for rdkafka (librdkafka)
RUN apt-get update && apt-get install -y \
    cmake \
    build-essential \
    libssl-dev \
    pkg-config \
    libcurl4-openssl-dev \
    libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN CARGO_BUILD_JOBS=1 cargo build --locked --release

# ── Runtime stage ────────────────────────────────────────────
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    curl \
    libssl3 \
    libsasl2-2 \
    libpcre2-8-0 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/processor /usr/local/bin/processor

EXPOSE 9091

# Same UID the Helm chart enforces (securityContext.runAsUser).
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/processor"]
