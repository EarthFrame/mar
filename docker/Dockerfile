# syntax=docker/dockerfile:1.4
# Unified multi-stage, multi-platform Dockerfile for mar (Rust engine)
# Targets: linux/amd64, linux/arm64
#
# Supports two targets:
#   1. "source" (default): builds mar binary from source inside container
#   2. "prebuilt" (CI/CD): packages pre-compiled static binary from dist/

ARG RUST_VERSION=1.85-alpine
ARG BASE_IMAGE=debian:bookworm-slim

# =============================================================================
# Stage 1: Build mar binary from source using cargo + musl
# =============================================================================
FROM --platform=$TARGETPLATFORM rust:${RUST_VERSION} AS builder

RUN apk add --no-cache musl-dev gcc make g++

WORKDIR /workspace

# Copy workspace configuration and Rust source code
COPY Cargo.toml Cargo.lock* ./
COPY rust/ ./rust/
COPY python/ ./python/

ARG TARGETPLATFORM
ARG TARGETARCH

# Set linker environment variables so cargo can find the native gcc on Alpine
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=gcc
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=gcc

# Build static binary targeting musl for the target architecture
RUN ARCH="${TARGETARCH}"; \
    if [ -z "$ARCH" ]; then \
        case "$(uname -m)" in \
            x86_64) ARCH="amd64" ;; \
            aarch64|arm64) ARCH="arm64" ;; \
            *) echo "Unsupported uname arch: $(uname -m)" && exit 1 ;; \
        esac; \
    fi; \
    case "${ARCH}" in \
        "amd64") \
            RUST_TARGET="x86_64-unknown-linux-musl" ;; \
        "arm64") \
            RUST_TARGET="aarch64-unknown-linux-musl" ;; \
        *) \
            echo "Unsupported target architecture: ${ARCH}" && exit 1 ;; \
    esac && \
    rustup target add "${RUST_TARGET}" || true && \
    (cargo build --release --target "${RUST_TARGET}" --manifest-path rust/Cargo.toml --bin mar || \
     cargo build --release --manifest-path rust/Cargo.toml --bin mar) && \
    (cp "target/${RUST_TARGET}/release/mar" /mar 2>/dev/null || cp "target/release/mar" /mar) && \
    chmod +x /mar

# =============================================================================
# Common runtime base: Debian-based runtime with procps (for Nextflow/task runners)
# =============================================================================
FROM --platform=$TARGETPLATFORM ${BASE_IMAGE} AS runner-base

ARG VERSION=0.3.1

LABEL org.opencontainers.image.title="mar" \
      org.opencontainers.image.description="Universal Data Container and high-performance archival utility" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.ref.name="earthframe/mar" \
      org.opencontainers.image.source="https://github.com/earthframe/mar" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN apt-get update && \
    apt-get install -y --no-install-recommends procps ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /data

ENTRYPOINT []
CMD ["mar", "--help"]

# =============================================================================
# Target: source (default target for local development builds)
# =============================================================================
FROM runner-base AS source
COPY --from=builder /mar /usr/local/bin/mar

# =============================================================================
# Target: prebuilt (used in CI/CD with pre-compiled static binaries in dist/)
# =============================================================================
FROM runner-base AS prebuilt
ARG TARGETARCH
COPY dist/ /tmp/dist/
RUN if [ -f "/tmp/dist/mar-linux-${TARGETARCH}" ]; then \
        cp "/tmp/dist/mar-linux-${TARGETARCH}" /usr/local/bin/mar; \
    elif [ "${TARGETARCH}" = "amd64" ] && [ -f "/tmp/dist/mar-linux-x86_64" ]; then \
        cp "/tmp/dist/mar-linux-x86_64" /usr/local/bin/mar; \
    elif [ "${TARGETARCH}" = "arm64" ] && [ -f "/tmp/dist/mar-linux-arm64" ]; then \
        cp "/tmp/dist/mar-linux-arm64" /usr/local/bin/mar; \
    elif [ -f "/tmp/dist/mar-${TARGETARCH}" ]; then \
        cp "/tmp/dist/mar-${TARGETARCH}" /usr/local/bin/mar; \
    else \
        echo "ERROR: Prebuilt mar binary not found for ${TARGETARCH} in dist/" && exit 1; \
    fi && \
    rm -rf /tmp/dist && \
    chmod +x /usr/local/bin/mar

# Default final stage
FROM source
