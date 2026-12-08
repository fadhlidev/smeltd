# Single-binary multi-stage build:
#   1. Export Smeltd Studio as a static SPA (`frontend/out/`).
#   2. Embed `frontend/out/` into the Rust `smeltd` binary (`--features embed-ui`).
#   3. Ship a slim non-root runtime image with zero Node.js runtime.

FROM docker.io/oven/bun:1-alpine AS ui-builder
WORKDIR /frontend
COPY frontend/package.json frontend/bun.lock ./
RUN bun install --frozen-lockfile
COPY frontend ./
RUN bun run build

FROM docker.io/library/rust:1-slim-bookworm AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev cmake g++ \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app/backend
ENV RUSTUP_TOOLCHAIN=stable
ARG LTO=thin
ARG CODEGEN_UNITS=16
ENV CARGO_PROFILE_RELEASE_LTO=$LTO \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=$CODEGEN_UNITS
COPY backend/Cargo.toml backend/Cargo.lock backend/rust-toolchain.toml ./
COPY backend/crates ./crates
COPY --from=ui-builder /frontend/out /app/frontend/out
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/backend/target \
    cargo build --release --locked --bin smeltd --features embed-ui \
    && cp target/release/smeltd /usr/local/bin/smeltd

FROM docker.io/library/debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git \
    && rm -rf /var/lib/apt/lists/* \
    && git config --system --add safe.directory '*' \
    && useradd --system --uid 10001 --home /work smeltd \
    && mkdir -p /work && chown smeltd /work
COPY --from=builder /usr/local/bin/smeltd /usr/local/bin/smeltd
USER smeltd
WORKDIR /work
ENV SMELTD_BIND=0.0.0.0:8080 \
    SMELTD_LOG_FORMAT=json \
    SMELTD_LOG=info
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["smeltd"]
CMD ["serve"]
