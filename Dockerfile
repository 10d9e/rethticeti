# syntax=docker/dockerfile:1.7
# Image with the node, the testnet generator and what the containers of compose.yaml need.

FROM rust:1.96-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends clang libclang-dev m4 pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# The image already has the toolchain, so rust-toolchain.toml is not needed (see .dockerignore).
COPY Cargo.toml Cargo.lock ./
COPY crates crates
# Dependencies are kept in cache mounts, so changes to this repository only rebuild its own crates.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p rethticeti-node \
    && cp target/release/rethticeti target/release/rethticeti-testnet /usr/local/bin/

FROM debian:bookworm-slim
# curl is for health checks, iproute2 for simulating network latency.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl iproute2 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/rethticeti /usr/local/bin/rethticeti-testnet /usr/local/bin/
COPY docker/run-node.sh docker/healthcheck.sh /usr/local/bin/
EXPOSE 8545 30303
ENTRYPOINT ["rethticeti"]
