# Reproducible build/test environment (RULES.md NFR-Portability).
# docker build -t domain07-impl . && docker run --rm domain07-impl
FROM rust:1.85-slim

WORKDIR /workspace
COPY Cargo.toml Cargo.lock* ./
COPY raft-core ./raft-core
COPY log-broker ./log-broker

# Gate chain mirrors CI: test -> clippy (-D warnings) -> fmt check
RUN cargo test --workspace --locked 2>/dev/null || cargo test --workspace \
 && rustup component add clippy rustfmt \
 && cargo clippy --workspace --all-targets -- -D warnings \
 && cargo fmt --all -- --check
