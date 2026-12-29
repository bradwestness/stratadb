# syntax=docker/dockerfile:1.7

FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock README.md ./
COPY crates ./crates
COPY proto ./proto
COPY scripts/code-quality ./scripts/code-quality
RUN cargo build --release --locked --bin strata-node --features stratadb-cloud/all-clouds \
    && cargo build --release --locked --bin strata-cli

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/strata-node /usr/local/bin/strata-node
COPY --from=builder /src/target/release/strata-cli /usr/local/bin/strata-cli
EXPOSE 7000 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/strata-node"]
