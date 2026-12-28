# syntax=docker/dockerfile:1.7

FROM rust:1.88-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY proto ./proto
RUN cargo build --release --locked --bin strata-node --features strata-cloud/all-clouds \
    && cargo build --release --locked --bin strata

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/strata-node /usr/local/bin/strata-node
COPY --from=builder /src/target/release/strata /usr/local/bin/strata
EXPOSE 7000 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/strata-node"]
