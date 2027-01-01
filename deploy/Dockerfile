# syntax=docker/dockerfile:1.7

# Full production StrataDB image with all cloud object-store adapters compiled in
# (AWS S3, S3-compatible / Cloudflare R2 / MinIO, Azure Blob Storage, Google Cloud Storage).
# Contains both `strata-node` and `strata-cli` on a minimal non-root distroless base.

FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock README.md ./
COPY crates ./crates
COPY proto ./proto
COPY scripts/code-quality ./scripts/code-quality
RUN cargo build --release --locked -p stratadb-server --bin strata-node --features all-clouds \
    && cargo build --release --locked -p stratadb-cli --bin strata-cli --features all-clouds \
    && mkdir -p /var/lib/strata/journal \
    && chown -R 65532:65532 /var/lib/strata

FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.title="StrataDB" \
      org.opencontainers.image.description="Horizontally scaling hierarchical-key document database on pluggable cloud object storage (all-clouds)" \
      org.opencontainers.image.source="https://github.com/bradwestness/stratadb" \
      org.opencontainers.image.url="https://stratadb.westness.cc" \
      org.opencontainers.image.licenses="MIT"

COPY --from=builder /src/target/release/strata-node /usr/local/bin/strata-node
COPY --from=builder /src/target/release/strata-cli /usr/local/bin/strata-cli
COPY --from=builder --chown=65532:65532 /var/lib/strata /var/lib/strata

EXPOSE 7000 8080 9090
USER nonroot:nonroot

HEALTHCHECK --interval=5s --timeout=2s --start-period=3s --retries=12 \
    CMD ["/usr/local/bin/strata-node", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/strata-node"]
