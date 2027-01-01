# syntax=docker/dockerfile:1.7

# Redpanda Connect (Benthos v4) custom distribution with native StrataDB input & output plugins.
# Built from the repository root context:
#   docker build -f connectors/redpanda-connect/Dockerfile -t stratadb-connect:local .

FROM golang:1-bookworm AS builder

WORKDIR /src
COPY sdks/go ./sdks/go
COPY connectors/redpanda-connect ./connectors/redpanda-connect

WORKDIR /src/connectors/redpanda-connect
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=auto

RUN go build -trimpath -ldflags="-s -w" -o /out/stratadb-connect ./cmd/stratadb-connect

FROM gcr.io/distroless/static-debian12:nonroot

LABEL org.opencontainers.image.title="StrataDB Redpanda Connect" \
      org.opencontainers.image.description="Redpanda Connect (Benthos v4) binary bundled with native StrataDB CDC input and batched output plugins" \
      org.opencontainers.image.source="https://github.com/bradwestness/stratadb" \
      org.opencontainers.image.url="https://stratadb.westness.cc" \
      org.opencontainers.image.licenses="MIT"

COPY --from=builder /out/stratadb-connect /usr/local/bin/stratadb-connect

USER nonroot:nonroot

ENTRYPOINT ["/usr/local/bin/stratadb-connect"]
