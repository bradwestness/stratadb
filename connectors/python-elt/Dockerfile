# syntax=docker/dockerfile:1.7

# Airbyte Protocol custom Docker source connector for StrataDB.
# Built from the repository root context:
#   docker build -f connectors/python-elt/Dockerfile -t airbyte-source-stratadb:local .

FROM python:3.12-slim AS builder

WORKDIR /build
COPY sdks/python ./sdks/python
COPY connectors/python-elt ./connectors/python-elt

RUN pip install --no-cache-dir setuptools==75.8.2 wheel==0.45.1 \
    && pip wheel --no-cache-dir --no-deps --no-build-isolation --wheel-dir /wheels \
      ./sdks/python \
      ./connectors/python-elt

FROM python:3.12-slim

ARG STRATA_VERSION=1.0.0-rc.1

LABEL io.airbyte.name="bradwestness/source-stratadb" \
      io.airbyte.version="${STRATA_VERSION}" \
      org.opencontainers.image.title="StrataDB Airbyte Source Connector" \
      org.opencontainers.image.description="Airbyte Protocol stdio source connector for StrataDB with gap-free Snapshot + Subscribe incremental syncs" \
      org.opencontainers.image.source="https://github.com/bradwestness/stratadb" \
      org.opencontainers.image.url="https://stratadb.westness.cc" \
      org.opencontainers.image.licenses="MIT"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AIRBYTE_ENTRYPOINT="stratadb-airbyte"

WORKDIR /app

COPY --from=builder /wheels /tmp/wheels

RUN pip install --no-cache-dir --no-deps /tmp/wheels/*.whl \
    && rm -rf /tmp/wheels \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin airbyte

USER 10001:10001

ENTRYPOINT ["stratadb-airbyte"]
