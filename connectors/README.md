# StrataDB Connectors

Third-party ecosystem connector plugins built on StrataDB's official SDKs and Connect/HTTP-JSON API:

| Connector | Runtime | Direction | Distribution | Capabilities |
| :--- | :--- | :--- | :--- | :--- |
| [**Redpanda Connect**](redpanda-connect/) | Go (`benthos/v4`) | Source & Sink | `ghcr.io/bradwestness/stratadb-connect` + GitHub Release static binaries (`linux`/`darwin`, `amd64`/`arm64`) | Multi-partition `Snapshot -> Subscribe` CDC with durable checkpoints, `latest` single-anchor mode, Bloblang tuple keys, atomic `Batch`/`Put`/`Delete` |
| [**Kafka Connect**](kafka-connect/) | JVM (Java 21+) | Source & Sink | Confluent Hub / Strimzi plugin ZIP on GitHub Releases + `cc.westness:stratadb-kafka-connect` on GitHub Packages | `StrataSourceConnector` (partition-balanced `tasks.max`, gap-free `Snapshot -> Subscribe`, Kafka offsets + durable StrataDB checkpoints) and `StrataSinkConnector` (JSON/`Struct`/binary keys, tombstones, pre-SMT idempotency keys, chunked atomic `Batch`) |
| [**Python ELT (`dlt` & Airbyte)**](python-elt/) | Python 3.10+ | Source | `pip install stratadb-elt` (PyPI) + Airbyte custom Docker image `ghcr.io/bradwestness/airbyte-source-stratadb` | `dlt` incremental `@dlt.source`/`@dlt.resource` + full Airbyte Protocol stdio CLI (`stratadb-airbyte spec/check/discover/read`) supporting `FULL_REFRESH` and gap-free `INCREMENTAL` syncs |

## Quick Install

- **Redpanda Connect (container):**
  ```bash
  docker run --rm -v ./pipeline.yaml:/pipeline.yaml:ro \
    ghcr.io/bradwestness/stratadb-connect:1.0.0-rc.1 run /pipeline.yaml
  ```
- **Kafka Connect (Confluent Hub / Strimzi):** Download `stratadb-kafka-connect-<version>.zip` from [GitHub Releases](https://github.com/bradwestness/stratadb/releases) (structured with `manifest.json`, `lib/`, `doc/`, `etc/`) and unpack into Kafka Connect's `plugin.path` (or reference directly in Strimzi `KafkaConnect` `spec.build.plugins`).
- **Airbyte (Custom Docker Connector):** In Airbyte UI, select **Settings → Sources → + New connector → Add a new Docker connector** and point to `ghcr.io/bradwestness/airbyte-source-stratadb:1.0.0-rc.1`.
- **`dlt` (PyPI):**
  ```bash
  pip install "stratadb-elt[dlt]"
  ```
