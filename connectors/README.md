# StrataDB Connectors

Third-party ecosystem connector plugins built on StrataDB's official SDKs and Connect/HTTP-JSON API:

| Connector | Runtime | Direction | Built On | Capabilities |
| :--- | :--- | :--- | :--- | :--- |
| [**Redpanda Connect**](redpanda-connect/) | Go (`benthos/v4`) | Source & Sink | `sdks/go` | Multi-partition `Snapshot -> Subscribe` CDC with durable checkpoints, `latest` single-anchor mode, Bloblang tuple keys, atomic `Batch`/`Put`/`Delete`, standalone `stratadb-connect` binary |
| [**Kafka Connect**](kafka-connect/) | JVM (Java 21+) | Source & Sink | `sdks/jvm` | `StrataSourceConnector` (partition-balanced `tasks.max`, gap-free `Snapshot -> Subscribe`, Kafka offsets + durable StrataDB checkpoints) and `StrataSinkConnector` (JSON/`Struct`/binary keys, tombstones, pre-SMT idempotency keys, chunked atomic `Batch`) |
| [**Python ELT (`dlt` & Airbyte)**](python-elt/) | Python 3.10+ | Source | `sdks/python` | `dlt` incremental `@dlt.source`/`@dlt.resource` + full Airbyte Protocol stdio CLI (`stratadb-airbyte spec/check/discover/read`) supporting `FULL_REFRESH` and gap-free `INCREMENTAL` syncs |
