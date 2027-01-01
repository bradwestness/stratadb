# StrataDB Python ELT Connectors (`dlt` & Airbyte)

Zero-dependency Python ELT connectors for StrataDB built on `sdks/python` (`stratadb-client`):

- **`dlt` incremental source & resource (`stratadb_source`, `stratadb_resource`)**: Streams gap-free `Snapshot -> Subscribe` incremental deltas into DuckDB, BigQuery, Snowflake, Postgres, ClickHouse, or Iceberg destinations. Automatically integrates with `dlt.current.resource_state()` when `dlt` is installed (and also works standalone with an explicit `state` dict).
- **Airbyte Protocol stdio source (`stratadb-airbyte`)**: Full `spec`, `check`, `discover`, and `read` (`FULL_REFRESH` & `INCREMENTAL` with per-stream `STATE` persistence and durable StrataDB checkpoints).

## Install

```bash
pip install -e sdks/python
pip install -e "connectors/python-elt[dlt]"
```

## Quick Start (`dlt` -> DuckDB)

See [`examples/dlt_to_duckdb.py`](examples/dlt_to_duckdb.py):

```python
import dlt
from stratadb_elt import stratadb_source

pipeline = dlt.pipeline(pipeline_name="strata_orders", destination="duckdb", dataset_name="storefront")
info = pipeline.run(
    stratadb_source(
        endpoint="http://127.0.0.1:8080",
        namespace="storefront",
        keyspaces=["orders"],
        consumer_group="dlt_orders",
    )
)
print(info)
```

## Quick Start (Airbyte CLI)

```bash
stratadb-airbyte spec
stratadb-airbyte check --config examples/airbyte_config.json
stratadb-airbyte discover --config examples/airbyte_config.json
```
