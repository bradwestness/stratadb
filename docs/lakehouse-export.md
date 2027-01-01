# Zero-Egress Lakehouse Export (Parquet & Apache Iceberg v2)

StrataDB includes a pure-Rust **Zero-Egress Lakehouse Exporter** (`stratadb-lakehouse` and `strata-cli export`) that streams gap-free snapshots and live change feeds directly into **Apache Iceberg v2** tables or date-partitioned **Apache Parquet** lakes inside the **same S3, GCS, Azure Blob, Cloudflare R2, MinIO, or local filesystem bucket** as StrataDB.

Because analytics files are written straight into your existing object store via StrataDB's native `ObjectStore` seam (`OS1`–`OS12`), you incur **zero cloud egress fees** and can query live operational data instantly from **DuckDB**, **Trino**, **Apache Spark**, **PyIceberg**, or **AWS Athena**.

## Architecture & Guarantees

- **Gap-Free Snapshot + CDC Handoff:** On the first run, `strata-cli export` runs `SnapshotWithHandoff`, writes the initial baseline Parquet data files, and commits the portable `CursorSet` token atomically inside Iceberg `TableMetadata.properties["strata.export.state"]` (or `_strata_export_state.json` in plain Parquet mode). Subsequent runs resume via `Subscribe(FromCursor)` with zero gaps or duplicates, including across partition splits.
- **Atomic CAS Iceberg v2 Commits:** Every batch writes ZSTD-compressed Parquet files (`data/YYYY-MM-DD/part-*.parquet`), an Iceberg v2 Avro manifest (`metadata/*-m0.avro`), an Avro manifest list (`metadata/snap-*.avro`), and `metadata/v{N}.metadata.json` + `metadata/version-hint.text` using conditional object-store CAS (`PutMode::Create` / `PutMode::Update`)—no external Hive Metastore or catalog database required.
- **Typed Column Projections & Predicate Pushdown:** Promote nested JSON attributes (`pricing.total`) or tuple key elements (`@key.0`) into first-class typed Parquet/Iceberg columns (`string`, `int64`, `float64`, `bool`, `timestamp`). Every Parquet field carries Iceberg `PARQUET:field_id` metadata, and every manifest carries exact Appendix D binary `lower_bounds`/`upper_bounds`, `value_counts`, and `null_value_counts` for file pruning.
- **Additive Schema Evolution:** Adding new `--column` projections automatically appends a new Iceberg schema version (`schema-id = N + 1`) while rejecting incompatible field-ID reuse before uploading any data.

## Quick Start (`strata-cli export`)

### One-Shot Catch-Up Sync (CronJob / Airflow / Dagster)

```bash
strata-cli export \
  --endpoint http://127.0.0.1:7000 \
  --store s3://my-strata-bucket?region=us-east-1 \
  --namespace storefront \
  --keyspace orders \
  --prefix lakehouse \
  --consumer-group lakehouse_orders \
  --column tenant:string:@key.0 \
  --column order_id:string:@key.1 \
  --column total_cents:int64:pricing.total_cents \
  --column status:string:status
```

### Continuous Micro-Batch Streaming Daemon

```bash
strata-cli export \
  --endpoint https://strata.internal:7000 \
  --ca-cert /etc/strata/ca.pem \
  --bearer-token "$STRATA_TOKEN" \
  --store gs://my-strata-bucket \
  --namespace storefront \
  --keyspace orders \
  --continuous \
  --flush-interval-ms 5000 \
  --max-rows-per-file 100000
```

Send `SIGINT` or `SIGTERM` to flush any buffered records cleanly and exit `0`.

### Plain Date-Partitioned Parquet Mode

Pass `--format parquet` when you want lightweight ZSTD Parquet files (`<prefix>/<namespace>/<keyspace>/data/YYYY-MM-DD/part-*.parquet`) without Iceberg Avro manifests:

```bash
strata-cli export \
  --endpoint http://127.0.0.1:7000 \
  --store file:///var/lib/strata-lake \
  --namespace storefront \
  --keyspace orders \
  --format parquet
```

## Exported Schema

Every exported table contains 12 fixed core columns (`PARQUET:field_id` `1..=12`) followed by any user-configured `--column` projections (`100+`):

| Field ID | Column | Iceberg Type | Nullable | Description |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `strata_key` | `string` | No | Canonical JSON array of the tuple key (e.g. `["acme","ord-1"]`) |
| 2 | `strata_namespace` | `string` | No | Source StrataDB namespace |
| 3 | `strata_keyspace` | `string` | No | Source StrataDB keyspace |
| 4 | `strata_partition_id` | `string` | No | Source partition ID (`snapshot` during initial snapshot) |
| 5 | `strata_op` | `string` | No | `"snapshot"`, `"upsert"`, or `"delete"` |
| 6 | `strata_deleted` | `boolean` | No | `true` for delete tombstones |
| 7 | `strata_epoch` | `long` | No | Source partition epoch |
| 8 | `strata_position` | `long` | No | Source commit log position |
| 9 | `strata_committed_at` | `timestamptz` | No | Commit/update timestamp (UTC microseconds); table is partitioned by `day(strata_committed_at)` |
| 10 | `strata_delete_reason` | `string` | Yes | `"explicit"`, `"expired"`, or `"evicted"` on deletes |
| 11 | `document_json` | `string` | Yes | Document JSON body (`null` on deletes) |
| 12 | `previous_json` | `string` | Yes | Previous document JSON when `--include-previous` is enabled |
| 100+ | `<projected>` | configured | Yes | User `--column <name>:<type>:<json_path\|@key.N>` columns |

## Querying Exported Tables

### DuckDB (Apache Iceberg v2)

```sql
INSTALL iceberg;
LOAD iceberg;

-- Query the full append-only CDC history directly from S3 or local disk
SELECT tenant, COUNT(*) AS orders, SUM(total_cents) / 100.0 AS revenue_usd
FROM iceberg_scan('s3://my-strata-bucket/lakehouse/storefront/orders')
WHERE strata_deleted = false
GROUP BY tenant;

-- Latest live state per key (deduplicated by epoch, position)
WITH latest AS (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY strata_key ORDER BY strata_epoch DESC, strata_position DESC
  ) AS rn
  FROM iceberg_scan('s3://my-strata-bucket/lakehouse/storefront/orders')
)
SELECT tenant, order_id, total_cents, status
FROM latest
WHERE rn = 1 AND NOT strata_deleted;
```

### DuckDB (Plain Parquet Mode)

```sql
SELECT tenant, SUM(total_cents) AS total_cents
FROM read_parquet('s3://my-strata-bucket/lakehouse/storefront/orders/data/**/*.parquet')
WHERE NOT strata_deleted
GROUP BY tenant;
```

### Apache Spark / PyIceberg

```python
from pyiceberg.table import StaticTable

tbl = StaticTable.from_metadata(
    "s3://my-strata-bucket/lakehouse/storefront/orders/metadata/v2.metadata.json"
)
df = tbl.scan(row_filter="tenant == 'acme' AND strata_deleted == False").to_pandas()
```

### Rust Library (`stratadb-lakehouse`)

Embed the exporter directly in your own Rust service using [`LakehouseExporter`](https://stratadb.westness.cc/api/strata_lakehouse/struct.LakehouseExporter.html) over any `strata_substrate::ObjectStore`.
