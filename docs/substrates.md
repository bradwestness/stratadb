# Pluggable Substrates & Multi-Cloud PaaS Guide

StrataDB treats every storage backend as a pluggable adapter implementing a small, testable capability contract. The database engine never references AWS, Azure, GCP, Cloudflare, or any HTTP status code directly — it operates purely on the traits in `crates/strata-substrate`.

## The Four Seams

| Seam | Trait | Production Adapters | Test / Sim Adapters |
|---|---|---|---|
| **Object Store** (L3 + coordination + stateless L2) | `ObjectStore` | `s3`, `azure-blob`, `gcs`, `s3-compatible`, `filesystem` | `memory`, `sim` |
| **Log Device** (L2 in `full` profile) | `LogDevice` | `local-file` (NVMe), `volume-file` (EBS / Hyperdisk / Premium SSD v2) | `memory`, `sim` |
| **Peer Transport** | `Transport` | `tonic` (gRPC over HTTP/2 + mTLS) | `sim` |
| **Clock** | `Clock` | `system` | `manual`, `sim` |

## ObjectStore Capability Contract (`OS1`–`OS12`)

Any PaaS object store or self-hosted S3-compatible service can power StrataDB as long as it passes the executable conformance suite (`strata-cli check-substrate` / `strata_substrate::testkit`):

| ID | Capability | Why StrataDB Needs It | Cloud Mapping |
|---|---|---|---|
| `OS1` | **Create-only put** (`PutMode::Create`) | Dense segment sequences, fences, SSTs, manifests, routing versions | S3/R2/Azure: `If-None-Match: *`; GCS: `ifGenerationMatch=0` |
| `OS2` | **Conditional update** (`PutMode::Update(token)`) | Head-record epochs, shrink/regrow, liveness, routing/manifest pointers | S3/R2/Azure: `If-Match: <etag>`; GCS: `ifGenerationMatch=<gen>` |
| `OS3` | **Distinct version tokens** | Storm guard, ambiguous-write resolution, CAS updates | Opaque `VersionToken`; engine mutates bytes on every CAS write so content-hash ETags always change |
| `OS4` | **Strong read-after-write & list consistency** | Version probing, takeover reads, segment discovery | Standard on AWS S3, Azure Blob, GCS, Cloudflare R2 |
| `OS5` | **Byte-range reads** | Single-GET SST footers/blocks and segment frames | HTTP `Range` |
| `OS6` | **Lexicographically ordered prefix listing** (`start_after`) | Liveness scan, segment discovery, GC | Native `start-after` / `startOffset` or adapter-side filter |
| `OS7` | **Metadata-only `head`** | Forward probing without downloading bodies | HTTP `HEAD` |
| `OS8` | **Idempotent `delete`** | GC and cleanup; missing object returns `Ok(())` | HTTP `DELETE` |
| `OS9` | **Server timestamp (optional)** | HLC drift bounding only (never safety); falls back to local wall clock | HTTP `Date` / `last_modified` |
| `OS10` | **Semantic error mapping** | Translates provider HTTP errors into `AlreadyExists`, `Precondition`, `NotFound`, `Unavailable`, `Indeterminate` | Adapter-internal |
| `OS11` | **Large create-only puts** | Multipart SST / segment uploads (up to 64 MiB) must remain atomic `Create` | Verified explicitly by `testkit` |
| `OS12` | **Declared redundancy** | Multi-zone clusters refuse single-zone primary stores at startup | Config metadata (`multi-zone` vs `single-zone`) |

Not required by StrataDB: append blobs, server-side leases, object versioning, object tags, server-side copy, or batch delete. Cold-tier transitions (e.g. S3 Glacier / Azure Cool / GCS Nearline) are standard bucket lifecycle policies outside the engine.

## Provider Matrix & Multi-Cloud Configuration

`strata-cloud` wraps Apache Arrow's `object_store` crate behind Cargo feature flags (`s3`, `azure`, `gcs`, `s3-compatible`), so you only compile the providers you deploy.

### AWS (S3 Standard + optional S3 Express One Zone)

```toml
[substrate.primary]
adapter    = "s3"
bucket     = "my-strata-prod"
region     = "us-west-2"
redundancy = "multi-zone"

# Optional ultra-low-latency store for stateless `object` / `memory-object` log objects:
[substrate.log_objects]
adapter    = "s3"
bucket     = "my-strata-log--usw2-az1--x-s3"
region     = "us-west-2"
redundancy = "single-zone"
```

### Azure (Blob Storage ZRS)

```toml
[substrate.primary]
adapter    = "azure-blob"
account    = "mystrataprod"
container  = "strata"
redundancy = "multi-zone" # ZRS recommended for multi-AZ clusters
```

### Google Cloud Platform (GCS)

```toml
[substrate.primary]
adapter    = "gcs"
bucket     = "my-strata-prod"
redundancy = "multi-zone"
```

### Cloudflare R2 / MinIO / VersityGW / Ceph RGW (`s3-compatible`)

```toml
[substrate.primary]
adapter    = "s3-compatible"
bucket     = "strata-prod"
endpoint   = "https://<account-id>.r2.cloudflarestorage.com"
region     = "auto"
redundancy = "multi-zone"
```

> **Note on S3-compatible stores:** Conditional update (`If-Match`, `OS2`) and multipart create-only (`OS11`) support varies by server version. Always run `strata-cli check-substrate` against your target endpoint before using it in production.

### Cross-Cloud Disaster Recovery (Dual Upload)

Because `primary` and `secondary` are independent `ObjectStore` roles, you can pair any two clouds — for example, AWS S3 primary with GCS or Cloudflare R2 secondary:

```toml
[substrate.primary]
adapter    = "s3"
bucket     = "strata-primary-usw2"
region     = "us-west-2"
redundancy = "multi-zone"

[substrate.secondary]
adapter    = "gcs"
bucket     = "strata-dr-us-central1"
redundancy = "multi-zone"
```

### Zero-Container Local Development (`filesystem`)

```toml
[substrate.primary]
adapter    = "filesystem"
path       = ".strata-local/store"
redundancy = "single-zone"
```

`FilesystemObjectStore` (in `strata-host`) implements full create-only (`OS1`) and atomic CAS conditional updates (`OS2`) using sidecar version tokens and atomic renames on local disk, so you can run clusters and tests on a laptop with zero Docker containers or cloud credentials.

## Certifying Any Backend

```bash
# Certify local filesystem adapter
cargo run -p strata-cli -- check-substrate --adapter filesystem --path /tmp/strata-test

# Certify an S3-compatible endpoint (e.g. MinIO or Cloudflare R2)
cargo run -p strata-cli --features s3-compatible -- check-substrate \
  --adapter s3-compatible \
  --bucket strata-test \
  --endpoint http://127.0.0.1:9000 \
  --region us-east-1
```
