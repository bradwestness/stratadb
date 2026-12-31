# Installation & Deployment Guide

StrataDB is designed to run anywhere — from a single binary on a laptop to a two-VM homelab cluster over Tailscale, serverless containers, or multi-zone Kubernetes on AWS, GCP, Azure, or Cloudflare R2. Because there is **no cluster controller, no etcd, and no 3-node Raft bootstrap quorum**, setup stays minimal at every tier.

## 1. Zero-Config Local Development (`strata-node dev`)

Start a local node in seconds with zero configuration files, zero Docker containers, and zero cloud accounts:

```bash
# Persists data to .strata-local/store using the local filesystem adapter
cargo run -p strata-server -- dev

# Ephemeral in-memory instance (disappears on exit)
cargo run -p strata-server -- dev --in-memory
```

### Lightweight Emulator Container (Testcontainers & .NET Aspire)

For integration tests, CI, Testcontainers, and .NET Aspire, StrataDB publishes a minimal distroless multi-arch (`linux/amd64` + `linux/arm64`) in-memory emulator image (`deploy/Dockerfile.emulator`) to GitHub Container Registry:

```bash
# Start in-memory emulator (HTTP/Connect + Web Inspector on :8080, gRPC on :7000)
docker run --rm -p 8080:8080 -p 7000:7000 ghcr.io/bradwestness/stratadb-emulator:latest

# Optional: persist data to a mounted volume instead of memory
docker run --rm -p 8080:8080 -p 7000:7000 \
  -e STRATA_IN_MEMORY=false \
  -v strata-dev-data:/data \
  ghcr.io/bradwestness/stratadb-emulator:latest
```

**Testcontainers (.NET example):**

```csharp
await using var emulator = new ContainerBuilder()
    .WithImage("ghcr.io/bradwestness/stratadb-emulator:0.4.0")
    .WithPortBinding(8080, assignRandomHostPort: true)
    .WithPortBinding(7000, assignRandomHostPort: true)
    .WithWaitStrategy(Wait.ForUnixContainer()
        .UntilHttpRequestIsSucceeded(r => r.ForPort(8080).ForPath("/readyz")))
    .Build();

await emulator.StartAsync();
using var client = new StrataClient($"http://{emulator.Hostname}:{emulator.GetMappedPublicPort(8080)}");
```

**.NET Aspire (`StrataDb.Aspire.Hosting` + `StrataDb.Aspire`):**

```csharp
// AppHost Program.cs
var strata = builder.AddStrataDb("strata");
var products = strata.AddKeyspace("products");

builder.AddProject<Projects.MyApi>("api")
    .WithReference(products)
    .WaitFor(strata);

// Service Program.cs
builder.AddStrataDbClient("products");
```

## 2. Single-URL Configuration (`STRATA_STORE_URL`)

Instead of writing a TOML file, you can point `strata-node` or `strata-cli` at any supported storage URL via `--store-url` or the `STRATA_STORE_URL` environment variable. Cloud adapters automatically use each provider's standard credential chain (AWS IRSA / Pod Identity / `~/.aws`, GCP ADC / Workload Identity, Azure Workload Identity / env vars).

| Provider | Example `STRATA_STORE_URL` |
|---|---|
| Local directory | `file:///var/lib/strata/store` |
| In-memory (tests) | `memory://local` |
| AWS S3 | `s3://my-strata-prod?region=us-west-2` |
| Cloudflare R2 | `s3://strata-prod?endpoint=https://<acct>.r2.cloudflarestorage.com&region=auto` |
| MinIO / VersityGW (local) | `s3://strata-dev?endpoint=http://127.0.0.1:9000&region=us-east-1&allow_http=true` |
| Google Cloud Storage | `gs://my-strata-prod` |
| Azure Blob Storage | `az://mystrataprod/strata` |
| Azurite (local) | `az://devstoreaccount1/strata?endpoint=http://127.0.0.1:10000/devstoreaccount1` |

Query parameters supported across cloud URLs:
- `redundancy=multi-zone|single-zone` (defaults to `multi-zone` for cloud stores and `single-zone` for `file://`)
- `region=<region>` (required for `s3://`, defaults to `us-east-1` when `endpoint` is set)
- `endpoint=<url>` and `allow_http=true|false` (for S3-compatible stores or local emulators)

## 3. Guided Cluster Bootstrap (`strata-cli init`)

Before trusting a new bucket or directory, run `strata-cli init`. It certifies the backend against `OS1`–`OS11`, creates the cluster generation marker (`cluster/generation.json`) via an atomic create-only write, and generates a ready-to-run `strata.toml`:

```bash
# Local directory
cargo run -p strata-cli -- init \
  --store file:///tmp/my-strata-store \
  --output /tmp/strata.toml

# S3 / Cloudflare R2 / MinIO (build with `--features all-clouds` or `--features s3-compatible`)
cargo run -p strata-cli --features all-clouds -- init \
  --store "s3://my-bucket?region=us-west-2" \
  --profile full \
  --multi-zone \
  --output strata.toml
```

Then boot a node from that config:

```bash
cargo run -p strata-server -- start --config /tmp/strata.toml
```

## 4. Zero-Seed Peer Discovery (VMs, Tailscale, Containers, Kubernetes)

The current gRPC listener serves both data and peer replication traffic and assumes a trusted cluster network. Keep the listener within that network while peer mTLS is under development.

Every StrataDB node publishes its reachable `advertise_addr` and `zone` inside its object-store liveness record (`cluster/nodes/{node_id}`). Nodes discover peers directly from object storage — no static seed lists and no Kubernetes-specific headless DNS required.

### Two-VM / Homelab Cluster (systemd + Any Object Store)

Run two equal Linux VMs (even on a private Tailscale tailnet) pointing at the same S3, R2, GCS, or Azure Blob bucket:

```toml
[node]
node_id = "node-a"
zone = "zone-1"
multi_zone = true
default_profile = "full"

[substrate.primary]
adapter = "s3-compatible"
bucket = "strata-homelab"
endpoint = "https://<account-id>.r2.cloudflarestorage.com"
region = "auto"
redundancy = "multi-zone"
```

### Serverless & Stateless Containers (`object` / `memory-object` Profiles)

Because `object` and `memory-object` keyspaces require **no local disk**, nodes can run as plain stateless containers on Fly.io, Google Cloud Run, AWS ECS Fargate, Nomad, or a Kubernetes `Deployment` — scaling horizontally or to zero with `RPO 0`.

### Kubernetes (`full` Profile)

For millisecond commits (`full` profile), run a cloud-agnostic `StatefulSet` with:
- One PVC per pod using whichever `storageClassName` your cluster already provides (AWS `gp3`/`io2`, GCP `hyperdisk-balanced`, Azure `managed-csi-premium-v2`, or `local-path` on bare metal)
- Pod anti-affinity across `topology.kubernetes.io/zone`
- Standard cloud workload identity attached to the pod's ServiceAccount

## 5. Cloud KMS Envelope Encryption (`[network.security.kms]`)

Enable envelope encryption at rest for every object written to object storage using `strata-kms` (`provider = "local" | "aws" | "gcp" | "azure" | "vault"`). Every object receives a fresh random 256-bit DEK wrapped by the configured KMS KEK and authenticated with the object path as AAD (`STEN` v1 framing), with an optional TTL-bounded DEK unwrap cache (`cache_ttl_secs`, default `60 s`):

```toml
# AWS KMS (SigV4; falls back to AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN)
[network.security.kms]
enabled = true
provider = "aws"
region = "us-east-1"
key_id = "alias/stratadb-prod"
cache_ttl_secs = 60

# Google Cloud KMS REST v1 (falls back to GCP_KMS_ACCESS_TOKEN / GOOGLE_OAUTH_ACCESS_TOKEN)
# provider = "gcp"
# key_id = "projects/my-proj/locations/us/keyRings/strata/cryptoKeys/master"

# Azure Key Vault REST API (falls back to AZURE_KEY_VAULT_ACCESS_TOKEN)
# provider = "azure"
# endpoint = "https://my-vault.vault.azure.net"
# key_id = "strata-master"
# azure_algorithm = "RSA-OAEP-256" # or "A256KW"

# HashiCorp Vault Transit (falls back to VAULT_TOKEN / VAULT_NAMESPACE)
# provider = "vault"
# endpoint = "https://vault.internal:8200"
# vault_mount = "transit"
# key_id = "strata-master"
```

## 6. Distribution Targets

- **Prebuilt release binaries:** GitHub Release archives (`x86_64` / `aarch64` Linux & macOS, with `SHA256SUMS.txt`) bundling both `strata-node` and `strata-cli` with all cloud adapters compiled in (`all-clouds`), plus `cargo install stratadb-server stratadb-cli`.
- **Production distroless OCI image:** Multi-arch (`linux/amd64` + `linux/arm64`) `ghcr.io/bradwestness/stratadb` built from `deploy/Dockerfile` with all cloud adapters compiled in (`strata-node` + `strata-cli`).
- **Lightweight emulator OCI image:** Multi-arch (`linux/amd64` + `linux/arm64`) `ghcr.io/bradwestness/stratadb-emulator` built from `deploy/Dockerfile.emulator` for Testcontainers and .NET Aspire.
- **Embedded Rust mode:** `stratadb_client::EmbeddedClient` runs a single-node `object`-profile instance directly in-process over any `ObjectStore`.
