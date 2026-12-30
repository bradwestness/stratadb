# Integration Testing, Chaos Verification, and Load Benchmarking

StrataDB ships with four layers of automated verification:
1. **Deterministic simulation (`crates/strata-sim/`)** and multi-seed nightly fuzzing (`.github/workflows/nightly-sim.yml`).
2. **In-process live gRPC, HTTP/JSON, and SSE integration suites (`crates/strata-server/tests/`, `crates/strata-conformance/`)**.
3. **Pure-Rust load, soak, and chaos linearizability CLI (`crates/strata-bench/`)**.
4. **Multi-node RF=3 + S3 containerized integration and chaos harness (`scripts/run-cluster-integration.sh`)** and cloud substrate emulator certification (`scripts/certify-emulators.sh`).

---

## 1. Load, Benchmark & Soak Testing (`strata-bench`)

`strata-bench` is a pure-Rust load generator using `stratadb-client` (HTTP/2 gRPC) with a fixed-memory log-linear microsecond latency histogram (`p50`, `p95`, `p99`, `p99.9`, `max`, `ops/s`), optional Prometheus `/metrics` scraping, and JSON report export (`--json-out`).

### Quick Start (Zero External Dependencies)

Use `--embedded full` or `--embedded memory-object` to spin up an ephemeral in-process `strata-node` and benchmark immediately:

```bash
# Mixed YCSB-style OLTP (Zipfian hot keys: 50% Get, 25% Patch, 20% Put, 5% Batch)
cargo run --release -p strata-bench -- --embedded full \
  oltp --workers 16 --duration-secs 15 --keys 2000 --payload-bytes 512

# Compare against the stateless memory-object emulator profile
cargo run --release -p strata-bench -- --embedded memory-object \
  oltp --workers 16 --duration-secs 15 --keys 2000 --payload-bytes 512

# Hierarchical PrefixScan, SkipScan+CEL, Aggregate, History, and Get(as_of)
cargo run --release -p strata-bench -- --embedded full \
  query --preload 5000 --workers 8 --duration-secs 15

# High-fanout live Watch streaming (end-to-end commit-to-delivery latency)
cargo run --release -p strata-bench -- --embedded full \
  stream --subscribers 32 --writers 4 --duration-secs 15

# Sustained overwrite + short-TTL churn soak test with periodic checkpoints
cargo run --release -p strata-bench -- --embedded full \
  soak --workers 8 --duration-secs 300 --report-interval-secs 30 --ttl-seconds 5
```

### Benchmarking an External Cluster

Point `strata-bench` at any running cluster with `--endpoint`, optional `--additional-endpoints` (for multi-node failover/routing), `--metrics-url`, and `--json-out`:

```bash
cargo run --release -p strata-bench -- \
  --endpoint http://10.0.0.11:7000 \
  --additional-endpoints http://10.0.0.12:7000,http://10.0.0.13:7000 \
  --metrics-url http://10.0.0.11:8080/metrics \
  --json-out bench-oltp.json \
  oltp --workers 32 --duration-secs 60 --warmup-secs 5 --keys 10000 --distribution zipf
```

### Linearizability & Durability Chaos Verifier (`verify-chaos`)

`strata-bench verify-chaos` runs N independent monotonic register workers continuously performing `Put` and linearizable `Get` against the cluster while tolerating transient failover/redirect errors. After the run completes, it verifies every single register against the in-memory committed oracle and exits non-zero if **any acknowledged write was lost** or **any linearizable read returned a stale version**:

```bash
cargo run --release -p strata-bench -- \
  --endpoint http://127.0.0.1:17001 \
  --additional-endpoints http://127.0.0.1:17002,http://127.0.0.1:17003 \
  verify-chaos --registers 8 --duration-secs 30
```

---

## 2. Containerized Integration, Failover, Cold-Start & Chaos Harness

`scripts/run-cluster-integration.sh` (with modular scenario suites under `scripts/cluster-integration/`) boots real StrataDB containers (from `deploy/Dockerfile`) or host processes backed by a containerized VersityGW S3-compatible emulator and executes 9 end-to-end phases (selectable via `--scenarios all` or a comma-separated subset of `rf3,stateless,rf2,protected-archive,net-partition`):

### `rf3` (Phases 1–5 — 3-Node RF=3 Quorum + S3 Primary & DR)
1. **Cluster Bootstrap & Zero-Seed Discovery**: Boots VersityGW (`strata-primary` + `strata-dr`) + 3 nodes (`az-a`, `az-b`, `az-c`) and verifies `/readyz` on all 3 nodes.
2. **Live RF=3 Benchmarks**: Runs `oltp`, `query`, and `stream` workloads against the live 3-node quorum cluster and scrapes `/metrics`.
3. **Primary Owner `SIGKILL` Failover**: Sends `SIGKILL` to `node-1` mid-traffic while `strata-bench verify-chaos` is running, verifies automatic RF=3 takeover on a surviving replica, and confirms zero lost acknowledged writes and zero stale reads.
4. **Cold-Boot S3 Recovery**: Wipes `node-1`'s entire local journal directory, restarts `node-1`, and verifies it recovers from S3 + peers and returns `/readyz`.
5. **Live `DrainNode` + `SplitPartition` Under Load**: Triggers a graceful owner handoff (`DrainNode`) and live partition split (`SplitPartition`) while `verify-chaos` continues reading/writing across `MOVED` redirects.

### `stateless` (Phase 6 — Scale-to-Zero Cold Start)
6. **Stateless `memory-object` Cold Start & `STFN` Takeover**: Writes documents to a diskless `memory-object` node backed by S3 (`strata-stateless`), `SIGKILL`s and destroys the container (zero local volume), starts a brand-new container (`stateless-2`), measures cold-start time to `/readyz`, and verifies `epoch + 1` takeover + linearizable readback of 100% of writes (RPO 0) + post-takeover writes.

### `rf2` (Phase 7 — Auto-Shrink & Auto-Regrow)
7. **RF=2 Auto-Shrink to Degraded RF=1 & Auto-Regrow to RF=2**: Runs a 2-node RF=2 cluster (`az-a`, `az-b`) under active `verify-chaos` traffic, `SIGKILL`s the follower to verify automatic shrink to degraded RF=1 (0 lost acked writes, 0 stale reads), then boots a fresh 3rd node (`az-c`, empty journal) and verifies zero-seed discovery, catch-up, stability window, and automatic regrow back to RF=2.

### `protected-archive` (Phase 8 — Survivor Disk Loss & Archive-Only Cold Takeover)
8. **Degraded RF=1 Total Disk Loss & Protected-Archive Cold Takeover**: Writes `Durability::Archived` documents to an RF=1 node configured with `require_degraded_archive = true` and `[network.protected_archive]`, `SIGKILL`s the owner and wipes its entire local journal directory, boots a cold standby with an empty journal, and verifies automatic liveness expiry + create-only `STFN` archive fencing + segment replay recovery with RPO 0.

### `net-partition` (Phase 9 — Live Network Partition, `--mode container`)
9. **Bridge-Network Partition & Split-Brain Fencing (No `SIGKILL`)**: Runs a 3-node RF=3 cluster + VersityGW on isolated container bridges, disconnects the primary owner from the cluster bridge (cutting off peers and S3 while leaving the owner alive and probeable), verifies direct writes to the partitioned owner fail, verifies the surviving majority elects a new owner at `epoch + 1` and commits new writes, then reconnects the old owner and confirms stale-owner fencing with zero split-brain commits and zero lost writes.

```bash
# Container mode (default: builds deploy/Dockerfile and runs all 9 phases)
./scripts/run-cluster-integration.sh

# Run only the failover, cold-start, and network-partition scenarios against an existing image
./scripts/run-cluster-integration.sh --mode container --image localhost/stratadb-cluster:test --skip-build \
  --scenarios stateless,rf2,protected-archive,net-partition

# Fast process mode (builds host strata-node --features s3-compatible + VersityGW container; skips bridge-only Phase 9)
./scripts/run-cluster-integration.sh --mode process --bench-secs 5 --chaos-secs 15

# Keep JSON benchmark reports
./scripts/run-cluster-integration.sh --mode process --reports-dir ./bench-reports
```

---

## 3. Cloud Object-Store Emulator Certification

To certify `strata-cloud` (`OS1`–`OS11`, including 64 MiB create-only puts and journal reclamation) against VersityGW (S3), Azurite (Azure Blob), and `fake-gcs-server` (GCS):

```bash
./scripts/certify-emulators.sh
```
