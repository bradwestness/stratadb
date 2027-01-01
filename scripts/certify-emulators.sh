#!/usr/bin/env bash
# Certifies StrataDB's multi-cloud ObjectStore adapters (`s3-compatible`, `azure-blob`, `gcs`)
# against real local PaaS emulators for OS1–OS11 (64 MiB), HTTP fault-proxy recovery,
# `strata-cli init`, and live `strata-node` stateless cold-start E2E.
#
# Usage:
#   ./scripts/certify-emulators.sh                       # certify all targets
#   ./scripts/certify-emulators.sh s3 rustfs azure       # certify selected targets
#
# Targets:
#   s3         VersityGW (full 64 MiB OS1-OS11, fault proxy, journal-reclaim tests)
#   rustfs     RustFS Apache-2.0 S3 server (full 64 MiB OS1-OS11, fault proxy, live strata-node E2E)
#   seaweedfs  SeaweedFS S3 gateway (full 64 MiB OS1-OS11, fault proxy)
#   garage     Garage v2.2.0 (verifies OS1 precondition-gap rejection)
#   azure      Azurite (full 64 MiB OS1-OS11, fault proxy, live strata-node E2E)
#   gcs        GCS XML wire emulator (full 64 MiB OS1-OS11) + fake-gcs-server OS1 gap detection
#
# Environment overrides:
#   CONTAINER_ENGINE   Container CLI (`docker` or `podman`; auto-detected)
#   VERSITYGW_IMAGE    Default: ghcr.io/versity/versitygw@sha256:6c597c... (v1.12.0)
#   RUSTFS_IMAGE       Default: docker.io/rustfs/rustfs@sha256:2b7ab5...
#   SEAWEEDFS_IMAGE    Default: docker.io/chrislusf/seaweedfs@sha256:0a796e...
#   GARAGE_IMAGE       Default: docker.io/dxflrs/garage@sha256:45a61c... (v2.2.0)
#   AZURITE_IMAGE      Default: mcr.microsoft.com/azure-storage/azurite@sha256:c26024... (3.38.0)
#   FAKE_GCS_IMAGE     Default: docker.io/tustvold/fake-gcs-server@sha256:dcd3ae...

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [ -n "${CONTAINER_ENGINE:-}" ]; then
  ENGINE="$CONTAINER_ENGINE"
elif command -v docker >/dev/null 2>&1; then
  ENGINE="docker"
elif command -v podman >/dev/null 2>&1; then
  ENGINE="podman"
else
  echo "error: neither docker nor podman found in PATH" >&2
  exit 1
fi

# Pinned by immutable manifest digest to prevent supply-chain drift in CI.
VERSITYGW_IMAGE="${VERSITYGW_IMAGE:-ghcr.io/versity/versitygw@sha256:6c597c8e9f7aa4ea25ebc1c414349949d1b385a08eac84705e1ec2a876bb8158}" # v1.12.0
RUSTFS_IMAGE="${RUSTFS_IMAGE:-docker.io/rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620}"
SEAWEEDFS_IMAGE="${SEAWEEDFS_IMAGE:-docker.io/chrislusf/seaweedfs@sha256:0a796e4ce986c7ebe3993de8b356ef5c702fe113f18ce999b82f872170e98bae}"
GARAGE_IMAGE="${GARAGE_IMAGE:-docker.io/dxflrs/garage@sha256:45a61ce3f7c9c24fc23d9ed2b09b27ed560ab87b34605d175d5c588f539c24e4}" # v2.2.0
AZURITE_IMAGE="${AZURITE_IMAGE:-mcr.microsoft.com/azure-storage/azurite@sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec}" # 3.38.0
FAKE_GCS_IMAGE="${FAKE_GCS_IMAGE:-docker.io/tustvold/fake-gcs-server@sha256:dcd3aeacc07c731f1336e90c2889be2af8626ae993ee1fe2c0ba042ebbeb5a04}"

S3_PORT="${S3_PORT:-19000}"
RUSTFS_PORT="${RUSTFS_PORT:-19200}"
SEAWEEDFS_PORT="${SEAWEEDFS_PORT:-19210}"
GARAGE_PORT="${GARAGE_PORT:-19220}"
AZURE_PORT="${AZURE_PORT:-19100}"
FAKE_GCS_PORT="${FAKE_GCS_PORT:-19443}"

# Well-known public Azurite emulator key (not a real secret).
AZURITE_ACCOUNT="devstoreaccount1"
AZURITE_KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

RUN_ID="$$"
WORK_DIR="$(mktemp -d)"
CONTAINERS=()
NODE_PIDS=()
ACTIVE_NODE_LOG=""

is_podman() {
  "$ENGINE" --version 2>/dev/null | grep -qi podman
}

is_rootless_docker() {
  "$ENGINE" info --format '{{.SecurityOptions}}' 2>/dev/null | grep -q rootless
}

cleanup() {
  local rc=$?
  for pid in ${NODE_PIDS[@]+"${NODE_PIDS[@]}"}; do
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if [ "$rc" -ne 0 ] && [ -n "${ACTIVE_NODE_LOG:-}" ] && [ -f "$ACTIVE_NODE_LOG" ]; then
    echo "--- logs for $ACTIVE_NODE_LOG ---" >&2
    tail -n 50 "$ACTIVE_NODE_LOG" >&2 || true
  fi
  for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
    if [ "$rc" -ne 0 ]; then
      echo "--- logs for $name ---" >&2
      "$ENGINE" logs --tail 50 "$name" >&2 || true
    fi
    "$ENGINE" rm -f "$name" >/dev/null 2>&1 || true
  done
  if [ -n "${WORK_DIR:-}" ] && [ -d "$WORK_DIR" ]; then
    if ! rm -rf "$WORK_DIR"; then
      echo "warning: failed to remove temporary directory $WORK_DIR" >&2
      if [ "$rc" -eq 0 ]; then
        rc=1
      fi
    fi
  fi
  exit "$rc"
}
trap cleanup EXIT

# Waits for an HTTP endpoint to respond with a non-5xx status code (100-499).
wait_http() {
  local label="$1"
  local url="$2"
  local code=""
  for _ in $(seq 1 60); do
    code="$(curl -sS --max-time 2 -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true)"
    if [[ "$code" =~ ^[1-4][0-9]{2}$ ]]; then
      return 0
    fi
    sleep 0.25
  done
  echo "error: timed out waiting for $label at $url (last HTTP status: ${code:-none})" >&2
  return 1
}

# Waits for an HTTP health/API endpoint to return a 2xx status code.
wait_http_2xx() {
  local label="$1"
  local url="$2"
  local code=""
  for _ in $(seq 1 60); do
    code="$(curl -sS --max-time 2 -o /dev/null -w '%{http_code}' "$url" 2>/dev/null || true)"
    if [[ "$code" =~ ^2[0-9]{2}$ ]]; then
      return 0
    fi
    sleep 0.25
  done
  echo "error: timed out waiting for 2xx from $label at $url (last HTTP status: ${code:-none})" >&2
  return 1
}

source "$REPO_ROOT/scripts/certify-emulators/s3_helpers.sh"
source "$REPO_ROOT/scripts/certify-emulators/node_coldstart_e2e.sh"

TARGETS=("$@")
if [ "${#TARGETS[@]}" -eq 0 ]; then
  TARGETS=(s3 rustfs seaweedfs garage azure gcs)
fi

echo "==> Building strata-cli, strata-node, and emulator tests (--features all-clouds) using $ENGINE"
cargo build -p stratadb-cli --features all-clouds
cargo build -p stratadb-server --bin strata-node --features all-clouds
cargo test -p stratadb-cloud --features all-clouds --no-run

STRATA_CLI="$REPO_ROOT/target/debug/strata-cli"
STRATA_NODE="$REPO_ROOT/target/debug/strata-node"

certify_s3() {
  echo "==> [s3-compatible] Starting VersityGW ($VERSITYGW_IMAGE) on 127.0.0.1:$S3_PORT"
  local data_dir="$WORK_DIR/versity-data"
  mkdir -p "$data_dir/strata-test" "$data_dir/strata-journal-reclaim" \
    "$data_dir/strata-staged-journal-reclaim" "$data_dir/strata-shared-journal-reclaim" \
    "$data_dir/strata-current-staged-journal-reclaim" "$data_dir/strata-quorum-journal-reclaim" \
    "$data_dir/strata-staged-quorum-journal-reclaim"

  local vol_spec="$data_dir:/data"
  local run_args=()
  if is_podman; then
    vol_spec="$data_dir:/data:Z"
  elif ! is_rootless_docker; then
    run_args+=(--user "$(id -u):$(id -g)")
  fi

  local name="strata-cert-vgw-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    ${run_args[@]+"${run_args[@]}"} \
    -p "127.0.0.1:${S3_PORT}:7070" \
    -e ROOT_ACCESS_KEY_ID=strata \
    -e ROOT_SECRET_ACCESS_KEY=stratapass \
    -e VGW_OBJECT_LOCK_MODE=flock \
    -v "$vol_spec" \
    "$VERSITYGW_IMAGE" \
    --port :7070 posix /data >/dev/null

  wait_http "VersityGW" "http://127.0.0.1:${S3_PORT}/"

  local store_query="endpoint=http://127.0.0.1:${S3_PORT}&region=us-east-1&allow_http=true&redundancy=single-zone"
  local store_url="s3://strata-test?$store_query"

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  "$STRATA_CLI" check-substrate --store "$store_url" --full-size

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  "$STRATA_CLI" init --store "$store_url" --output "$WORK_DIR/s3-strata.toml"

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    s3_compatible_live_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_fault_proxy \
    s3_compatible_fault_proxy_verifies_indeterminate_retries_and_truncation -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="s3://strata-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    pinned_runtime_reclamation_on_s3_compatible -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="s3://strata-quorum-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    quorum_runtime_reclamation_on_s3_compatible -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_STAGED_QUORUM_S3_URL="s3://strata-staged-quorum-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    staged_healthy_cut_pins_on_s3_compatible -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="s3://strata-staged-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    staged_runtime_reclamation_on_s3_compatible -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="s3://strata-current-staged-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    staged_current_barrier_reclamation_on_s3_compatible -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strata \
  AWS_SECRET_ACCESS_KEY=stratapass \
  STRATA_TEST_S3_URL="s3://strata-shared-journal-reclaim?$store_query" \
  cargo test -p stratadb-server --features s3-compatible --lib \
    shared_runtime_reclamation_on_s3_compatible -- --ignored --nocapture
}

create_azurite_container() {
  local container="$1"
  python3 - "$AZURE_PORT" "$AZURITE_ACCOUNT" "$AZURITE_KEY" "$container" <<'PY'
import base64, datetime, hashlib, hmac, sys, urllib.request

port, account, key_b64, container = sys.argv[1:5]
key = base64.b64decode(key_b64)
date = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
version = "2023-11-03"
sts = f"PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:{date}\nx-ms-version:{version}\n/{account}/{account}/{container}\nrestype:container"
sig = base64.b64encode(hmac.new(key, sts.encode(), hashlib.sha256).digest()).decode()
req = urllib.request.Request(
    f"http://127.0.0.1:{port}/{account}/{container}?restype=container",
    method="PUT",
    headers={
        "x-ms-date": date,
        "x-ms-version": version,
        "Content-Length": "0",
        "Authorization": f"SharedKey {account}:{sig}",
    },
)
with urllib.request.urlopen(req, timeout=10) as resp:
    if resp.status not in (201, 409):
        raise RuntimeError(f"unexpected Azurite container creation status: {resp.status}")
PY
}

certify_azure() {
  echo "==> [azure-blob] Starting Azurite ($AZURITE_IMAGE) on 127.0.0.1:$AZURE_PORT"
  local name="strata-cert-azurite-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${AZURE_PORT}:10000" \
    "$AZURITE_IMAGE" \
    azurite-blob --blobHost 0.0.0.0 --blobPort 10000 --inMemoryPersistence --skipApiVersionCheck >/dev/null

  wait_http "Azurite" "http://127.0.0.1:${AZURE_PORT}/"
  create_azurite_container "strata-test"
  create_azurite_container "strata-node-e2e"

  local endpoint_query="endpoint=http://127.0.0.1:${AZURE_PORT}/${AZURITE_ACCOUNT}&allow_http=true&redundancy=single-zone"
  local store_url="az://${AZURITE_ACCOUNT}/strata-test?${endpoint_query}"

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  "$STRATA_CLI" check-substrate --store "$store_url" --full-size

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  "$STRATA_CLI" init --store "$store_url" --output "$WORK_DIR/azure-strata.toml"

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  STRATA_TEST_AZURE_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    azure_blob_live_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  STRATA_TEST_AZURE_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_fault_proxy \
    azure_blob_fault_proxy_verifies_indeterminate_retries_and_truncation -- --ignored --nocapture

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  run_stateless_node_coldstart_e2e "azure" "az://${AZURITE_ACCOUNT}/strata-node-e2e?${endpoint_query}" 17420 18420
}

certify_gcs() {
  echo "==> [gcs] Running full 64 MiB OS1-OS11 against spec-faithful GCS XML wire emulator"
  cargo test -p stratadb-cloud --features all-clouds --lib \
    gcs_wire_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture

  echo "==> [gcs] Starting fake-gcs-server ($FAKE_GCS_IMAGE) on 127.0.0.1:$FAKE_GCS_PORT"
  local name="strata-cert-fakegcs-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${FAKE_GCS_PORT}:4443" \
    "$FAKE_GCS_IMAGE" \
    -scheme http -port 4443 -backend memory -public-host "127.0.0.1:${FAKE_GCS_PORT}" >/dev/null

  wait_http_2xx "fake-gcs-server" "http://127.0.0.1:${FAKE_GCS_PORT}/storage/v1/b"
  curl -sf -X POST -H "Content-Type: application/json" \
    -d '{"name":"strata-test"}' \
    "http://127.0.0.1:${FAKE_GCS_PORT}/storage/v1/b" >/dev/null

  local store_url="gs://strata-test?endpoint=http://127.0.0.1:${FAKE_GCS_PORT}&allow_http=true&redundancy=single-zone"

  GOOGLE_BEARER_TOKEN=emulator-token \
  STRATA_TEST_FAKE_GCS_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    gcs_fake_gcs_server_smoke_and_precondition_gap_detection -- --ignored --nocapture
}

for target in "${TARGETS[@]}"; do
  case "$target" in
    s3) certify_s3 ;;
    rustfs) certify_rustfs ;;
    seaweedfs) certify_seaweedfs ;;
    garage) certify_garage ;;
    azure) certify_azure ;;
    gcs) certify_gcs ;;
    *)
      echo "error: unknown target '$target' (expected s3, rustfs, seaweedfs, garage, azure, or gcs)" >&2
      exit 2
      ;;
  esac
done

echo "==> All requested substrate emulator certifications passed: ${TARGETS[*]}"
