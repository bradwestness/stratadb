#!/usr/bin/env bash
# Certifies StrataDB's multi-cloud ObjectStore adapters (`s3-compatible`,
# `azure-blob`, `gcs`) against real local PaaS emulators for OS1–OS11,
# including full 64 MiB OS11 create-only puts and `strata-cli init`.
#
# Usage:
#   ./scripts/certify-emulators.sh                # certify all (s3, azure, gcs)
#   ./scripts/certify-emulators.sh s3 azure       # certify selected targets
#
# Environment overrides:
#   CONTAINER_ENGINE   Container CLI (`docker` or `podman`; auto-detected)
#   VERSITYGW_IMAGE    Default: ghcr.io/versity/versitygw@sha256:6c597c... (v1.12.0)
#   AZURITE_IMAGE      Default: mcr.microsoft.com/azure-storage/azurite@sha256:c26024... (3.38.0)
#   FAKE_GCS_IMAGE     Default: docker.io/tustvold/fake-gcs-server@sha256:dcd3ae...
#   S3_PORT            Default: 19000
#   AZURE_PORT         Default: 19100
#   FAKE_GCS_PORT      Default: 19443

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
AZURITE_IMAGE="${AZURITE_IMAGE:-mcr.microsoft.com/azure-storage/azurite@sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec}" # 3.38.0
FAKE_GCS_IMAGE="${FAKE_GCS_IMAGE:-docker.io/tustvold/fake-gcs-server@sha256:dcd3aeacc07c731f1336e90c2889be2af8626ae993ee1fe2c0ba042ebbeb5a04}"

S3_PORT="${S3_PORT:-19000}"
AZURE_PORT="${AZURE_PORT:-19100}"
FAKE_GCS_PORT="${FAKE_GCS_PORT:-19443}"

# Well-known public Azurite emulator key (not a real secret).
AZURITE_ACCOUNT="devstoreaccount1"
AZURITE_KEY="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

RUN_ID="$$"
WORK_DIR="$(mktemp -d)"
CONTAINERS=()

is_podman() {
  "$ENGINE" --version 2>/dev/null | grep -qi podman
}

is_rootless_docker() {
  "$ENGINE" info --format '{{.SecurityOptions}}' 2>/dev/null | grep -q rootless
}

cleanup() {
  local rc=$?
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

wait_http() {
  local label="$1"
  local url="$2"
  for _ in $(seq 1 60); do
    if curl -sS --max-time 2 "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "error: timed out waiting for $label at $url" >&2
  return 1
}

TARGETS=("$@")
if [ "${#TARGETS[@]}" -eq 0 ]; then
  TARGETS=(s3 azure gcs)
fi

echo "==> Building strata-cli and emulator tests (--features all-clouds) using $ENGINE"
cargo build -p stratadb-cli --features all-clouds
cargo test -p stratadb-cloud --features all-clouds --no-run

STRATA_CLI="$REPO_ROOT/target/debug/strata-cli"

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

certify_azure() {
  echo "==> [azure-blob] Starting Azurite ($AZURITE_IMAGE) on 127.0.0.1:$AZURE_PORT"
  local name="strata-cert-azurite-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${AZURE_PORT}:10000" \
    "$AZURITE_IMAGE" \
    azurite-blob --blobHost 0.0.0.0 --blobPort 10000 --inMemoryPersistence --skipApiVersionCheck >/dev/null

  wait_http "Azurite" "http://127.0.0.1:${AZURE_PORT}/"

  # Create container via Azure Blob SharedKey REST API.
  python3 - "$AZURE_PORT" "$AZURITE_ACCOUNT" "$AZURITE_KEY" <<'PY'
import base64, datetime, hashlib, hmac, sys, urllib.request

port, account, key_b64 = sys.argv[1], sys.argv[2], sys.argv[3]
key = base64.b64decode(key_b64)
date = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
version = "2023-11-03"
sts = f"PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:{date}\nx-ms-version:{version}\n/{account}/{account}/strata-test\nrestype:container"
sig = base64.b64encode(hmac.new(key, sts.encode(), hashlib.sha256).digest()).decode()
req = urllib.request.Request(
    f"http://127.0.0.1:{port}/{account}/strata-test?restype=container",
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

  local store_url="az://${AZURITE_ACCOUNT}/strata-test?endpoint=http://127.0.0.1:${AZURE_PORT}/${AZURITE_ACCOUNT}&allow_http=true&redundancy=single-zone"

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  "$STRATA_CLI" check-substrate --store "$store_url" --full-size

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  "$STRATA_CLI" init --store "$store_url" --output "$WORK_DIR/azure-strata.toml"

  AZURE_STORAGE_ACCOUNT_KEY="$AZURITE_KEY" \
  STRATA_TEST_AZURE_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    azure_blob_live_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture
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

  wait_http "fake-gcs-server" "http://127.0.0.1:${FAKE_GCS_PORT}/storage/v1/b"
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
    azure) certify_azure ;;
    gcs) certify_gcs ;;
    *)
      echo "error: unknown target '$target' (expected s3, azure, or gcs)" >&2
      exit 2
      ;;
  esac
done

echo "==> All requested substrate emulator certifications passed: ${TARGETS[*]}"
