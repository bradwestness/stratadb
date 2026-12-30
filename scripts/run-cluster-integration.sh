#!/usr/bin/env bash
# End-to-end multi-node + S3-compatible (VersityGW) integration, benchmark, failover,
# cold-start, and network-partition chaos harness.
#
# Scenarios (--scenarios all | csv of: rf3,stateless,rf2,protected-archive,net-partition):
#   rf3 (Phases 1-5):
#     1. Zero-seed PeerDiscovery + RF=3 quorum bootstrap over S3 primary & DR buckets
#     2. Live OLTP, Query (Scan/SkipScan/Aggregate/History/as_of), and Watch fanout benchmarks
#     3. Live primary-owner SIGKILL failover under active traffic (0 lost acked writes, 0 stale reads)
#     4. Complete local journal wipe + cold-boot recovery from S3 & peers
#     5. Live graceful DrainNode handoff and SplitPartition under active traffic
#   stateless (Phase 6):
#     6. Stateless memory-object scale-to-zero cold start & STFN takeover over S3
#   rf2 (Phase 7):
#     7. RF=2 automatic shrink to degraded RF=1 & automatic regrow to RF=2 on fresh peer
#   protected-archive (Phase 8):
#     8. Degraded RF=1 total disk loss & protected-archive cold takeover (RPO 0)
#   net-partition (Phase 9, --mode container):
#     9. Live bridge-network partition & split-brain fencing without SIGKILL
#
# Usage:
#   ./scripts/run-cluster-integration.sh                    # default: all scenarios in container mode
#   ./scripts/run-cluster-integration.sh --mode process     # host binaries + VersityGW container
#   ./scripts/run-cluster-integration.sh --scenarios stateless,rf2,protected-archive,net-partition
#   ./scripts/run-cluster-integration.sh --image <ref> --skip-build

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

MODE="container"
STRATA_IMAGE="localhost/stratadb-cluster:test"
SKIP_BUILD=0
BENCH_SECS=5
CHAOS_SECS=15
SCENARIOS="all"
REPORTS_DIR=""

while [ $# -gt 0 ]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    --image) STRATA_IMAGE="$2"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --bench-secs) BENCH_SECS="$2"; shift 2 ;;
    --chaos-secs) CHAOS_SECS="$2"; shift 2 ;;
    --scenarios) SCENARIOS="$2"; shift 2 ;;
    --reports-dir) REPORTS_DIR="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,27p' "$0"
      exit 0
      ;;
    *) echo "error: unknown flag $1" >&2; exit 2 ;;
  esac
done

case "$MODE" in
  container|process) ;;
  *) echo "error: invalid --mode '$MODE' (expected: container or process)" >&2; exit 2 ;;
esac

validate_scenarios() {
  [ -n "$SCENARIOS" ] || {
    echo "error: --scenarios must not be empty" >&2
    exit 2
  }
  [ "$SCENARIOS" = "all" ] && return 0
  local IFS=,
  local item
  for item in $SCENARIOS; do
    case "$item" in
      rf3|stateless|rf2|protected-archive|net-partition) ;;
      *)
        echo "error: unknown scenario '$item' (expected: all or csv of rf3,stateless,rf2,protected-archive,net-partition)" >&2
        exit 2
        ;;
    esac
  done
}
validate_scenarios

scenario_enabled() {
  local name="$1"
  [ "$SCENARIOS" = "all" ] && return 0
  case ",${SCENARIOS}," in
    *",${name},"*) return 0 ;;
    *) return 1 ;;
  esac
}

if [ -n "${CONTAINER_ENGINE:-}" ]; then
  ENGINE="$CONTAINER_ENGINE"
elif command -v podman >/dev/null 2>&1; then
  ENGINE="podman"
elif command -v docker >/dev/null 2>&1; then
  ENGINE="docker"
else
  echo "error: neither podman nor docker found in PATH" >&2
  exit 1
fi

VERSITYGW_IMAGE="${VERSITYGW_IMAGE:-ghcr.io/versity/versitygw@sha256:6c597c8e9f7aa4ea25ebc1c414349949d1b385a08eac84705e1ec2a876bb8158}"
S3_PORT="${S3_PORT:-19070}"
GRPC_BASE="${GRPC_BASE:-17000}"
HTTP_BASE="${HTTP_BASE:-18080}"

RUN_ID="$$"
WORK_DIR="$(mktemp -d)"
CONTAINERS=()
NETWORKS=()
PROCESS_LOGS=()
declare -A MANAGED_PIDS=()

source "$REPO_ROOT/scripts/cluster-integration/common.sh"
source "$REPO_ROOT/scripts/cluster-integration/rf3_chaos.sh"
source "$REPO_ROOT/scripts/cluster-integration/coldstart_and_failover.sh"
source "$REPO_ROOT/scripts/cluster-integration/network_partition.sh"

cleanup() {
  local rc=$?
  for tag in "${!MANAGED_PIDS[@]}"; do
    local pid="${MANAGED_PIDS[$tag]:-0}"
    if [ "$pid" -gt 0 ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
    if [ "$rc" -ne 0 ] && "$ENGINE" container inspect "$name" >/dev/null 2>&1; then
      echo "--- container logs: $name ---" >&2
      "$ENGINE" logs --tail 60 "$name" >&2 || true
    fi
    "$ENGINE" rm -f "$name" >/dev/null 2>&1 || true
  done
  for net in ${NETWORKS[@]+"${NETWORKS[@]}"}; do
    "$ENGINE" network rm "$net" >/dev/null 2>&1 || true
  done
  if [ "$rc" -ne 0 ] && [ "$MODE" = "process" ]; then
    for tag in ${PROCESS_LOGS[@]+"${PROCESS_LOGS[@]}"}; do
      if [ -f "$WORK_DIR/${tag}.log" ]; then
        echo "--- process logs: ${tag} ---" >&2
        tail -n 60 "$WORK_DIR/${tag}.log" >&2 || true
      fi
    done
  fi
  if [ -n "${REPORTS_DIR:-}" ] && [ -d "$WORK_DIR/reports" ]; then
    mkdir -p "$REPORTS_DIR"
    cp -f "$WORK_DIR/reports/"*.json "$REPORTS_DIR/" 2>/dev/null || true
  fi
  rm_host_dir "$WORK_DIR"
  exit "$rc"
}
trap cleanup EXIT

echo "==> Preparing binaries (mode=$MODE, engine=$ENGINE, scenarios=$SCENARIOS)"
if scenario_enabled "rf3" || scenario_enabled "rf2"; then
  cargo build --release -p strata-bench
  STRATA_BENCH_BIN="$REPO_ROOT/target/release/strata-bench"
fi

if [ "$MODE" = "container" ]; then
  if [ "$SKIP_BUILD" -eq 0 ]; then
    echo "==> Building $STRATA_IMAGE from deploy/Dockerfile"
    "$ENGINE" build -f deploy/Dockerfile -t "$STRATA_IMAGE" "$REPO_ROOT"
  fi
else
  cargo build --release -p stratadb-server --features s3-compatible
  STRATA_NODE_BIN="$REPO_ROOT/target/release/strata-node"
fi

mkdir -p "$WORK_DIR/reports"

if scenario_enabled "rf3" || scenario_enabled "stateless" || scenario_enabled "rf2" || scenario_enabled "protected-archive"; then
  echo "==> Starting shared VersityGW S3 emulator on 127.0.0.1:${S3_PORT}"
  mkdir -p \
    "$WORK_DIR/versity-data/strata-primary" \
    "$WORK_DIR/versity-data/strata-dr" \
    "$WORK_DIR/versity-data/strata-stateless" \
    "$WORK_DIR/versity-data/strata-rf2" \
    "$WORK_DIR/versity-data/strata-protected"
  chmod 777 \
    "$WORK_DIR/versity-data" \
    "$WORK_DIR/versity-data/strata-primary" \
    "$WORK_DIR/versity-data/strata-dr" \
    "$WORK_DIR/versity-data/strata-stateless" \
    "$WORK_DIR/versity-data/strata-rf2" \
    "$WORK_DIR/versity-data/strata-protected"

  VGW_NAME="strata-chaos-vgw-${RUN_ID}"
  CONTAINERS+=("$VGW_NAME")
  VGW_ARGS=()
  if ! is_podman && ! is_rootless_docker; then
    VGW_ARGS+=(--user "$(id -u):$(id -g)")
  fi
  "$ENGINE" run -d --name "$VGW_NAME" \
    --network host \
    ${VGW_ARGS[@]+"${VGW_ARGS[@]}"} \
    -e ROOT_ACCESS_KEY_ID=strata \
    -e ROOT_SECRET_ACCESS_KEY=stratapass \
    -e VGW_OBJECT_LOCK_MODE=flock \
    -v "$WORK_DIR/versity-data:/data$(vol_rw_opt)" \
    "$VERSITYGW_IMAGE" \
    --port "127.0.0.1:${S3_PORT}" posix /data >/dev/null
  wait_http_any "VersityGW" "http://127.0.0.1:${S3_PORT}/"
fi

if scenario_enabled "rf3"; then
  run_rf3_phases
fi

if scenario_enabled "stateless"; then
  run_stateless_coldstart_phase
fi

if scenario_enabled "rf2"; then
  run_rf2_shrink_regrow_phase
fi

if scenario_enabled "protected-archive"; then
  run_protected_archive_takeover_phase
fi

if scenario_enabled "net-partition"; then
  run_network_partition_phase
fi

echo "==> ALL SELECTED CLUSTER INTEGRATION, FAILOVER, AND COLD-START SCENARIOS PASSED!"
