#!/usr/bin/env bash
# End-to-end 3-node RF=3 + S3-compatible (VersityGW) integration, benchmark, and chaos harness.
#
# Exercises real OS processes / containers with:
#   1. Zero-seed PeerDiscovery + RF=3 quorum bootstrap over S3 primary & DR buckets
#   2. Live OLTP, Query (Scan/SkipScan/Aggregate/History/as_of), and Watch fanout benchmarks
#   3. Live primary-owner SIGKILL failover under active traffic (0 lost acked writes, 0 stale reads)
#   4. Complete local journal wipe + cold-boot recovery from S3 & peers
#   5. Live graceful DrainNode handoff and SplitPartition under active traffic
#
# Usage:
#   ./scripts/run-cluster-integration.sh                    # default: 3 strata-node containers + VersityGW
#   ./scripts/run-cluster-integration.sh --mode process     # fast host binaries + VersityGW container
#   ./scripts/run-cluster-integration.sh --image <ref> --skip-build

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

MODE="container"
STRATA_IMAGE="localhost/stratadb-cluster:test"
SKIP_BUILD=0
BENCH_SECS=5
CHAOS_SECS=15
REPORTS_DIR=""

while [ $# -gt 0 ]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    --image) STRATA_IMAGE="$2"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --bench-secs) BENCH_SECS="$2"; shift 2 ;;
    --chaos-secs) CHAOS_SECS="$2"; shift 2 ;;
    --reports-dir) REPORTS_DIR="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,15p' "$0"
      exit 0
      ;;
    *) echo "error: unknown flag $1" >&2; exit 2 ;;
  esac
done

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
NODE_PIDS=(0 0 0 0)

is_podman() {
  "$ENGINE" --version 2>/dev/null | grep -qi podman
}

is_rootless_docker() {
  "$ENGINE" info --format '{{.SecurityOptions}}' 2>/dev/null | grep -q rootless
}

vol_flag() {
  if is_podman; then echo ":Z"; else echo ""; fi
}

cleanup() {
  local rc=$?
  for idx in 1 2 3; do
    local pid="${NODE_PIDS[$idx]:-0}"
    if [ "$pid" -gt 0 ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  for name in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
    if [ "$rc" -ne 0 ]; then
      echo "--- container logs: $name ---" >&2
      "$ENGINE" logs --tail 60 "$name" >&2 || true
    fi
    "$ENGINE" rm -f "$name" >/dev/null 2>&1 || true
  done
  if [ "$rc" -ne 0 ] && [ "$MODE" = "process" ]; then
    for idx in 1 2 3; do
      if [ -f "$WORK_DIR/node-${idx}.log" ]; then
        echo "--- process logs: node-${idx} ---" >&2
        tail -n 60 "$WORK_DIR/node-${idx}.log" >&2 || true
      fi
    done
  fi
  if [ -n "${REPORTS_DIR:-}" ] && [ -d "$WORK_DIR/reports" ]; then
    mkdir -p "$REPORTS_DIR"
    cp -f "$WORK_DIR/reports/"*.json "$REPORTS_DIR/" 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR" || true
  exit "$rc"
}
trap cleanup EXIT

wait_http_200() {
  local label="$1"
  local url="$2"
  local tries="${3:-120}"
  for _ in $(seq 1 "$tries"); do
    local code
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$url" || true)"
    if [ "$code" = "200" ]; then
      return 0
    fi
    sleep 0.25
  done
  echo "error: timed out waiting for HTTP 200 on $label ($url)" >&2
  return 1
}

wait_http_any() {
  local label="$1"
  local url="$2"
  for _ in $(seq 1 80); do
    if curl -sS --max-time 2 "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "error: timed out waiting for $label ($url)" >&2
  return 1
}

write_node_config() {
  local idx="$1"
  local zone="$2"
  local grpc_port=$((GRPC_BASE + idx))
  local http_port=$((HTTP_BASE + idx))
  local journal_path="$3"
  local cfg_path="$4"
  cat >"$cfg_path" <<EOF
[node]
node_id = "node-${idx}"
zone = "${zone}"
multi_zone = true
default_profile = "full"

[substrate.primary]
adapter = "s3-compatible"
bucket = "strata-primary"
endpoint = "http://127.0.0.1:${S3_PORT}"
region = "us-east-1"
allow_http = true
redundancy = "multi-zone"

[substrate.secondary]
adapter = "s3-compatible"
bucket = "strata-dr"
endpoint = "http://127.0.0.1:${S3_PORT}"
region = "us-east-1"
allow_http = true
redundancy = "multi-zone"

[substrate.log]
adapter = "local-file"
path = "${journal_path}"

[network]
listen_addr = "127.0.0.1:${grpc_port}"
http_listen_addr = "127.0.0.1:${http_port}"
advertise_addr = "127.0.0.1:${grpc_port}"
partition_id = "p0"
namespace = "default"
keyspace = "default"
replicas = ["node-1", "node-2", "node-3"]
initial_owner = "node-1"
enable_auto_membership = true
EOF
}

start_node() {
  local idx="$1"
  local zone="$2"
  local name="strata-chaos-n${idx}-${RUN_ID}"
  local jdir="$WORK_DIR/node-${idx}-journal"
  mkdir -p "$jdir"
  chmod 777 "$jdir"

  if [ "$MODE" = "container" ]; then
    write_node_config "$idx" "$zone" "/var/lib/strata/journal" "$WORK_DIR/node-${idx}.toml"
    chmod 644 "$WORK_DIR/node-${idx}.toml"
    local vf
    vf="$(vol_flag)"
    CONTAINERS+=("$name")
    "$ENGINE" run -d --name "$name" \
      --network host \
      -e AWS_ACCESS_KEY_ID=strata \
      -e AWS_SECRET_ACCESS_KEY=stratapass \
      -e RUST_LOG=info \
      -v "$WORK_DIR/node-${idx}.toml:/etc/strata/node.toml:ro${vf}" \
      -v "$jdir:/var/lib/strata/journal${vf}" \
      "$STRATA_IMAGE" \
      start --config /etc/strata/node.toml >/dev/null
  else
    write_node_config "$idx" "$zone" "$jdir" "$WORK_DIR/node-${idx}.toml"
    AWS_ACCESS_KEY_ID=strata \
    AWS_SECRET_ACCESS_KEY=stratapass \
    RUST_LOG=info \
    "$STRATA_NODE_BIN" start --config "$WORK_DIR/node-${idx}.toml" \
      >"$WORK_DIR/node-${idx}.log" 2>&1 &
    NODE_PIDS[$idx]=$!
  fi
}

sigkill_node() {
  local idx="$1"
  local name="strata-chaos-n${idx}-${RUN_ID}"
  if [ "$MODE" = "container" ]; then
    "$ENGINE" kill -s KILL "$name" >/dev/null
    "$ENGINE" rm -f "$name" >/dev/null 2>&1 || true
  else
    local pid="${NODE_PIDS[$idx]:-0}"
    if [ "$pid" -gt 0 ]; then
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      NODE_PIDS[$idx]=0
    fi
  fi
}

current_owner_idx() {
  local query_http_port="$1"
  local resp
  resp="$(curl -sS -X POST "http://127.0.0.1:${query_http_port}/strata.v1.StrataAdmin/GetRouting" \
    -H 'Content-Type: application/json' \
    -d '{"keyspace":{"namespace":"default","keyspace":"default"}}' || true)"
  python3 -c '
import json, sys
try:
    data = json.loads(sys.argv[1])
    for p in data.get("partitions", []):
        if not p.get("sealed", False):
            addr = p.get("owner_addr", "")
            port = int(addr.rsplit(":", 1)[-1])
            print(port - int(sys.argv[2]))
            sys.exit(0)
except Exception:
    pass
print(0)
' "$resp" "$GRPC_BASE"
}

echo "==> Preparing binaries (mode=$MODE, engine=$ENGINE)"
cargo build --release -p strata-bench
STRATA_BENCH_BIN="$REPO_ROOT/target/release/strata-bench"
if [ "$MODE" = "container" ]; then
  if [ "$SKIP_BUILD" -eq 0 ]; then
    echo "==> Building $STRATA_IMAGE from deploy/Dockerfile"
    "$ENGINE" build -f deploy/Dockerfile -t "$STRATA_IMAGE" "$REPO_ROOT"
  fi
else
  cargo build --release -p stratadb-server --features s3-compatible
  STRATA_NODE_BIN="$REPO_ROOT/target/release/strata-node"
fi

echo "==> [Phase 1] Starting VersityGW S3 emulator + 3-node RF=3 cluster (zero-seed discovery)"
mkdir -p "$WORK_DIR/versity-data/strata-primary" "$WORK_DIR/versity-data/strata-dr" "$WORK_DIR/reports"
chmod 777 "$WORK_DIR/versity-data" "$WORK_DIR/versity-data/strata-primary" "$WORK_DIR/versity-data/strata-dr"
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
  -v "$WORK_DIR/versity-data:/data$(vol_flag)" \
  "$VERSITYGW_IMAGE" \
  --port "127.0.0.1:${S3_PORT}" posix /data >/dev/null
wait_http_any "VersityGW" "http://127.0.0.1:${S3_PORT}/"

# Start followers first so their S3 liveness records are published before initial_owner discovers them (zero-seed PeerDiscovery).
start_node 2 "az-b"
start_node 3 "az-c"
wait_http_200 "node-2 /readyz" "http://127.0.0.1:$((HTTP_BASE + 2))/readyz"
wait_http_200 "node-3 /readyz" "http://127.0.0.1:$((HTTP_BASE + 3))/readyz"
start_node 1 "az-a"
wait_http_200 "node-1 /readyz" "http://127.0.0.1:$((HTTP_BASE + 1))/readyz"

EP1="http://127.0.0.1:$((GRPC_BASE + 1))"
EP2="http://127.0.0.1:$((GRPC_BASE + 2))"
EP3="http://127.0.0.1:$((GRPC_BASE + 3))"
SEEDS="${EP2},${EP3}"

echo "==> [Phase 2] Running OLTP, Query, and Watch fanout benchmarks against 3-node RF=3 cluster"
"$STRATA_BENCH_BIN" --endpoint "$EP1" --additional-endpoints "$SEEDS" \
  --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
  --json-out "$WORK_DIR/reports/oltp.json" \
  oltp --workers 12 --duration-secs "$BENCH_SECS" --warmup-secs 1 --keys 500 --payload-bytes 512

"$STRATA_BENCH_BIN" --endpoint "$EP1" --additional-endpoints "$SEEDS" \
  --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
  --json-out "$WORK_DIR/reports/query.json" \
  query --preload 300 --workers 8 --duration-secs "$BENCH_SECS"

"$STRATA_BENCH_BIN" --endpoint "$EP1" --additional-endpoints "$SEEDS" \
  --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
  --json-out "$WORK_DIR/reports/stream.json" \
  stream --subscribers 8 --writers 2 --duration-secs "$BENCH_SECS"

echo "==> [Phase 3] Chaos: SIGKILL primary owner during active linearizable writes"
READY_FILE="$WORK_DIR/chaos1.ready"
"$STRATA_BENCH_BIN" --endpoint "$EP1" --additional-endpoints "$SEEDS" \
  --json-out "$WORK_DIR/reports/chaos-sigkill.json" \
  verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "sigkill" \
  --verify-timeout-secs 30 --ready-file "$READY_FILE" &
CHAOS_PID=$!

for _ in $(seq 1 80); do
  [ -f "$READY_FILE" ] && break
  sleep 0.25
done
[ -f "$READY_FILE" ] || { echo "error: verify-chaos did not reach READY" >&2; exit 1; }

echo "    -> Sending SIGKILL to node-1 (initial owner)..."
sigkill_node 1

# Wait for RF=3 automatic takeover on node-2 or node-3.
NEW_OWNER=0
for _ in $(seq 1 80); do
  NEW_OWNER="$(current_owner_idx $((HTTP_BASE + 2)))"
  if [ "$NEW_OWNER" = "2" ] || [ "$NEW_OWNER" = "3" ]; then
    break
  fi
  sleep 0.5
done
echo "    -> Automatic RF=3 failover elected node-${NEW_OWNER}"
[ "$NEW_OWNER" = "2" ] || [ "$NEW_OWNER" = "3" ] || {
  echo "error: surviving replica did not take ownership after SIGKILL" >&2
  exit 1
}

wait "$CHAOS_PID"
echo "    -> SIGKILL chaos verification passed (0 lost acknowledged writes, 0 stale reads)"

echo "==> [Phase 4] Cold-boot recovery: wiping node-1 local journal and restarting from S3 + peers"
rm -rf "$WORK_DIR/node-1-journal"/*
start_node 1 "az-a"
wait_http_200 "recovered node-1 /readyz" "http://127.0.0.1:$((HTTP_BASE + 1))/readyz"
echo "    -> node-1 recovered cleanly after full local journal wipe"

echo "==> [Phase 5] Live DrainNode handoff & SplitPartition under active linearizable traffic"
OWNER_BEFORE="$(current_owner_idx $((HTTP_BASE + 2)))"
OWNER_HTTP=$((HTTP_BASE + OWNER_BEFORE))
READY_FILE2="$WORK_DIR/chaos2.ready"
"$STRATA_BENCH_BIN" --endpoint "$EP1" --additional-endpoints "$SEEDS" \
  --json-out "$WORK_DIR/reports/chaos-drain.json" \
  verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "drain" \
  --verify-timeout-secs 30 --ready-file "$READY_FILE2" &
CHAOS2_PID=$!

for _ in $(seq 1 80); do
  [ -f "$READY_FILE2" ] && break
  sleep 0.25
done
[ -f "$READY_FILE2" ] || { echo "error: phase 5 drain verify-chaos did not reach READY" >&2; exit 1; }

echo "    -> Triggering graceful DrainNode on current owner node-${OWNER_BEFORE}..."
curl -fsS -X POST "http://127.0.0.1:${OWNER_HTTP}/strata.v1.StrataAdmin/DrainNode" \
  -H 'Content-Type: application/json' \
  -d "{\"node_id\":\"node-${OWNER_BEFORE}\",\"drain\":true,\"reason\":\"chaos-harness-drain\"}" >/dev/null

wait "$CHAOS2_PID"
echo "    -> DrainNode graceful handoff verification passed (0 lost acknowledged writes, 0 stale reads)"

SPLIT_NODE="$(current_owner_idx $((HTTP_BASE + 1)))"
[ "$SPLIT_NODE" -ge 1 ] && [ "$SPLIT_NODE" -le 3 ] || SPLIT_NODE=3
SPLIT_HTTP=$((HTTP_BASE + SPLIT_NODE))
SPLIT_GRPC="http://127.0.0.1:$((GRPC_BASE + SPLIT_NODE))"
echo "    -> Creating catalog keyspace default/orders on node-${SPLIT_NODE} for live SplitPartition test..."
curl -fsS -X POST "http://127.0.0.1:${SPLIT_HTTP}/strata.v1.StrataAdmin/CreateKeyspace" \
  -H 'Content-Type: application/json' \
  -d '{"spec":{"keyspace":{"namespace":"default","keyspace":"orders"},"key_levels":[{"name":"bucket","level_type":"string"},{"name":"id","level_type":"string"}]},"if_not_exists":true}' >/dev/null

ORDERS_ROUTING="$(curl -fsS -X POST "http://127.0.0.1:${SPLIT_HTTP}/strata.v1.StrataAdmin/GetRouting" \
  -H 'Content-Type: application/json' \
  -d '{"keyspace":{"namespace":"default","keyspace":"orders"}}')"
ORDERS_PID="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["partitions"][0]["partition_id"])' "$ORDERS_ROUTING")"

READY_FILE3="$WORK_DIR/chaos3.ready"
"$STRATA_BENCH_BIN" --endpoint "$SPLIT_GRPC" --additional-endpoints "$EP1,$EP2,$EP3" \
  --keyspace orders \
  --json-out "$WORK_DIR/reports/chaos-split.json" \
  verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "split" \
  --verify-timeout-secs 30 --ready-file "$READY_FILE3" &
CHAOS3_PID=$!

for _ in $(seq 1 80); do
  [ -f "$READY_FILE3" ] && break
  sleep 0.25
done
[ -f "$READY_FILE3" ] || { echo "error: phase 5 split verify-chaos did not reach READY" >&2; exit 1; }

echo "    -> Triggering live SplitPartition on default/orders (${ORDERS_PID})..."
curl -fsS -X POST "http://127.0.0.1:${SPLIT_HTTP}/strata.v1.StrataAdmin/SplitPartition" \
  -H 'Content-Type: application/json' \
  -d "{\"keyspace\":{\"namespace\":\"default\",\"keyspace\":\"orders\"},\"partition_id\":\"${ORDERS_PID}\",\"left_child_id\":\"${ORDERS_PID}-left\",\"right_child_id\":\"${ORDERS_PID}-right\"}" >/dev/null

wait "$CHAOS3_PID"
echo "    -> Live SplitPartition verification passed (0 lost acknowledged writes, 0 stale reads)"
echo "==> ALL 5 CLUSTER INTEGRATION, BENCHMARK, AND CHAOS PHASES PASSED!"
