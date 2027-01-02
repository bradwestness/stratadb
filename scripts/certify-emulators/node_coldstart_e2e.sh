#!/usr/bin/env bash
# End-to-end live `strata-node` stateless `memory-object` cold-start & RPO-0 recovery check.
# Sourced by scripts/certify-emulators.sh to verify live database workloads against cloud
# emulators (Azurite, RustFS, etc.), not just raw ObjectStore trait calls.

run_stateless_node_coldstart_e2e() {
  local label="$1"
  local store_url="$2"
  local grpc_port="$3"
  local http_port="$4"

  echo "==> [${label}] Running live strata-node memory-object cold-start RPO 0 E2E"
  local log1="$WORK_DIR/${label}-node1.log"
  local log2="$WORK_DIR/${label}-node2.log"

  ACTIVE_NODE_LOG="$log1"
  "$STRATA_NODE" start \
    --store-url "$store_url" \
    --profile memory-object \
    --node-id "${label}-node-1" \
    --zone az-a \
    --listen-addr "127.0.0.1:${grpc_port}" \
    --http-addr "127.0.0.1:${http_port}" >"$log1" 2>&1 &
  local pid1=$!
  NODE_PIDS=("$pid1")

  local ready=0
  for _ in $(seq 1 80); do
    if curl -fsS "http://127.0.0.1:${http_port}/readyz" >/dev/null 2>&1; then
      ready=1
      break
    fi
    if ! kill -0 "$pid1" 2>/dev/null; then
      break
    fi
    sleep 0.25
  done
  if [ "$ready" -ne 1 ]; then
    echo "error: ${label} node-1 failed to become ready" >&2
    tail -n 40 "$log1" >&2 || true
    kill -TERM "$pid1" 2>/dev/null || true
    wait "$pid1" 2>/dev/null || true
    NODE_PIDS=()
    ACTIVE_NODE_LOG=""
    return 1
  fi

  # Phase 1: Write 20 documents via StrataClient (Python SDK) and verify Get & Scan on node-1.
  PYTHONPATH="$REPO_ROOT/sdks/python" python3 - "$http_port" <<'PY'
import sys
from stratadb import StrataClient

with StrataClient(f"http://127.0.0.1:{sys.argv[1]}", namespace="default", keyspace="default") as client:
    ks = client.keyspace("default")
    for i in range(20):
        ks.put(["acme", f"ord-{i:04d}"], {"seq": i, "status": "created"})
    docs = list(ks.scan("acme:*"))
    assert len(docs) == 20, f"expected 20 docs on node-1, got {len(docs)}"
PY

  # Graceful stop (scale-to-zero / pod replacement).
  kill -TERM "$pid1"
  wait "$pid1" || true
  NODE_PIDS=()
  ACTIVE_NODE_LOG=""

  # Phase 2: Cold-start fresh node-2 against the exact same cloud bucket/container.
  ACTIVE_NODE_LOG="$log2"
  "$STRATA_NODE" start \
    --store-url "$store_url" \
    --profile memory-object \
    --node-id "${label}-node-2" \
    --zone az-b \
    --listen-addr "127.0.0.1:$((grpc_port + 1))" \
    --http-addr "127.0.0.1:$((http_port + 1))" >"$log2" 2>&1 &
  local pid2=$!
  NODE_PIDS=("$pid2")

  ready=0
  for _ in $(seq 1 80); do
    if curl -fsS "http://127.0.0.1:$((http_port + 1))/readyz" >/dev/null 2>&1; then
      ready=1
      break
    fi
    if ! kill -0 "$pid2" 2>/dev/null; then
      break
    fi
    sleep 0.25
  done
  if [ "$ready" -ne 1 ]; then
    echo "error: ${label} node-2 failed to become ready" >&2
    tail -n 40 "$log2" >&2 || true
    kill -TERM "$pid2" 2>/dev/null || true
    wait "$pid2" 2>/dev/null || true
    NODE_PIDS=()
    ACTIVE_NODE_LOG=""
    return 1
  fi

  # Verify all 20 documents survived cold boot with RPO 0, then write 5 more on node-2.
  PYTHONPATH="$REPO_ROOT/sdks/python" python3 - "$((http_port + 1))" <<'PY'
import sys
from stratadb import StrataClient

with StrataClient(f"http://127.0.0.1:{sys.argv[1]}", namespace="default", keyspace="default") as client:
    ks = client.keyspace("default")
    for i in range(20):
        got = ks.get(["acme", f"ord-{i:04d}"])
        assert got is not None, f"missing doc ord-{i:04d} after cold start"
        assert got.value == {"seq": i, "status": "created"}, f"corrupt doc {i}: {got.value}"
    for i in range(20, 25):
        ks.put(["acme", f"ord-{i:04d}"], {"seq": i, "status": "post-coldstart"})
    docs = list(ks.scan("acme:*"))
    assert len(docs) == 25, f"expected 25 docs after node-2 writes, got {len(docs)}"
PY

  kill -TERM "$pid2"
  wait "$pid2" || true
  NODE_PIDS=()
  ACTIVE_NODE_LOG=""
  echo "==> [${label}] Live strata-node cold-start RPO 0 E2E passed (20 recovered + 5 post-recovery)"
}
