#!/usr/bin/env bash
# Phases 1-5: 3-node RF=3 + S3 zero-seed bootstrap, benchmarks, SIGKILL failover,
# cold-boot journal-wipe recovery, DrainNode handoff, and live SplitPartition.

start_rf3_node() {
  local idx="$1"
  local zone="$2"
  local grpc_port=$((GRPC_BASE + idx))
  local http_port=$((HTTP_BASE + idx))
  local jdir="$WORK_DIR/node-${idx}-journal"
  local cfg_path="$WORK_DIR/node-${idx}.toml"
  local cfg_journal="$jdir"
  [ "$MODE" = "container" ] && cfg_journal="/var/lib/strata/journal"

  write_custom_node_config \
    "$cfg_path" "node-${idx}" "$zone" "full" \
    "strata-primary" "strata-dr" "http://127.0.0.1:${S3_PORT}" \
    "$cfg_journal" "127.0.0.1:${grpc_port}" "127.0.0.1:${http_port}" \
    "127.0.0.1:${grpc_port}" '["node-1", "node-2", "node-3"]' \
    "node-1" "true" "false" "false"
  start_managed_node "n${idx}" "$cfg_path" "$jdir"
}

run_rf3_phases() {
  echo "==> [Phase 1] Starting 3-node RF=3 cluster (zero-seed discovery over S3)"
  # Start followers first so their S3 liveness records are published before initial_owner discovers them.
  start_rf3_node 2 "az-b"
  start_rf3_node 3 "az-c"
  wait_http_200 "node-2 /readyz" "http://127.0.0.1:$((HTTP_BASE + 2))/readyz"
  wait_http_200 "node-3 /readyz" "http://127.0.0.1:$((HTTP_BASE + 3))/readyz"
  start_rf3_node 1 "az-a"
  wait_http_200 "node-1 /readyz" "http://127.0.0.1:$((HTTP_BASE + 1))/readyz"

  local ep1="http://127.0.0.1:$((GRPC_BASE + 1))"
  local ep2="http://127.0.0.1:$((GRPC_BASE + 2))"
  local ep3="http://127.0.0.1:$((GRPC_BASE + 3))"
  local seeds="${ep2},${ep3}"

  echo "==> [Phase 2] Running OLTP, Query, and Watch fanout benchmarks against 3-node RF=3 cluster"
  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$seeds" \
    --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
    --json-out "$WORK_DIR/reports/oltp.json" \
    oltp --workers 12 --duration-secs "$BENCH_SECS" --warmup-secs 1 --keys 500 --payload-bytes 512

  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$seeds" \
    --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
    --json-out "$WORK_DIR/reports/query.json" \
    query --preload 300 --workers 8 --duration-secs "$BENCH_SECS"

  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$seeds" \
    --metrics-url "http://127.0.0.1:$((HTTP_BASE + 1))/metrics" \
    --json-out "$WORK_DIR/reports/stream.json" \
    stream --subscribers 8 --writers 2 --duration-secs "$BENCH_SECS"

  echo "==> [Phase 3] Chaos: SIGKILL primary owner during active linearizable writes"
  local ready_file="$WORK_DIR/chaos1.ready"
  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$seeds" \
    --json-out "$WORK_DIR/reports/chaos-sigkill.json" \
    verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "sigkill" \
    --verify-timeout-secs 30 --ready-file "$ready_file" &
  local chaos_pid=$!

  wait_for_file "$ready_file" "verify-chaos READY"

  echo "    -> Sending SIGKILL to node-1 (initial owner)..."
  sigkill_managed_node "n1"

  local new_owner=0
  for _ in $(seq 1 80); do
    new_owner="$(current_owner_idx $((HTTP_BASE + 2)))"
    if [ "$new_owner" = "2" ] || [ "$new_owner" = "3" ]; then
      break
    fi
    sleep 0.5
  done
  echo "    -> Automatic RF=3 failover elected node-${new_owner}"
  [ "$new_owner" = "2" ] || [ "$new_owner" = "3" ] || {
    echo "error: surviving replica did not take ownership after SIGKILL" >&2
    return 1
  }

  wait "$chaos_pid"
  echo "    -> SIGKILL chaos verification passed (0 lost acknowledged writes, 0 stale reads)"

  echo "==> [Phase 4] Cold-boot recovery: wiping node-1 local journal and restarting from S3 + peers"
  rm_host_dir "$WORK_DIR/node-1-journal"
  mkdir -p "$WORK_DIR/node-1-journal"
  start_rf3_node 1 "az-a"
  wait_http_200 "recovered node-1 /readyz" "http://127.0.0.1:$((HTTP_BASE + 1))/readyz"
  echo "    -> node-1 recovered cleanly after full local journal wipe"

  echo "==> [Phase 5] Live DrainNode handoff & SplitPartition under active linearizable traffic"
  local owner_before owner_http ready_file2 chaos2_pid
  owner_before="$(current_owner_idx $((HTTP_BASE + 2)))"
  owner_http=$((HTTP_BASE + owner_before))
  ready_file2="$WORK_DIR/chaos2.ready"
  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$seeds" \
    --json-out "$WORK_DIR/reports/chaos-drain.json" \
    verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "drain" \
    --verify-timeout-secs 30 --ready-file "$ready_file2" &
  chaos2_pid=$!

  wait_for_file "$ready_file2" "phase 5 drain verify-chaos READY"

  echo "    -> Triggering graceful DrainNode on current owner node-${owner_before}..."
  curl -fsS -X POST "http://127.0.0.1:${owner_http}/strata.v1.StrataAdmin/DrainNode" \
    -H 'Content-Type: application/json' \
    -d "{\"node_id\":\"node-${owner_before}\",\"drain\":true,\"reason\":\"chaos-harness-drain\"}" >/dev/null

  wait "$chaos2_pid"
  echo "    -> DrainNode graceful handoff verification passed (0 lost acknowledged writes, 0 stale reads)"

  local split_node split_http split_grpc orders_routing orders_pid ready_file3 chaos3_pid
  split_node="$(current_owner_idx $((HTTP_BASE + 1)))"
  [ "$split_node" -ge 1 ] && [ "$split_node" -le 3 ] || split_node=3
  split_http=$((HTTP_BASE + split_node))
  split_grpc="http://127.0.0.1:$((GRPC_BASE + split_node))"
  echo "    -> Creating catalog keyspace default/orders on node-${split_node} for live SplitPartition test..."
  curl -fsS -X POST "http://127.0.0.1:${split_http}/strata.v1.StrataAdmin/CreateKeyspace" \
    -H 'Content-Type: application/json' \
    -d '{"spec":{"keyspace":{"namespace":"default","keyspace":"orders"},"key_levels":[{"name":"bucket","level_type":"string"},{"name":"id","level_type":"string"}]},"if_not_exists":true}' >/dev/null

  orders_routing="$(curl -fsS -X POST "http://127.0.0.1:${split_http}/strata.v1.StrataAdmin/GetRouting" \
    -H 'Content-Type: application/json' \
    -d '{"keyspace":{"namespace":"default","keyspace":"orders"}}')"
  orders_pid="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["partitions"][0]["partition_id"])' "$orders_routing")"

  ready_file3="$WORK_DIR/chaos3.ready"
  "$STRATA_BENCH_BIN" --endpoint "$split_grpc" --additional-endpoints "$ep1,$ep2,$ep3" \
    --keyspace orders \
    --json-out "$WORK_DIR/reports/chaos-split.json" \
    verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "split" \
    --verify-timeout-secs 30 --ready-file "$ready_file3" &
  chaos3_pid=$!

  wait_for_file "$ready_file3" "phase 5 split verify-chaos READY"

  echo "    -> Triggering live SplitPartition on default/orders (${orders_pid})..."
  curl -fsS -X POST "http://127.0.0.1:${split_http}/strata.v1.StrataAdmin/SplitPartition" \
    -H 'Content-Type: application/json' \
    -d "{\"keyspace\":{\"namespace\":\"default\",\"keyspace\":\"orders\"},\"partition_id\":\"${orders_pid}\",\"left_child_id\":\"${orders_pid}-left\",\"right_child_id\":\"${orders_pid}-right\"}" >/dev/null

  wait "$chaos3_pid"
  echo "    -> Live SplitPartition verification passed (0 lost acknowledged writes, 0 stale reads)"

  stop_managed_node "n1"
  stop_managed_node "n2"
  stop_managed_node "n3"
}
