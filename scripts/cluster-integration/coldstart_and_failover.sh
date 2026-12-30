#!/usr/bin/env bash
# Phases 6-8: Stateless scale-to-zero cold start, RF=2 auto-shrink + auto-regrow,
# and degraded RF=1 total disk loss + protected-archive cold takeover.

run_stateless_coldstart_phase() {
  echo "==> [Phase 6] Stateless (memory-object) scale-to-zero cold start over S3"
  local g1=$((GRPC_BASE + 11)) h1=$((HTTP_BASE + 11))
  local g2=$((GRPC_BASE + 12)) h2=$((HTTP_BASE + 12))

  write_custom_node_config \
    "$WORK_DIR/stateless-1.toml" "stateless-1" "az-a" "memory-object" \
    "strata-stateless" "" "http://127.0.0.1:${S3_PORT}" \
    "" "127.0.0.1:${g1}" "127.0.0.1:${h1}" "127.0.0.1:${g1}" \
    "" "" "false" "false" "false"
  start_managed_node "stateless-1" "$WORK_DIR/stateless-1.toml" ""
  wait_http_200 "stateless-1 /readyz" "http://127.0.0.1:${h1}/readyz"

  local count=25
  echo "    -> Writing ${count} documents to stateless-1 (zero local disk)..."
  for i in $(seq 1 "$count"); do
    local code
    code="$(http_put_doc "$h1" "cold" "k-${i}" "{\"seq\":${i},\"source\":\"stateless-1\"}")"
    [ "$code" = "200" ] || {
      echo "error: stateless-1 Put k-${i} returned HTTP ${code}" >&2
      return 1
    }
  done

  local r1 owner1 epoch1
  r1="$(query_routing_summary "$h1")"
  read -r owner1 epoch1 _ _ <<<"$r1"
  echo "    -> Initial stateless owner=${owner1} epoch=${epoch1}; destroying stateless-1 (SIGKILL)..."
  sigkill_managed_node "stateless-1"

  write_custom_node_config \
    "$WORK_DIR/stateless-2.toml" "stateless-2" "az-b" "memory-object" \
    "strata-stateless" "" "http://127.0.0.1:${S3_PORT}" \
    "" "127.0.0.1:${g2}" "127.0.0.1:${h2}" "127.0.0.1:${g2}" \
    "" "" "false" "false" "false"

  local start_ns end_ns elapsed_ms
  start_ns="$(date +%s%N)"
  start_managed_node "stateless-2" "$WORK_DIR/stateless-2.toml" ""
  wait_http_200 "stateless-2 /readyz" "http://127.0.0.1:${h2}/readyz"
  end_ns="$(date +%s%N)"
  elapsed_ms=$(((end_ns - start_ns) / 1000000))

  local r2 owner2 epoch2
  r2="$(query_routing_summary "$h2")"
  read -r owner2 epoch2 _ _ <<<"$r2"
  echo "    -> Cold-started stateless-2 in ${elapsed_ms} ms (owner=${owner2}, epoch=${epoch2})"
  [ "$owner2" = "stateless-2" ] && [ "$epoch2" -gt "$epoch1" ] || {
    echo "error: expected stateless-2 at epoch > ${epoch1}, got owner=${owner2} epoch=${epoch2}" >&2
    return 1
  }

  for i in $(seq 1 "$count"); do
    local got expected
    got="$(http_get_doc_json "$h2" "cold" "k-${i}")"
    expected="{\"seq\": ${i}, \"source\": \"stateless-1\"}"
    [ "$got" = "$expected" ] || {
      echo "error: cold-start read mismatch for k-${i}: got '${got}', want '${expected}'" >&2
      return 1
    }
  done

  local post_code post_got
  post_code="$(http_put_doc "$h2" "cold" "post-takeover" '{"seq":999,"source":"stateless-2"}')"
  [ "$post_code" = "200" ] || {
    echo "error: post-cold-start Put failed with HTTP ${post_code}" >&2
    return 1
  }
  post_got="$(http_get_doc_json "$h2" "cold" "post-takeover")"
  [ "$post_got" = '{"seq": 999, "source": "stateless-2"}' ] || {
    echo "error: post-cold-start Get mismatch: ${post_got}" >&2
    return 1
  }
  echo "    -> Stateless scale-to-zero cold start verified (RPO 0 across ${count} docs + post-takeover write)"
  stop_managed_node "stateless-2"
}

start_rf2_node() {
  local idx="$1"
  local zone="$2"
  local grpc_port=$((GRPC_BASE + 20 + idx))
  local http_port=$((HTTP_BASE + 20 + idx))
  local jdir="$WORK_DIR/rf2-${idx}-journal"
  local cfg_path="$WORK_DIR/rf2-${idx}.toml"
  local cfg_journal="$jdir"
  [ "$MODE" = "container" ] && cfg_journal="/var/lib/strata/journal"

  write_custom_node_config \
    "$cfg_path" "rf2-${idx}" "$zone" "full" \
    "strata-rf2" "" "http://127.0.0.1:${S3_PORT}" \
    "$cfg_journal" "127.0.0.1:${grpc_port}" "127.0.0.1:${http_port}" \
    "127.0.0.1:${grpc_port}" '["rf2-1", "rf2-2"]' \
    "rf2-1" "true" "false" "false"
  start_managed_node "rf2-${idx}" "$cfg_path" "$jdir"
}

run_rf2_shrink_regrow_phase() {
  echo "==> [Phase 7] RF=2 auto-shrink to degraded RF=1 & auto-regrow to RF=2"
  local h1=$((HTTP_BASE + 21)) h2=$((HTTP_BASE + 22)) h3=$((HTTP_BASE + 23))
  local ep1="http://127.0.0.1:$((GRPC_BASE + 21))"
  local ep2="http://127.0.0.1:$((GRPC_BASE + 22))"

  start_rf2_node 2 "az-b"
  wait_http_200 "rf2-2 /readyz" "http://127.0.0.1:${h2}/readyz"
  start_rf2_node 1 "az-a"
  wait_http_200 "rf2-1 /readyz" "http://127.0.0.1:${h1}/readyz"

  local r_init owner_init epoch_init reps_init
  r_init="$(query_routing_summary "$h1")"
  read -r owner_init epoch_init reps_init _ <<<"$r_init"
  [ "$owner_init" = "rf2-1" ] && [ "$reps_init" = "2" ] || {
    echo "error: expected rf2-1 with 2 replicas, got '${r_init}'" >&2
    return 1
  }

  local ready_file="$WORK_DIR/rf2-chaos.ready"
  "$STRATA_BENCH_BIN" --endpoint "$ep1" --additional-endpoints "$ep2" \
    --json-out "$WORK_DIR/reports/chaos-rf2-shrink.json" \
    verify-chaos --registers 6 --duration-secs "$CHAOS_SECS" --key-prefix "rf2" \
    --verify-timeout-secs 30 --ready-file "$ready_file" &
  local chaos_pid=$!

  wait_for_file "$ready_file" "rf2 verify-chaos READY"
  # Give the 2 s membership reconciliation loop one tick to attach ReconfigPolicy.
  sleep 2.5

  echo "    -> Sending SIGKILL to follower rf2-2 to trigger auto-shrink to degraded RF=1..."
  sigkill_managed_node "rf2-2"

  local shrunk=0 epoch_degraded=0
  for _ in $(seq 1 60); do
    local summary owner ep reps
    summary="$(query_routing_summary "$h1")"
    read -r owner ep reps _ <<<"$summary"
    if [ "$owner" = "rf2-1" ] && [ "$reps" = "1" ] && [ "$ep" -gt "$epoch_init" ]; then
      shrunk=1
      epoch_degraded="$ep"
      break
    fi
    sleep 0.5
  done
  [ "$shrunk" = "1" ] || {
    echo "error: rf2-1 did not auto-shrink to degraded RF=1 after rf2-2 SIGKILL" >&2
    return 1
  }
  echo "    -> rf2-1 auto-shrunk to degraded RF=1 at epoch=${epoch_degraded}"

  wait "$chaos_pid"
  echo "    -> RF=2 -> RF=1 shrink chaos verification passed (0 lost acked writes, 0 stale reads)"

  echo "    -> Starting fresh replacement node rf2-3 (az-c, empty journal) for automatic regrow..."
  start_rf2_node 3 "az-c"
  wait_http_200 "rf2-3 /readyz" "http://127.0.0.1:${h3}/readyz"

  local regrown=0 epoch_healed=0
  for _ in $(seq 1 120); do
    local summary owner ep reps
    summary="$(query_routing_summary "$h1")"
    read -r owner ep reps _ <<<"$summary"
    if [ "$owner" = "rf2-1" ] && [ "$reps" = "2" ] && [ "$ep" -gt "$epoch_degraded" ]; then
      regrown=1
      epoch_healed="$ep"
      break
    fi
    sleep 0.5
  done
  [ "$regrown" = "1" ] || {
    echo "error: rf2-1 did not auto-regrow to RF=2 with rf2-3 within timeout" >&2
    return 1
  }
  echo "    -> rf2-1 auto-regrew to RF=2 at epoch=${epoch_healed}"

  local code got
  code="$(http_put_doc "$h1" "rf2-healed" "check" '{"healed":true}')"
  [ "$code" = "200" ] || {
    echo "error: post-regrow Put failed with HTTP ${code}" >&2
    return 1
  }
  got="$(http_get_doc_json "$h1" "rf2-healed" "check")"
  [ "$got" = '{"healed": true}' ] || {
    echo "error: post-regrow Get mismatch: ${got}" >&2
    return 1
  }
  echo "    -> RF=2 auto-shrink + auto-regrow verified end-to-end"

  stop_managed_node "rf2-1"
  stop_managed_node "rf2-3"
}

run_protected_archive_takeover_phase() {
  echo "==> [Phase 8] Degraded RF=1 total disk loss & protected-archive cold takeover"
  local g1=$((GRPC_BASE + 31)) h1=$((HTTP_BASE + 31))
  local g2=$((GRPC_BASE + 32)) h2=$((HTTP_BASE + 32))
  local j1="$WORK_DIR/arch-1-journal" j2="$WORK_DIR/arch-2-journal"
  local cfg_j1="$j1" cfg_j2="$j2"
  [ "$MODE" = "container" ] && cfg_j1="/var/lib/strata/journal" && cfg_j2="/var/lib/strata/journal"

  write_custom_node_config \
    "$WORK_DIR/arch-1.toml" "arch-1" "az-a" "full" \
    "strata-protected" "" "http://127.0.0.1:${S3_PORT}" \
    "$cfg_j1" "127.0.0.1:${g1}" "127.0.0.1:${h1}" "127.0.0.1:${g1}" \
    '["arch-1"]' "arch-1" "false" "true" "true"
  start_managed_node "arch-1" "$WORK_DIR/arch-1.toml" "$j1"
  wait_http_200 "arch-1 /readyz" "http://127.0.0.1:${h1}/readyz"

  local count=20
  echo "    -> Writing ${count} ARCHIVED documents to RF=1 owner arch-1..."
  for i in $(seq 1 "$count"); do
    local code
    code="$(http_put_doc "$h1" "archive" "doc-${i}" "{\"n\":${i},\"origin\":\"arch-1\"}" "ARCHIVED")"
    [ "$code" = "200" ] || {
      echo "error: arch-1 ARCHIVED Put doc-${i} returned HTTP ${code}" >&2
      return 1
    }
  done

  local r1 epoch1
  r1="$(query_routing_summary "$h1")"
  read -r _ epoch1 _ _ <<<"$r1"

  echo "    -> Simulating total survivor + disk loss (SIGKILL arch-1 & wipe journal)..."
  sigkill_managed_node "arch-1"
  rm_host_dir "$j1"

  echo "    -> Booting cold standby arch-2 (az-b, empty journal) with protected_archive recovery..."
  write_custom_node_config \
    "$WORK_DIR/arch-2.toml" "arch-2" "az-b" "full" \
    "strata-protected" "" "http://127.0.0.1:${S3_PORT}" \
    "$cfg_j2" "127.0.0.1:${g2}" "127.0.0.1:${h2}" "127.0.0.1:${g2}" \
    '["arch-1"]' "arch-1" "false" "true" "true"
  start_managed_node "arch-2" "$WORK_DIR/arch-2.toml" "$j2"
  wait_http_200 "arch-2 /readyz" "http://127.0.0.1:${h2}/readyz"

  local took_over=0 epoch2=0
  for _ in $(seq 1 120); do
    local summary owner ep
    summary="$(query_routing_summary "$h2")"
    read -r owner ep _ _ <<<"$summary"
    if [ "$owner" = "arch-2" ] && [ "$ep" -gt "$epoch1" ]; then
      # Confirm the recovered document store is installed and serving linearizable reads.
      if http_get_doc_json "$h2" "archive" "doc-1" >/dev/null 2>&1; then
        took_over=1
        epoch2="$ep"
        break
      fi
    fi
    sleep 0.5
  done
  [ "$took_over" = "1" ] || {
    echo "error: arch-2 did not complete protected-archive cold takeover after arch-1 loss" >&2
    return 1
  }
  echo "    -> arch-2 completed archive-only STFN fence & replay takeover at epoch=${epoch2}"

  for i in $(seq 1 "$count"); do
    local got expected
    got="$(http_get_doc_json "$h2" "archive" "doc-${i}")"
    expected="{\"n\": ${i}, \"origin\": \"arch-1\"}"
    [ "$got" = "$expected" ] || {
      echo "error: protected-archive read mismatch for doc-${i}: got '${got}', want '${expected}'" >&2
      return 1
    }
  done

  local post_code post_got
  post_code="$(http_put_doc "$h2" "archive" "after-loss" '{"n":999,"origin":"arch-2"}' "ARCHIVED")"
  [ "$post_code" = "200" ] || {
    echo "error: post-takeover ARCHIVED Put on arch-2 failed with HTTP ${post_code}" >&2
    return 1
  }
  post_got="$(http_get_doc_json "$h2" "archive" "after-loss")"
  [ "$post_got" = '{"n": 999, "origin": "arch-2"}' ] || {
    echo "error: post-takeover Get mismatch on arch-2: ${post_got}" >&2
    return 1
  }
  echo "    -> Protected-archive cold takeover verified (RPO 0 across ${count} docs + post-takeover ARCHIVED write)"
  stop_managed_node "arch-2"
}
