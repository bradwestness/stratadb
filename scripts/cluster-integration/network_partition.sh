#!/usr/bin/env bash
# Phase 9: Live container network partition & split-brain fencing (without SIGKILL).
#
# Network topology:
#   - cluster_net: shared bridge connecting net-1, net-2, net-3, and net-vgw (replication + S3)
#   - client_net_{1,2,3}: isolated per-node host-ingress bridges so disconnecting net-1 from
#     cluster_net cuts off ALL IP paths to peers and S3 while keeping net-1's host probe port
#     reachable for direct split-brain & stale-owner fencing assertions.

start_partition_node() {
  local idx="$1"
  local zone="$2"
  local cluster_net="$3"
  local client_net="$4"
  local vgw_alias="$5"
  local grpc_port=$((GRPC_BASE + 40 + idx))
  local http_port=$((HTTP_BASE + 40 + idx))
  local cname="strata-chaos-net${idx}-${RUN_ID}"
  local alias_name="net-${idx}"
  local jdir="$WORK_DIR/net-${idx}-journal"
  local cfg_path="$WORK_DIR/net-${idx}.toml"
  local ro_opt rw_opt
  ro_opt="$(vol_ro_opt)"
  rw_opt="$(vol_rw_opt)"

  mkdir -p "$jdir"
  chmod 777 "$jdir"
  write_custom_node_config \
    "$cfg_path" "$alias_name" "$zone" "full" \
    "strata-netpart" "" "http://${vgw_alias}:9000" \
    "/var/lib/strata/journal" "0.0.0.0:7000" "0.0.0.0:8080" \
    "${alias_name}:7000" '["net-1", "net-2", "net-3"]' \
    "net-1" "true" "false" "false"
  chmod 644 "$cfg_path"

  local user_args=()
  if ! is_podman && ! is_rootless_docker; then
    user_args+=(--user "$(id -u):$(id -g)")
  fi
  CONTAINERS+=("$cname")
  "$ENGINE" create --name "$cname" \
    --network "$client_net" \
    ${user_args[@]+"${user_args[@]}"} \
    -p "127.0.0.1:${grpc_port}:7000" \
    -p "127.0.0.1:${http_port}:8080" \
    -e AWS_ACCESS_KEY_ID=strata \
    -e AWS_SECRET_ACCESS_KEY=stratapass \
    -e RUST_LOG=info \
    -v "${cfg_path}:/etc/strata/node.toml${ro_opt}" \
    -v "${jdir}:/var/lib/strata/journal${rw_opt}" \
    "$STRATA_IMAGE" \
    start --config /etc/strata/node.toml >/dev/null
  "$ENGINE" network connect --alias "$alias_name" "$cluster_net" "$cname" >/dev/null
  "$ENGINE" start "$cname" >/dev/null
}

run_network_partition_phase() {
  if [ "$MODE" != "container" ]; then
    echo "==> [Phase 9] Skipping live network partition phase (requires --mode container)"
    return 0
  fi

  echo "==> [Phase 9] Live network partition & split-brain fencing (container bridge isolation)"
  local cluster_net="strata-pnet-cluster-${RUN_ID}"
  local cnet1="strata-pnet-c1-${RUN_ID}"
  local cnet2="strata-pnet-c2-${RUN_ID}"
  local cnet3="strata-pnet-c3-${RUN_ID}"
  local vgw_name="strata-chaos-netvgw-${RUN_ID}"
  local vgw_alias="net-vgw"
  local vgw_host_port=$((S3_PORT + 1))
  local rw_opt
  rw_opt="$(vol_rw_opt)"

  NETWORKS+=("$cluster_net" "$cnet1" "$cnet2" "$cnet3")
  for net in "$cluster_net" "$cnet1" "$cnet2" "$cnet3"; do
    "$ENGINE" network create "$net" >/dev/null
  done

  mkdir -p "$WORK_DIR/net-versity-data/strata-netpart"
  chmod 777 "$WORK_DIR/net-versity-data" "$WORK_DIR/net-versity-data/strata-netpart"

  local vgw_args=()
  if ! is_podman && ! is_rootless_docker; then
    vgw_args+=(--user "$(id -u):$(id -g)")
  fi
  CONTAINERS+=("$vgw_name")
  "$ENGINE" run -d --name "$vgw_name" \
    --network "$cluster_net" \
    --network-alias "$vgw_alias" \
    -p "127.0.0.1:${vgw_host_port}:9000" \
    ${vgw_args[@]+"${vgw_args[@]}"} \
    -e ROOT_ACCESS_KEY_ID=strata \
    -e ROOT_SECRET_ACCESS_KEY=stratapass \
    -e VGW_OBJECT_LOCK_MODE=flock \
    -v "$WORK_DIR/net-versity-data:/data${rw_opt}" \
    "$VERSITYGW_IMAGE" \
    --port ":9000" posix /data >/dev/null
  wait_http_any "partition VersityGW" "http://127.0.0.1:${vgw_host_port}/"

  local h1=$((HTTP_BASE + 41)) h2=$((HTTP_BASE + 42)) h3=$((HTTP_BASE + 43))
  start_partition_node 2 "az-b" "$cluster_net" "$cnet2" "$vgw_alias"
  start_partition_node 3 "az-c" "$cluster_net" "$cnet3" "$vgw_alias"
  wait_http_200 "net-2 /readyz" "http://127.0.0.1:${h2}/readyz"
  wait_http_200 "net-3 /readyz" "http://127.0.0.1:${h3}/readyz"
  start_partition_node 1 "az-a" "$cluster_net" "$cnet1" "$vgw_alias"
  wait_http_200 "net-1 /readyz" "http://127.0.0.1:${h1}/readyz"

  local count=10
  echo "    -> Writing ${count} baseline registers to net-1 before partition..."
  for i in $(seq 1 "$count"); do
    local code
    code="$(http_put_doc "$h1" "netpart" "r-${i}" "{\"v\":1,\"phase\":\"pre-partition\"}")"
    [ "$code" = "200" ] || {
      echo "error: pre-partition Put r-${i} returned HTTP ${code}: $(cat "$WORK_DIR/last-http.json" 2>/dev/null || true)" >&2
      return 1
    }
  done

  local r_pre epoch_pre
  r_pre="$(query_routing_summary "$h1")"
  read -r _ epoch_pre _ _ <<<"$r_pre"

  echo "    -> Disconnecting net-1 from ${cluster_net} (isolated from peers & S3, still running)..."
  "$ENGINE" network disconnect "$cluster_net" "strata-chaos-net1-${RUN_ID}" >/dev/null

  echo "    -> Probing partitioned net-1 directly (must reject writes, never split-brain)..."
  local split_code
  split_code="$(http_put_doc "$h1" "netpart" "split-brain-probe" '{"v":999}' "" 6)"
  if [ "$split_code" = "200" ]; then
    echo "error: partitioned net-1 falsely acknowledged a split-brain write!" >&2
    return 1
  fi
  echo "    -> Partitioned net-1 refused write as expected (HTTP ${split_code})"

  echo "    -> Waiting for surviving majority (net-2 / net-3) to elect new owner..."
  local new_owner="" new_epoch=0 new_http=0
  for _ in $(seq 1 90); do
    local summary owner ep
    summary="$(query_routing_summary "$h2")"
    read -r owner ep _ _ <<<"$summary"
    if [ "$ep" -gt "$epoch_pre" ] && { [ "$owner" = "net-2" ] || [ "$owner" = "net-3" ]; }; then
      new_owner="$owner"
      new_epoch="$ep"
      if [ "$owner" = "net-2" ]; then new_http="$h2"; else new_http="$h3"; fi
      break
    fi
    sleep 0.5
  done
  [ -n "$new_owner" ] || {
    echo "error: surviving majority did not elect a new owner while net-1 was partitioned" >&2
    return 1
  }
  echo "    -> Surviving majority elected ${new_owner} at epoch=${new_epoch}"

  echo "    -> Verifying all ${count} pre-partition writes & committing post-partition updates on ${new_owner}..."
  for i in $(seq 1 "$count"); do
    local got
    got="$(http_get_doc_json "$new_http" "netpart" "r-${i}")"
    [ "$got" = '{"phase": "pre-partition", "v": 1}' ] || {
      echo "error: pre-partition read mismatch on ${new_owner} for r-${i}: ${got}" >&2
      return 1
    }
    local up_code
    up_code="$(http_put_doc "$new_http" "netpart" "r-${i}" "{\"v\":2,\"phase\":\"during-partition\"}")"
    [ "$up_code" = "200" ] || {
      echo "error: during-partition Put on ${new_owner} for r-${i} returned HTTP ${up_code}" >&2
      return 1
    }
  done

  echo "    -> Reconnecting old owner net-1 to ${cluster_net} and verifying epoch fencing..."
  "$ENGINE" network connect --alias "net-1" "$cluster_net" "strata-chaos-net1-${RUN_ID}" >/dev/null

  local stale_code
  stale_code="$(http_put_doc "$h1" "netpart" "stale-owner-probe" '{"v":666}' "" 6)"
  if [ "$stale_code" = "200" ]; then
    echo "error: reconnected stale owner net-1 accepted a write despite epoch=${new_epoch}!" >&2
    return 1
  fi
  echo "    -> Reconnected stale owner net-1 fenced as expected (HTTP ${stale_code})"

  for i in $(seq 1 "$count"); do
    local got
    got="$(http_get_doc_json "$new_http" "netpart" "r-${i}")"
    [ "$got" = '{"phase": "during-partition", "v": 2}' ] || {
      echo "error: post-reconnect linearizable read mismatch for r-${i}: ${got}" >&2
      return 1
    }
  done
  for rejected_key in "split-brain-probe" "stale-owner-probe"; do
    if http_get_doc_json "$new_http" "netpart" "$rejected_key" >/dev/null 2>&1; then
      echo "error: rejected write '${rejected_key}' unexpectedly materialized on ${new_owner}!" >&2
      return 1
    fi
  done
  echo "    -> Live network partition & split-brain fencing verified (0 split-brain commits, 0 lost writes)"

  for c in "strata-chaos-net1-${RUN_ID}" "strata-chaos-net2-${RUN_ID}" "strata-chaos-net3-${RUN_ID}" "$vgw_name"; do
    "$ENGINE" rm -f "$c" >/dev/null 2>&1 || true
  done
  for net in "$cluster_net" "$cnet1" "$cnet2" "$cnet3"; do
    "$ENGINE" network rm "$net" >/dev/null 2>&1 || true
  done
}
