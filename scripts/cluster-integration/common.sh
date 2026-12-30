#!/usr/bin/env bash
# Shared container/process lifecycle, config generation, and HTTP-JSON helpers for
# scripts/run-cluster-integration.sh.

is_podman() {
  "$ENGINE" --version 2>/dev/null | grep -qi podman
}

is_rootless_docker() {
  "$ENGINE" info --format '{{.SecurityOptions}}' 2>/dev/null | grep -q rootless
}

vol_rw_opt() {
  if is_podman; then echo ":Z"; else echo ""; fi
}

vol_ro_opt() {
  if is_podman; then echo ":ro,Z"; else echo ":ro"; fi
}

rm_host_dir() {
  local target="$1"
  if [ "$MODE" = "container" ] && is_podman; then
    "$ENGINE" unshare rm -rf "$target" 2>/dev/null || rm -rf "$target" || true
  else
    rm -rf "$target" || true
  fi
}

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

wait_for_file() {
  local path="$1"
  local label="$2"
  local tries="${3:-80}"
  for _ in $(seq 1 "$tries"); do
    [ -f "$path" ] && return 0
    sleep 0.25
  done
  echo "error: timed out waiting for $label ($path)" >&2
  return 1
}

# Writes a strata-node TOML config.
# Args: cfg_path node_id zone profile primary_bucket secondary_bucket s3_endpoint
#       journal_path grpc_listen http_listen advertise_addr replicas_toml
#       initial_owner enable_auto_membership require_degraded_archive protected_archive
write_custom_node_config() {
  local cfg_path="$1"
  local node_id="$2"
  local zone="$3"
  local profile="$4"
  local primary_bucket="$5"
  local secondary_bucket="$6"
  local s3_endpoint="$7"
  local journal_path="$8"
  local grpc_listen="$9"
  local http_listen="${10}"
  local advertise_addr="${11}"
  local replicas_toml="${12}"
  local initial_owner="${13}"
  local enable_auto_membership="${14}"
  local require_degraded_archive="${15}"
  local protected_archive="${16}"

  cat >"$cfg_path" <<EOF
[node]
node_id = "${node_id}"
zone = "${zone}"
multi_zone = true
default_profile = "${profile}"

[substrate.primary]
adapter = "s3-compatible"
bucket = "${primary_bucket}"
endpoint = "${s3_endpoint}"
region = "us-east-1"
allow_http = true
redundancy = "multi-zone"
EOF

  if [ -n "$secondary_bucket" ]; then
    cat >>"$cfg_path" <<EOF

[substrate.secondary]
adapter = "s3-compatible"
bucket = "${secondary_bucket}"
endpoint = "${s3_endpoint}"
region = "us-east-1"
allow_http = true
redundancy = "multi-zone"
EOF
  fi

  if [ -n "$journal_path" ]; then
    cat >>"$cfg_path" <<EOF

[substrate.log]
adapter = "local-file"
path = "${journal_path}"
EOF
  fi

  cat >>"$cfg_path" <<EOF

[network]
listen_addr = "${grpc_listen}"
http_listen_addr = "${http_listen}"
advertise_addr = "${advertise_addr}"
partition_id = "p0"
namespace = "default"
keyspace = "default"
EOF

  if [ -n "$replicas_toml" ]; then
    printf 'replicas = %s\n' "$replicas_toml" >>"$cfg_path"
  fi
  if [ -n "$initial_owner" ]; then
    printf 'initial_owner = "%s"\n' "$initial_owner" >>"$cfg_path"
  fi
  if [ "$enable_auto_membership" = "true" ]; then
    printf 'enable_auto_membership = true\n' >>"$cfg_path"
  fi
  if [ "$require_degraded_archive" = "true" ]; then
    printf 'require_degraded_archive = true\n' >>"$cfg_path"
  fi
  if [ "$protected_archive" = "true" ]; then
    cat >>"$cfg_path" <<EOF

[network.protected_archive]
generation = 1
retention_classes = ["standard"]
EOF
  fi
}

# Starts a node in container (--network host) or process mode.
# Args: tag cfg_path journal_dir (may be empty for stateless)
start_managed_node() {
  local tag="$1"
  local cfg_path="$2"
  local journal_dir="$3"
  local cname="strata-chaos-${tag}-${RUN_ID}"

  if [ "$MODE" = "container" ]; then
    chmod 644 "$cfg_path"
    local ro_opt rw_opt
    ro_opt="$(vol_ro_opt)"
    rw_opt="$(vol_rw_opt)"
    local args=(
      run -d --name "$cname"
      --network host
    )
    if ! is_podman && ! is_rootless_docker; then
      args+=(--user "$(id -u):$(id -g)")
    fi
    args+=(
      -e AWS_ACCESS_KEY_ID=strata
      -e AWS_SECRET_ACCESS_KEY=stratapass
      -e RUST_LOG=info
      -v "${cfg_path}:/etc/strata/node.toml${ro_opt}"
    )
    if [ -n "$journal_dir" ]; then
      mkdir -p "$journal_dir"
      chmod 777 "$journal_dir"
      args+=(-v "${journal_dir}:/var/lib/strata/journal${rw_opt}")
    fi
    CONTAINERS+=("$cname")
    "$ENGINE" "${args[@]}" "$STRATA_IMAGE" start --config /etc/strata/node.toml >/dev/null
  else
    if [ -n "$journal_dir" ]; then
      mkdir -p "$journal_dir"
    fi
    AWS_ACCESS_KEY_ID=strata \
    AWS_SECRET_ACCESS_KEY=stratapass \
    RUST_LOG=info \
    "$STRATA_NODE_BIN" start --config "$cfg_path" \
      >"$WORK_DIR/${tag}.log" 2>&1 &
    MANAGED_PIDS["$tag"]=$!
    PROCESS_LOGS+=("$tag")
  fi
}

sigkill_managed_node() {
  local tag="$1"
  local cname="strata-chaos-${tag}-${RUN_ID}"
  if [ "$MODE" = "container" ]; then
    "$ENGINE" kill -s KILL "$cname" >/dev/null 2>&1 || true
    "$ENGINE" rm -f "$cname" >/dev/null 2>&1 || true
  else
    local pid="${MANAGED_PIDS[$tag]:-0}"
    if [ "$pid" -gt 0 ]; then
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      MANAGED_PIDS["$tag"]=0
    fi
  fi
}

stop_managed_node() {
  local tag="$1"
  local cname="strata-chaos-${tag}-${RUN_ID}"
  if [ "$MODE" = "container" ]; then
    "$ENGINE" rm -f "$cname" >/dev/null 2>&1 || true
  else
    local pid="${MANAGED_PIDS[$tag]:-0}"
    if [ "$pid" -gt 0 ]; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      MANAGED_PIDS["$tag"]=0
    fi
  fi
}

# Sends an HTTP-JSON StrataData/Put and prints the HTTP status code.
# Args: http_port key_prefix key_id doc_json [durability] [max_time_secs]
http_put_doc() {
  local http_port="$1"
  local key_prefix="$2"
  local key_id="$3"
  local doc_json="$4"
  local durability="${5:-}"
  local max_time="${6:-10}"
  local body
  if [ -n "$durability" ]; then
    body="{\"key\":[\"${key_prefix}\",\"${key_id}\"],\"json\":${doc_json},\"durability\":\"${durability}\"}"
  else
    body="{\"key\":[\"${key_prefix}\",\"${key_id}\"],\"json\":${doc_json}}"
  fi
  local code
  code="$(curl -s -o "$WORK_DIR/last-http.json" -w '%{http_code}' --max-time "$max_time" \
    -X POST "http://127.0.0.1:${http_port}/strata.v1.StrataData/Put" \
    -H 'Content-Type: application/json' \
    -d "$body" || true)"
  echo "${code:-000}"
}

# Sends a linearizable StrataData/Get and returns the document's JSON payload on stdout.
http_get_doc_json() {
  local http_port="$1"
  local key_prefix="$2"
  local key_id="$3"
  local resp
  resp="$(curl -fsS --max-time 10 \
    -X POST "http://127.0.0.1:${http_port}/strata.v1.StrataData/Get" \
    -H 'Content-Type: application/json' \
    -d "{\"key\":[\"${key_prefix}\",\"${key_id}\"],\"consistency\":\"LINEARIZABLE\"}")"
  python3 -c '
import json, sys
data = json.loads(sys.argv[1])
doc = data.get("document")
if not doc:
    sys.exit(1)
raw = doc.get("json")
if isinstance(raw, str):
    print(json.dumps(json.loads(raw), sort_keys=True))
else:
    print(json.dumps(raw, sort_keys=True))
' "$resp"
}

# Queries GetRouting for default/default and prints "owner_node_id epoch replica_count owner_addr".
query_routing_summary() {
  local http_port="$1"
  local resp
  resp="$(curl -sS --max-time 4 \
    -X POST "http://127.0.0.1:${http_port}/strata.v1.StrataAdmin/GetRouting" \
    -H 'Content-Type: application/json' \
    -d '{"keyspace":{"namespace":"default","keyspace":"default"}}' || true)"
  python3 -c '
import json, sys
try:
    data = json.loads(sys.argv[1])
    for p in data.get("partitions", []):
        if not p.get("sealed", False):
            owner = p.get("owner_node_id") or "none"
            epoch = int(p.get("epoch", 0))
            replicas = len(p.get("replica_addrs", []))
            addr = p.get("owner_addr") or "none"
            print(f"{owner} {epoch} {replicas} {addr}")
            sys.exit(0)
except Exception:
    pass
print("none 0 0 none")
' "$resp"
}

current_owner_idx() {
  local query_http_port="$1"
  local summary
  summary="$(query_routing_summary "$query_http_port")"
  local addr
  addr="$(awk '{print $4}' <<<"$summary")"
  python3 -c '
import sys
addr = sys.argv[1]
base = int(sys.argv[2])
try:
    port = int(addr.rsplit(":", 1)[-1])
    print(port - base)
except Exception:
    print(0)
' "$addr" "$GRPC_BASE"
}
