#!/usr/bin/env bash
# Additional S3-compatible emulator certification helpers sourced by scripts/certify-emulators.sh:
#   - RustFS (Apache-2.0 Rust S3 server: full 64 MiB OS1-OS11 + fault proxy + live strata-node E2E)
#   - SeaweedFS (distributed S3 gateway: full 64 MiB OS1-OS11 + fault proxy)
#   - Garage v2.2.0 (verifies fast-fail OS1 rejection on S3 clones lacking If-None-Match: *)

# Creates a bucket on an S3-compatible endpoint using minimal AWS SigV4 (zero extra deps).
create_s3_bucket_sigv4() {
  local host="$1"
  local bucket="$2"
  local access_key="$3"
  local secret_key="$4"
  local region="${5:-us-east-1}"

  python3 - "$host" "$bucket" "$access_key" "$secret_key" "$region" <<'PY'
import datetime, hashlib, hmac, sys, urllib.error, urllib.request

host, bucket, access_key, secret_key, region = sys.argv[1:6]
service = "s3"
now = datetime.datetime.now(datetime.timezone.utc)
amz_date = now.strftime("%Y%m%dT%H%M%SZ")
date_stamp = now.strftime("%Y%m%d")
payload_hash = hashlib.sha256(b"").hexdigest()
canonical_headers = (
    f"host:{host}\n"
    f"x-amz-content-sha256:{payload_hash}\n"
    f"x-amz-date:{amz_date}\n"
)
signed_headers = "host;x-amz-content-sha256;x-amz-date"
canonical_request = f"PUT\n/{bucket}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
scope = f"{date_stamp}/{region}/{service}/aws4_request"
sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical_request.encode()).hexdigest()}"
def sign(key, msg): return hmac.new(key, msg.encode(), hashlib.sha256).digest()
k = sign(sign(sign(sign(("AWS4" + secret_key).encode(), date_stamp), region), service), "aws4_request")
sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
auth = f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
req = urllib.request.Request(
    f"http://{host}/{bucket}",
    method="PUT",
    headers={
        "Host": host,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": auth,
    },
)
try:
    with urllib.request.urlopen(req, timeout=10) as resp:
        if resp.status not in (200, 201, 204):
            raise RuntimeError(f"unexpected bucket create status {resp.status}")
except urllib.error.HTTPError as e:
    if e.code != 409:
        raise
PY
}

certify_rustfs() {
  echo "==> [rustfs] Starting RustFS ($RUSTFS_IMAGE) on 127.0.0.1:$RUSTFS_PORT"
  local name="strata-cert-rustfs-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${RUSTFS_PORT}:9000" \
    -e RUSTFS_ACCESS_KEY=strataadmin \
    -e RUSTFS_SECRET_KEY=stratapass123 \
    "$RUSTFS_IMAGE" \
    /data >/dev/null

  wait_http_2xx "RustFS" "http://127.0.0.1:${RUSTFS_PORT}/health"
  create_s3_bucket_sigv4 "127.0.0.1:${RUSTFS_PORT}" "strata-test" "strataadmin" "stratapass123"
  create_s3_bucket_sigv4 "127.0.0.1:${RUSTFS_PORT}" "strata-node-e2e" "strataadmin" "stratapass123"

  local store_query="endpoint=http://127.0.0.1:${RUSTFS_PORT}&region=us-east-1&allow_http=true&redundancy=single-zone"
  local store_url="s3://strata-test?$store_query"

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  "$STRATA_CLI" check-substrate --store "$store_url" --full-size

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  "$STRATA_CLI" init --store "$store_url" --output "$WORK_DIR/rustfs-strata.toml"

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    s3_compatible_live_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_fault_proxy \
    s3_compatible_fault_proxy_verifies_indeterminate_retries_and_truncation -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  run_stateless_node_coldstart_e2e "rustfs" "s3://strata-node-e2e?$store_query" 17410 18410
}

certify_seaweedfs() {
  echo "==> [seaweedfs] Starting SeaweedFS ($SEAWEEDFS_IMAGE) on 127.0.0.1:$SEAWEEDFS_PORT"
  local cfg="$WORK_DIR/seaweedfs-s3.json"
  cat > "$cfg" <<'EOF'
{
  "identities": [
    {
      "name": "strata",
      "credentials": [
        { "accessKey": "strataadmin", "secretKey": "stratapass123" }
      ],
      "actions": ["Admin", "Read", "List", "Tagging", "Write"]
    }
  ]
}
EOF

  local cfg_mount="$cfg:/etc/seaweedfs/s3.json:ro"
  if is_podman; then
    cfg_mount="$cfg:/etc/seaweedfs/s3.json:ro,Z"
  fi

  local name="strata-cert-seaweedfs-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${SEAWEEDFS_PORT}:8333" \
    -v "$cfg_mount" \
    "$SEAWEEDFS_IMAGE" \
    server -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json -volume.max=100 >/dev/null

  wait_http "SeaweedFS" "http://127.0.0.1:${SEAWEEDFS_PORT}/"
  # Wait briefly for filer/master readiness behind the S3 gateway.
  local bucket_ready=0
  local last_err=""
  for _ in $(seq 1 40); do
    if last_err="$(create_s3_bucket_sigv4 "127.0.0.1:${SEAWEEDFS_PORT}" "strata-test" "strataadmin" "stratapass123" 2>&1)"; then
      bucket_ready=1
      break
    fi
    sleep 0.25
  done
  if [ "$bucket_ready" -ne 1 ]; then
    echo "error: timed out creating SeaweedFS bucket strata-test: $last_err" >&2
    return 1
  fi

  local store_url="s3://strata-test?endpoint=http://127.0.0.1:${SEAWEEDFS_PORT}&region=us-east-1&allow_http=true&redundancy=single-zone"

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  "$STRATA_CLI" check-substrate --store "$store_url" --full-size

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  "$STRATA_CLI" init --store "$store_url" --output "$WORK_DIR/seaweedfs-strata.toml"

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    s3_compatible_live_emulator_passes_full_64mib_os1_through_os11 -- --ignored --nocapture

  AWS_ACCESS_KEY_ID=strataadmin \
  AWS_SECRET_ACCESS_KEY=stratapass123 \
  STRATA_TEST_S3_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_fault_proxy \
    s3_compatible_fault_proxy_verifies_indeterminate_retries_and_truncation -- --ignored --nocapture
}

certify_garage() {
  echo "==> [garage] Starting Garage ($GARAGE_IMAGE) on 127.0.0.1:$GARAGE_PORT (verifying OS1 gap detection)"
  local cfg="$WORK_DIR/garage.toml"
  cat > "$cfg" <<'EOF'
metadata_dir = "/tmp/meta"
data_dir = "/tmp/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "[::]:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

[s3_api]
s3_region = "us-east-1"
api_bind_addr = "[::]:3900"
root_domain = ".s3.garage.localhost"
EOF

  local cfg_mount="$cfg:/etc/garage.toml:ro"
  if is_podman; then
    cfg_mount="$cfg:/etc/garage.toml:ro,Z"
  fi

  local name="strata-cert-garage-$RUN_ID"
  CONTAINERS+=("$name")
  "$ENGINE" run -d --name "$name" \
    -p "127.0.0.1:${GARAGE_PORT}:3900" \
    -v "$cfg_mount" \
    "$GARAGE_IMAGE" >/dev/null

  local garage_ready=0
  local node_id=""
  local status_out=""
  for _ in $(seq 1 40); do
    if status_out="$("$ENGINE" exec "$name" /garage status 2>&1)"; then
      node_id="$(printf '%s\n' "$status_out" | awk '/NO ROLE ASSIGNED/{print $1; exit}')"
      if [ -n "$node_id" ]; then
        garage_ready=1
        break
      fi
    fi
    sleep 0.25
  done
  if [ "$garage_ready" -ne 1 ] || [ -z "$node_id" ]; then
    echo "error: timed out waiting for Garage node ID from /garage status" >&2
    printf '%s\n' "$status_out" >&2
    return 1
  fi

  local key_out ak sk
  "$ENGINE" exec "$name" /garage layout assign -z dc1 -c 1G "$node_id" >/dev/null
  "$ENGINE" exec "$name" /garage layout apply --version 1 >/dev/null
  "$ENGINE" exec "$name" /garage bucket create strata-test >/dev/null
  key_out="$("$ENGINE" exec "$name" /garage key create strata-key)"
  ak="$(printf '%s\n' "$key_out" | awk '/Key ID:/{print $3}')"
  sk="$(printf '%s\n' "$key_out" | awk '/Secret key:/{print $3}')"
  if [ -z "$ak" ] || [ -z "$sk" ]; then
    echo "error: failed to parse Garage access/secret key from key create output" >&2
    return 1
  fi
  "$ENGINE" exec "$name" /garage bucket allow --read --write --owner strata-test --key strata-key >/dev/null

  wait_http "Garage S3" "http://127.0.0.1:${GARAGE_PORT}/"

  local store_url="s3://strata-test?endpoint=http://127.0.0.1:${GARAGE_PORT}&region=us-east-1&allow_http=true&redundancy=single-zone"

  AWS_ACCESS_KEY_ID="$ak" \
  AWS_SECRET_ACCESS_KEY="$sk" \
  STRATA_TEST_S3_NONCOMPLIANT_URL="$store_url" \
  cargo test -p stratadb-cloud --features all-clouds --test emulator_live \
    s3_noncompliant_emulator_rejected_at_os1 -- --ignored --nocapture
}
