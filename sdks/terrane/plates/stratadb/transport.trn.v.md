# stratadb/transport

Connect / HTTP-JSON RPC transport for StrataDB built on `ext/http/client` with automatic OIDC/JWT
401 single-retry refresh, `MOVED`/`NOT_OWNER` redirect following, `429`/`503`/disconnect backoff
retries, automatic RFC 9562 UUIDv7 write idempotency (`I6`), client-side 2 MiB document validation
(`EX-02`), and fail-closed `UNSPECIFIED` enum rejection (`EX-05`).

## Permissions
- Only: `alloc, clock, fs, net, rng`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/time` (allow: `clock`)
- `std/crypto` (allow: `alloc, rng`)
- `ext/http` (allow: `alloc, clock, fs, net, rng`)

## Limits
- Wasm size: <= 448 KB
- Memory: <= 8 MB
- Fuel: <= 50,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `strata_client_new(base_url: bytes, namespace: bytes, keyspace: bytes) -> StrataClient`
Creates a `StrataClient` targeting `base_url` with default `namespace`, `keyspace`,
`max_retries = 3`, and `timeout_ms = 5000`.
- Returns `result.max_retries == 3 and not result.closed`

### `strata_client_with_max_retries(c: StrataClient, max_retries: int) -> StrataClient`
Returns a copy of `c` with retry cap clamped to `[0, 64]`.
- Returns `result.max_retries >= 0 and result.max_retries <= 64`

### `strata_client_with_bearer(c: StrataClient, token: bytes) -> StrataClient`
Returns a copy of `c` configured with static `Authorization: Bearer <token>` header.
- Returns `len(result.bearer_token) == len(token)`

### `strata_client_with_refresh_tokens(c: StrataClient, tokens_json: bytes) -> StrataClient`
Returns a copy of `c` configured with a JSON array of bearer tokens rotated automatically on HTTP
`401 Unauthenticated` (single forced-refresh retry).
- Returns `result.token_idx == 0`

### `strata_client_with_ca_pem(c: StrataClient, ca_pem: bytes) -> StrataClient`
Returns a copy of `c` verifying HTTPS server certificates against custom PEM CA bundle `ca_pem`.
- Returns `len(result.ca_pem) == len(ca_pem)`

### `strata_client_close(c: StrataClient) -> unit`
Marks `c` closed so subsequent RPC calls fail fast with `CLIENT_CLOSED`.
- Returns `c.closed`

### `strata_generate_uuid_v7() -> bytes`
Generates a canonical lowercase 36-character RFC 9562 UUIDv7 string using monotonic/wall time and
CSPRNG random bits.
- Returns `len(result) == 36`

### `strata_enrich_payload(args_json: bytes, default_ns: bytes, default_ks: bytes, add_ks: bool, add_idem: bool, add_ns_only: bool, add_principal: bool) -> bytes`
Injects missing default `keyspace`, `idempotency_key`, `namespace`, or `principal` fields into a
JSON object payload while preserving all caller-supplied fields verbatim.
- Unchecked: `payload normalization helper verified by unit and live conformance suites`

### `strata_post_rpc(c: StrataClient, path: bytes, payload_json: bytes, is_write: bool) -> StrataResult`
Executes `POST <path>` against StrataDB with bearer token CRLF/control-character validation,
automatic 401 token refresh, same-host/no-TLS-downgrade redirect following, retry/backoff on
transient 429/503/connection errors, fail-closed `UNSPECIFIED` enum detection, and strict
`achieved_durability` verification when `is_write` requests `ARCHIVED` durability.
- When `c.closed`, returns `not result.ok`
- Unchecked: `performs live HTTP/HTTPS RPC over net effect; verified by 7-language conformance suites`

### `strata_post_rpc_non_idempotent(c: StrataClient, path: bytes, payload_json: bytes) -> StrataResult`
Executes a non-idempotent write `POST <path>` (such as `DeleteRange`): follows pre-execution
`401` refresh, redirects, and `429` backpressure, enforces `achieved_durability`, and fails
immediately with `outcome_unknown = true` on ambiguous `503` or transport failures without retrying.
- When `c.closed`, returns `not result.ok`
- Unchecked: `performs live HTTP/HTTPS RPC over net effect; verified by 7-language conformance suites`

### `strata_check_put_limits(payload_json: bytes) -> StrataResult`
Validates client-side write constraints (rejecting `ttl_seconds < 1` when present with
`InvalidArgument` and `json` documents exceeding 2 MiB with `LimitExceeded` / `DOCUMENT_TOO_LARGE`).
- Unchecked: `client-side EX-02 and TT-05 limit validator verified by live conformance suites`
