# stratadb/errors

Canonical language-neutral StrataDB SDK error taxonomy (`specs/client-behavior.md` §7) mapping
HTTP status codes and JSON error envelopes (`reason`, `message`, `retry_after_ms`, `moved`,
`not_owner`, `metadata`) to structured `StrataError` records.

## Permissions
- Only: `alloc`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)

## Limits
- Wasm size: <= 64 KB
- Memory: <= 1 MB
- Fuel: <= 5,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `map_http_error(status: int, body: bytes, attempts: int) -> StrataError`
Maps HTTP status `status` and response `body` to a canonical `StrataError` with `kind`, `reason`,
`message`, `retry_after_ms` (`-1` if absent), and `redirect_endpoint` (`""` if absent).

- Returns `result.attempts == attempts`

### `map_http_error_kind(status: int, body: bytes) -> bytes`
Convenience helper returning only the canonical error kind string for `status` and `body`.

| status | body | returns |
| --- | --- | --- |
| 401 | "{\"reason\":\"UNAUTHENTICATED\",\"message\":\"missing\"}" | "Unauthenticated" |
| 403 | "{\"reason\":\"PERMISSION_DENIED\",\"message\":\"denied\"}" | "PermissionDenied" |
| 409 | "{\"reason\":\"IDEMPOTENCY_CONFLICT\",\"message\":\"dup\"}" | "IdempotencyConflict" |
| 409 | "{\"reason\":\"VERSION_CONFLICT\",\"message\":\"stale\"}" | "VersionConflict" |
| 409 | "{\"reason\":\"CONDITION_FAILED\",\"message\":\"cond\"}" | "ConditionFailed" |
| 412 | "{\"reason\":\"CONDITION_FAILED\",\"message\":\"cond\"}" | "ConditionFailed" |
| 404 | "{\"reason\":\"KEYSPACE_DROPPED\",\"message\":\"gone\"}" | "KeyspaceDropped" |
| 400 | "{\"reason\":\"LIMIT_EXCEEDED\",\"message\":\"big\"}" | "LimitExceeded" |
| 429 | "{\"reason\":\"RATE_LIMITED\",\"retry_after_ms\":15}" | "RateLimited" |
| 503 | "{\"reason\":\"OVERLOADED\",\"retry_after_ms\":20}" | "Unavailable" |
