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

### `is_valid_bearer_token(tok: bytes) -> bool`
Returns `true` iff every byte in `tok` is visible ASCII (`33..=126`), rejecting CRLF header
injection, whitespace, and control characters.

| tok | returns |
| --- | --- |
| "eyJhbGciOiJFUzI1NiJ9.abc.def" | true |
| "bad token" | false |
| "bad\r\nX-Injected: 1" | false |

### `is_safe_redirect(base_url: bytes, target: bytes) -> bool`
Validates a server-supplied redirect target against `base_url`: enforces case-insensitive
`http://`/`https://` schemes, prevents `https://` to `http://` TLS downgrade, rejects userinfo
(`@`), query (`?`), fragment (`#`), whitespace/control chars, and requires matching hostnames.

| base_url | target | returns |
| --- | --- | --- |
| "https://db.internal:7000" | "https://db.internal:7001" | true |
| "https://db.internal:7000" | "HTTPS://DB.INTERNAL:7001" | true |
| "https://db.internal:7000" | "http://db.internal:7001" | false |
| "https://db.internal:7000" | "https://evil.example:7000" | false |
| "https://db.internal:7000" | "https://user@db.internal:7000" | false |
| "http://127.0.0.1:8080" | "file:///etc/passwd" | false |
