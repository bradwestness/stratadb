# stratadb/tests/sdk_tests

Pure (`Only: alloc`) native Terrane unit test suite for the `stratadb` SDK covering:
- Client-side AES-256-GCM field encryption (`encrypt_field_json_with_nonce`, `decrypt_field_json`)
  round-trips, AAD binding, key ID mismatch rejection, and invalid key/nonce length rejection
- Key tuple encoding (`encode_key_json`, `exclusive_prefix_end`) and invalid input rejection
- Canonical `FieldNamingPolicy` and `KeyPattern` parsing edge cases
- Error taxonomy (`map_http_error` redirects, `retry_after_ms`, and `PositionExpired`) and
  client-side `TT-05` zero-TTL validation (`strata_check_put_limits`)

## Permissions
- Only: `alloc`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `stratadb` (allow: `alloc`)

## Limits
- Wasm size: <= 192 KB
- Memory: <= 4 MB
- Fuel: <= 10,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Tests

### `test_aes256_gcm_field_encrypt_roundtrip_and_aad() -> bool`
Verifies `encrypt_field_json_with_nonce` seals PII into `$strata_enc`, `decrypt_field_json`
recovers the exact original JSON with matching `key_id` and `aad`, and rejects wrong `aad`,
wrong `key_id`, and non-32-byte keys.

### `test_key_encoding_and_prefix_end() -> bool`
Verifies `encode_key_json` encodes canonical tuples, rejects `NaN` with `InvalidArgument`, and
`exclusive_prefix_end` appends `0xFF`.

### `test_error_redirect_and_retry_after() -> bool`
Verifies `map_http_error` extracts `owner_addr` redirects, `retry_after_ms` metadata, and
`PositionExpired` (`410`).

### `test_put_limits_ttl_validation() -> bool`
Verifies `strata_check_put_limits` rejects `ttl_seconds = 0` (`TT-05`) and negative TTL with
`InvalidArgument` while accepting `ttl_seconds = 60` and omitted TTL.
