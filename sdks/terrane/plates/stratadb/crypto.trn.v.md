# stratadb/crypto

Opt-in client-side AES-256-GCM field encryption (`specs/client-behavior.md`) backed by pure-Terrane
`std/crypto/aes_gcm` and `std/crypto/rand`, producing the standard `$strata_enc` JSON envelope
compatible with StrataDB's TypeScript, Python, Go, .NET, and JVM SDKs.

## Permissions
- Only: `alloc, rng`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/crypto` (allow: `alloc, rng`)

## Limits
- Wasm size: <= 96 KB
- Memory: <= 2 MB
- Fuel: <= 10,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `encrypt_field_json_with_nonce(key_id: bytes, raw_key32: bytes, nonce12: bytes, value_json: bytes, aad: bytes) -> CryptoResult`
Pure deterministic AES-256-GCM field encryption using caller-supplied 12-byte `nonce12` (intended
for deterministic simulation and unit tests; production callers should use `encrypt_field_json`).
- When `len(raw_key32) != 32 or len(nonce12) != 12`, returns `not result.ok`

### `encrypt_field_json(key_id: bytes, raw_key32: bytes, value_json: bytes, aad: bytes) -> CryptoResult`
Encrypts `value_json` under 32-byte AES-256 key `raw_key32` with a fresh 96-bit CSPRNG nonce and
optional `aad`, returning a JSON envelope `{"$strata_enc":{"alg":"AES-256-GCM","key_id":...,"nonce_hex":...,"ciphertext_hex":...}}`.
- When `len(raw_key32) != 32`, returns `not result.ok`

### `decrypt_field_json(key_id: bytes, raw_key32: bytes, envelope_json: bytes, aad: bytes) -> CryptoResult`
Authenticates and decrypts a `$strata_enc` JSON envelope verifying `key_id`, `aad`, and the
128-bit GCM authentication tag, returning the original plaintext JSON in `result.data`.
- When `len(raw_key32) != 32`, returns `not result.ok`
