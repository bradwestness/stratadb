# stratadb

Pure-Terrane, Z3-verified StrataDB client SDK (`stratadb/keys`, `stratadb/pattern`,
`stratadb/errors`, `stratadb/crypto`, `stratadb/client`) targeting StrataDB's Connect /
HTTP-JSON gateway over `ext/http/client` (TLS 1.3 + HTTP/1.1).

Includes:
- Byte-identical FoundationDB order-preserving hierarchical key tuple encoding (`KY-01`..`KY-06`)
- Canonical `FieldNamingPolicy` translation (`FN-01`..`FN-04`) and `KeyPattern` colon parsing (`QY-02`)
- Full StrataDB HTTP status/reason error taxonomy (`specs/client-behavior.md` §7)
- Client-side AES-256-GCM field encryption (`$strata_enc` envelope via `std/crypto/aes_gcm`)
- Automatic OIDC/JWT 401 refresh retry, redirect following (`MOVED`/`NOT_OWNER`), backoff retries (`429`/`503`/connection drop), client-side 2 MiB document limit check (`EX-02`), and fail-closed `UNSPECIFIED` enum rejection (`EX-05`).

## Permissions
- Only: `alloc, clock, fs, net, rng`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/math` (allow: `alloc`)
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
