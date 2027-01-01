# `stratadb` (Terrane Plate SDK)

Pure-Terrane, Z3-verified client SDK for [StrataDB](https://stratadb.westness.cc), distributed as an
OCI Plate (`ghcr.io/bradwestness/stratadb-terrane`) with strict least-privilege capability
confinement (`Only: alloc, clock, fs, net, rng` — zero console `io` in the library Plate).

## Features

- **Byte-identical canonical key tuple codec (`stratadb/keys`)** — FoundationDB order-preserving
  encoding (`KY-01`..`KY-06`, `specs/formats.md` §2.2) across `null`, `bool`, `string`, `bytes`,
  `int64`, `timestamp`, `uint64`, `float64` (normalizing `-0.0` and rejecting `NaN`), and RFC 9562
  `uuid`, plus `exclusive_prefix_end`, proved with Z3.
- **Canonical naming & key patterns (`stratadb/pattern`)** — `FieldNamingPolicy` (`FN-01`..`FN-04`)
  and colon-delimited `KeyPattern` parsing (`QY-02`, `KY-03`).
- **Opt-in client-side AES-256-GCM field encryption (`stratadb/crypto`)** — Seals sensitive JSON
  fields into the standard `$strata_enc` envelope using pure-Terrane `std/crypto/aes_gcm` and OS
  CSPRNG nonces (`std/crypto/rand`) with AAD binding.
- **Full Connect / HTTP-JSON + TLS 1.3 RPC client (`stratadb/transport`, `stratadb/client`)** —
  Automatic OIDC/JWT `401` single-retry token refresh, `MOVED`/`NOT_OWNER` redirect following,
  `429`/`503`/disconnect backoff retries, automatic RFC 9562 UUIDv7 write idempotency (`I6`),
  client-side `2 MiB` document & `TT-05` TTL checks, and fail-closed `UNSPECIFIED` enum rejection
  across Data, Query (`History`, `GetAsOf`, `Aggregate`, `Watch`), Change Feed, and Admin RPCs.

## Pull & Use as an OCI Plate

```bash
# Pull the BLAKE3-verified Plate into your local Terrane OCI cache
terrane plate pull ghcr.io/bradwestness/stratadb-terrane:1.0.0-rc.1
```

Declare it in your Plate's `_plate.trn.v.md`:

```markdown
## Dependencies
- `stratadb` (allow: `alloc, clock, fs, net, rng`)
```

```lisp
(use stratadb/transport as tr)
(use stratadb/client as cli)

(let c0 (call tr::strata_client_new "http://127.0.0.1:8080" "default" "products"))
(let c1 (call tr::strata_client_with_bearer c0 my_jwt))
(let put_res (call cli::strata_put c1 "{\"key\":[\"electronics\",\"sku-1\"],\"json\":{\"title\":\"Studio Mic\",\"price\":199}}"))
(let get_res (call cli::strata_get c1 "{\"key\":[\"electronics\",\"sku-1\"]}"))
```

## Verify, Test & Run Conformance Locally

```bash
# Verify all 7 VerifiedMark specs with Z3 + executable example tables
cd sdks/terrane
terrane verify plates
terrane lint plates
terrane test plates
terrane plate inspect stratadb --plates-dir plates

# Run all three live 7-language conformance matrices against a real StrataDB node
cd ../..
cargo test -p strata-conformance --test auth_conformance_matrix -- --nocapture
cargo test -p strata-conformance --test cross_language_matrix -- --nocapture
cargo test -p strata-conformance --test query_admin_stream_matrix -- --nocapture
```
