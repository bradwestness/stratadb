# conformance_runner

Thin stdio JSON-lines conformance runner (`specs/conformance.md` §1.3) driving the pure-Terrane
`stratadb` SDK against `crates/strata-conformance` live `RunningNode` + `FaultProxy` matrices.

## Permissions
- Only: `alloc, clock, fs, io, net, rng`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/io` (allow: `alloc, io`)
- `std/crypto` (allow: `alloc`)
- `stratadb` (allow: `alloc, clock, fs, net, rng`)

## Limits
- Wasm size: <= 512 KB
- Memory: <= 16 MB
- Fuel: <= 100,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked
