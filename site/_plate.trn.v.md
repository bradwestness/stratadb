# stratadb_site

Pure-Terrane static site generator for **[stratadb.westness.cc](https://stratadb.westness.cc)**
powered by **Slipform** and **Tarmac** (`views/*.trn.{html,xml}`) plus a pure-Terrane browser
WebAssembly controller (`client/`, `Only: alloc, dom`) — zero Node.js and zero hand-written UI JS.

## Permissions
- Only: `alloc, async, clock, fs, io, net, rng, dom`

## Dependencies
- `std` (allow: `alloc, async, clock, fs, io, net, rng`)
- `ext/browser` (allow: `alloc, dom`)
- `ext/slipform` (allow: `alloc, async, clock, fs, io, net, rng`)

## Entrypoint
- `main`

## Limits
- Wasm size: <= 768 KB
- Memory: <= 16 MB
- Fuel: <= 200,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 450
- Overflow: checked
