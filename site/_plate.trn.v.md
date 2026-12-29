# stratadb_site

Pure-Terrane static site generator for **[stratadb.westness.cc](https://stratadb.westness.cc)**
powered by **Slipform** and **Tarmac** (`views/*.trn.{html,xml}`) plus a pure-Terrane browser
WebAssembly controller (`client/`, `Only: alloc, dom`) — zero Node.js and zero hand-written UI JS.

## Permissions
- Only: `alloc, io, fs, dom`

## Dependencies
- `std` (allow: `alloc, io, fs`)
- `ext/browser` (allow: `alloc, dom`)

## Entrypoint
- `main`

## Limits
- Wasm size: <= 256 KB
- Memory: <= 16 MB
- Fuel: <= 100,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 450
- Overflow: checked
