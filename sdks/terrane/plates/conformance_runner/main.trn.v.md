# conformance_runner/main

Stdio JSON-lines conformance runner entrypoint executing all StrataDB SDK conformance operations
(`configure`, `encode_key`, `field_name`, `parse_pattern`, Data/Query/Feed/Admin RPCs, `close`).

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

## Behavior

### `main(args: string) -> int`
Reads newline-delimited JSON requests from `stdin`, dispatches each request to the `stratadb` SDK,
writes one JSON response line per request to `stdout`, and returns `0` on EOF or `close`.
- Returns `result == 0`
- Unchecked: `interactive stdio JSON-lines event loop; verified end-to-end by crates/strata-conformance`
