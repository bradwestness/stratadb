# stratadb_site/main

Pure-Terrane Slipform + Tarmac static site generator CLI entrypoint for `stratadb.westness.cc`.

Supports optional CLI flags:
- `--src <dir>` (source directory containing static assets; defaults to `.`)
- `--out <dir>` (output directory; defaults to `dist`)
- `--serve` (after building and link-checking, launches Slipform's zero-Node live-reload preview
  server on `127.0.0.1:<port>`)
- `--port <N>` (preview server port when `--serve` is set; defaults to `8080`)

## Permissions
- Only: `alloc, async, clock, fs, io, net, rng`

## Dependencies
- `std` (allow: `alloc, async, clock, fs, io, net, rng`)
- `ext/browser` (allow: `alloc`)
- `ext/slipform` (allow: `alloc, async, clock, fs, io, net, rng`)

## Limits
- Wasm size: <= 768 KB
- Memory: <= 16 MB
- Fuel: <= 200,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 450
- Overflow: checked

## Behavior

### `join_path(a: bytes, b: bytes) -> bytes`

Joins relative path segments `a` and `b` with a single `/` separator when `a` is non-empty and
does not equal `"."`.

- Returns `len(result) >= len(b)`

| a | b | returns |
| --- | --- | --- |
| "." | "index.html" | "index.html" |
| "dist" | "index.html" | "dist/index.html" |
| "dist/" | "api/index.html" | "dist/api/index.html" |

### `main(args: string) -> int`

Renders `index.html`, `videos/index.html`, `api/index.html`, `sitemap.xml`, audits all internal
links and `#anchor` fragments via `ext/slipform/site_index::ssg_check_links`, writes
`wasm/terrane.boot.mjs`, and copies `tokens.css`, `styles.css`, `components.css`, `robots.txt`,
and `og-image.png` into `--out <dir>` (default `dist`), optionally launching Slipform's live-reload
preview server when `--serve` is passed. Returns `0` on success or `1` on error.

- Returns `result == 0 or result == 1`
