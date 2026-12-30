# stratadb_site/main

Pure-Terrane Slipform + Tarmac static site generator CLI entrypoint for `stratadb.westness.cc`.

Supports optional CLI flags:
- `--src <dir>` (source directory containing static assets; defaults to `.`)
- `--out <dir>` (output directory; defaults to `dist`)

## Permissions
- Only: `alloc, io, fs`

## Dependencies
- `std` (allow: `alloc, io, fs`)
- `ext/browser` (allow: `alloc`)

## Limits
- Wasm size: <= 256 KB
- Memory: <= 16 MB
- Fuel: <= 100,000,000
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

Renders `index.html`, `videos/index.html`, `api/index.html`, `sitemap.xml`, writes
`wasm/terrane.boot.mjs`, and copies `tokens.css`, `styles.css`, `components.css`, `robots.txt`,
and `og-image.png` into `--out <dir>` (default `dist`), returning `0` on success or `1` on error.

- Returns `result == 0 or result == 1`
