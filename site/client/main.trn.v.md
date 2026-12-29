# stratadb_site_client/main

Pure-Terrane browser WebAssembly controller (`Only: alloc, dom`) replacing `site/site.js`.

## Permissions
- Only: `alloc, dom`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `ext/browser` (allow: `alloc, dom`)

## Limits
- Wasm size: <= 64 KB
- Memory: <= 2 MB
- Fuel: <= 1,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 450
- Overflow: checked

## Behavior

### `parse_speed_hundredths(s: bytes) -> int`

Parses a non-negative decimal speed string (such as `"0.10"`, `"0.18"`, `"0.24"`) into hundredths
clamped to `[0, 100]`.

- Returns `result >= 0 and result <= 100`

| s | returns |
| --- | --- |
| "" | 0 |
| "0.10" | 10 |
| "0.18" | 18 |
| "0.24" | 24 |
| "1.0" | 100 |

### `format_pct1(permille: int) -> bytes`

Formats a scroll progress ratio in permille (`0..=1000`) as a CSS percentage string with one
decimal place (e.g., `"0.0%"`, `"42.5%"`, `"100.0%"`).

- Returns `len(result) >= 4`

| permille | returns |
| --- | --- |
| 0 | "0.0%" |
| 425 | "42.5%" |
| 1000 | "100.0%" |

### `format_parallax_transform(scroll_y: int, speed_hundredths: int) -> bytes`

Computes `clamp(scroll_y * (speed_hundredths / 100) * 0.16, 0, 22)` to `0.1px` precision and
formats `"translate3d(0, <px>px, 0)"`.

- Returns `len(result) >= 20`

| scroll_y | speed_hundredths | returns |
| --- | --- | --- |
| 0 | 24 | "translate3d(0, 0.0px, 0)" |
| 500 | 24 | "translate3d(0, 19.2px, 0)" |
| 2000 | 24 | "translate3d(0, 22.0px, 0)" |

### `mount() -> unit`

Mounts the theme toggle (`#theme-toggle`), clipboard copy buttons (`[data-copy-target]`),
elevation rail progress & scroll-spy, and reduced-motion-aware alpine ridge parallax.

- Unchecked: `browser DOM event listeners, matchMedia, clipboard, and RAF host FFI`
