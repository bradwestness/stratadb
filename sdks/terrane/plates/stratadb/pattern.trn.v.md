# stratadb/pattern

Canonical StrataDB `FieldNamingPolicy` translation (`FN-01`..`FN-04`) and colon-delimited
`KeyPattern` parsing (`QY-02`, `KY-03`) with backslash escapes, `*` wildcards, `0x...` hex byte
literals, and RFC UUID detection.

## Permissions
- Only: `alloc`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)

## Limits
- Wasm size: <= 64 KB
- Memory: <= 1 MB
- Fuel: <= 5,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `translate_field_name(name: bytes, policy: bytes) -> bytes`
Translates identifier `name` according to `policy` (`"camel_case"`, `"snake_case"`,
`"pascal_case"`, or `"exact"`).

| name | policy | returns |
| --- | --- | --- |
| "display_name" | "camel_case" | "displayName" |
| "displayName" | "snake_case" | "display_name" |
| "unit_price_cents" | "pascal_case" | "UnitPriceCents" |
| "Raw_Key-1" | "exact" | "Raw_Key-1" |

### `parse_key_pattern_json(pattern: bytes) -> PatternParseResult`
Parses colon-delimited `pattern` (handling `\` escapes, `*` wildcards, `0x` hex byte literals,
and UUID literals) and returns `PatternParseResult` with `elements_json` (a JSON array of `"*"`
or element type names).
- When `len(pattern) == 0`, returns `result.ok`

### `parse_key_pattern_types(pattern: bytes) -> bytes`
Convenience wrapper returning `elements_json` for valid patterns or `""` on error.

| pattern | returns |
| --- | --- |
| "*:audio:sony:*" | "[\"*\",\"string\",\"string\",\"*\"]" |
| "ns:0x0102:foo\\:bar" | "[\"string\",\"bytes\",\"string\"]" |
| "01947c2a-3f5b-7a10-8000-010203040506" | "[\"uuid\"]" |
| "bad\\" | "" |
