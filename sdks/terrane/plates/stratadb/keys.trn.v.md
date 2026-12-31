# stratadb/keys

Byte-identical FoundationDB order-preserving binary key tuple encoder (`specs/formats.md` §2.2,
`KY-01`..`KY-06`) supporting `null`, `bool`, `string`, `bytes`, `int64`, `timestamp`, `uint64`,
`float64` (with `-0.0` normalization and `NaN` rejection), and RFC 9562 `uuid`.

## Permissions
- Only: `alloc`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/math` (allow: `alloc`)
- `std/crypto` (allow: `alloc`)

## Limits
- Wasm size: <= 128 KB
- Memory: <= 2 MB
- Fuel: <= 10,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `encode_key_json(elements_json: bytes) -> KeyEncodeResult`
Encodes a JSON array of typed StrataDB key elements (`[{"type":"string","value":"audio"}, ...]`)
into lowercase hexadecimal canonical tuple bytes. Rejects `NaN`, invalid UUIDs/hex, out-of-range
integers, unknown types, and encoded keys exceeding 1024 bytes.

- When `len(elements_json) == 0`, returns `not result.ok`

### `encode_key_hex(elements_json: bytes) -> bytes`
Convenience wrapper returning lowercase hex bytes for valid `elements_json` or `""` on error.

| elements_json | returns |
| --- | --- |
| "[{\"type\":\"string\",\"value\":\"audio\"},{\"type\":\"int64\",\"value\":42}]" | "02617564696f00152a" |
| "[{\"type\":\"null\"},{\"type\":\"bool\",\"value\":false},{\"type\":\"bool\",\"value\":true}]" | "002627" |
| "[{\"type\":\"bytes\",\"value\":\"010002\"}]" | "010100ff0200" |
| "[{\"type\":\"int64\",\"value\":-1},{\"type\":\"int64\",\"value\":0},{\"type\":\"uint64\",\"value\":\"18446744073709551615\"}]" | "13fe141dffffffffffffffff" |
| "[{\"type\":\"float64\",\"value\":-0.0}]" | "218000000000000000" |
| "[{\"type\":\"float64\",\"value\":\"NaN\"}]" | "" |

### `exclusive_prefix_end(encoded: bytes) -> bytes`
Appends `0xFF` to an encoded prefix tuple to produce the exclusive upper bound for range scans.
- Given `len(encoded) <= 1024`
- Returns `len(result) == len(encoded) + 1`
