# stratadb/client

High-level StrataDB Data, Query, Change Feed, and Admin RPC client built on `stratadb/transport`.
Provides idiomatic pure-Terrane methods for CRUD, JSON Patch, Batch, Scan, Explain, Snapshot,
Time-Travel (`History`, `GetAsOf`), `Aggregate`, `Watch`, Change Feed (`EnsureConsumer`,
`Subscribe`, `Checkpoint`, `GetCheckpoints`, `ConsumePull`, `ConsumeAck`, `ConsumeNack`,
`ConsumeExtendLease`, `ConsumeRelease`), and Keyspace/Consumer Admin lifecycle.

## Permissions
- Only: `alloc, clock, fs, net, rng`

## Dependencies
- `std/core` (allow: `pure`)
- `std/alloc` (allow: `alloc`)
- `std/json` (allow: `alloc`)
- `std/time` (allow: `clock`)
- `std/crypto` (allow: `alloc, rng`)
- `ext/http` (allow: `alloc, clock, fs, net, rng`)

## Limits
- Wasm size: <= 448 KB
- Memory: <= 8 MB
- Fuel: <= 50,000,000
- Max fn params: <= 10
- Max fn branches: <= 35
- Max file lines: <= 500
- Overflow: checked

## Behavior

### `strata_health(c: stratadb/transport::StrataClient) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/Health`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get_routing(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/GetRouting`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_describe_keyspace(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/DescribeKeyspace`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_put(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Validates client-side TTL and 2 MiB limits (`EX-02`), injects default keyspace + UUIDv7
idempotency key (`I6`), and calls `/strata.v1.StrataData/Put`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/Get` (supports both live `Get` and time-travel `as_of_micros`).
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get_many(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/GetMany`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_patch(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Injects default keyspace + UUIDv7 idempotency key and calls `/strata.v1.StrataData/Patch`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_delete(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Injects default keyspace + UUIDv7 idempotency key and calls `/strata.v1.StrataData/Delete`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_delete_range(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Injects default keyspace and calls `/strata.v1.StrataData/DeleteRange` with `achieved_durability` verification.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_batch(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Injects default keyspace + UUIDv7 idempotency key and calls `/strata.v1.StrataData/Batch`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_scan(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/Scan`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_explain(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/Explain` (failing closed on `UNSPECIFIED` enum values).
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_snapshot(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/Snapshot`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_history(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/History`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_aggregate(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataData/Aggregate`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_watch(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/Watch`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_ensure_consumer(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/EnsureConsumer`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_subscribe(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/Subscribe`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_checkpoint(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/Checkpoint`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get_checkpoints(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/GetCheckpoints`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_create_keyspace(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/CreateKeyspace`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_list_keyspaces(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/ListKeyspaces`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_drop_keyspace(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/DropKeyspace`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_undrop_keyspace(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/UndropKeyspace`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_list_consumers(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/ListConsumers`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_drop_consumer(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/DropConsumer`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get_index_advice(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/GetIndexAdvice`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_set_upgrade_gate(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/SetUpgradeGate`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_get_upgrade_gate(c: stratadb/transport::StrataClient) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataAdmin/GetUpgradeGate`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_consume_pull(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/ConsumePull` for brokerless competing-consumer dispatch (`KEY_STICKY` or `UNORDERED`).
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_consume_ack(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/ConsumeAck`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_consume_nack(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/ConsumeNack`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_consume_extend_lease(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/ConsumeExtendLease`.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_consume_release(c: stratadb/transport::StrataClient, args_json: bytes) -> stratadb/transport::StrataResult`
Calls `/strata.v1.StrataFeed/ConsumeRelease` for graceful KEDA scale-in lease handoff.
- When `c.closed`, returns `not result.ok`
- Unchecked: `live RPC over net effect; covered by 7-language conformance suite`

### `strata_select_eventual_endpoint(route_json: bytes, zone: bytes) -> bytes`
Selects the preferred endpoint URL for an `EVENTUAL` read from a serialized `PartitionRoute` JSON
object (`owner_addr`, `owner_zone`, `replica_addrs`, `replica_zones`): prefers a replica whose
`replica_zones[i] == zone`, then `owner_addr` if `owner_zone == zone`, then `replica_addrs[0]`,
then `owner_addr`.
- Unchecked: `pure JSON route selector verified by SDK tests`
