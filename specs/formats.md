# StrataDB Storage & Coordination Formats

Authoritative specification of byte layouts, key encoding, journal and archive framing, SSTable files, object-store paths, and JSON coordination records.

## 1. Conventions & Limits

- **Byte order:** Little-endian for framed binary headers, lengths, and CRCs (`STLE`, `STJC`, `STJK`, `STJX`, `STSG`, `STFN`, SST). Order-preserving keys (`strata-keys`) and the full-profile journal payload carried by STLE v3 use big-endian fields.
- **Checksums:** Fields named `crc32c` use Castagnoli CRC32C (`0x1EDC6F41`). The STSG `total_crc32` field uses IEEE CRC-32.
- **Identifiers:**
  - `cluster_generation`: unsigned `u64` (starts at `1`; incremented on cold restore).
  - `keyspace_id`: unsigned `u32` (never `0`; assigned monotonically via create-only claim objects).
  - `partition_id`: unsigned `u64` (rendered as 16 lowercase hex digits in paths and JSON, e.g. `0000000000000001`). The server also accepts portable textual head IDs, including `p0`. These heads use binary ID zero in partition-specific segment namespaces.
  - `node_id`: ASCII `[a-z0-9][a-z0-9._-]{0,62}`. Configured explicitly (required for stateless nodes without a local data directory) or generated once into `node.json` on disk.
  - `node_epoch`: strictly monotonic `u64` incremented on every node process start and bumped by peers during takeover.
- **Object path grammar:** Path segments built by the engine use lowercase ASCII `[a-z0-9_.-]`, with a literal uppercase `T` in UTC catalog buckets. The `filesystem` adapter rejects Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`) and path traversal (`..`). User key strings accept any valid UTF-8 and are never embedded directly into object paths.
- **Version tokens & conditional writes:** Records use `ObjectStore` `VersionToken`s and error classes (`AlreadyExists`, `Precondition`, `Indeterminate`). Every conditional update MUST change the serialized bytes (e.g., via monotonic `updated_at_ms = max(prev + 1, wall_clock_ms)` or `head_version` / `state_version` bumps) so content-derived ETags on object stores like S3 never repeat across distinct versions.
- **JSON forward compatibility:** Every coordination, catalog, manifest, and liveness JSON record MUST ignore unknown fields on deserialize (never `#[serde(deny_unknown_fields)]`) so rolling upgrades can introduce fields safely. Unknown enum variants in coordination records fail closed where required by [protocol.md](protocol.md).
- **Hard size bounds:**
  - Encoded key (including 4-byte `keyspace_id` prefix): max `1024` bytes (`1 KiB`).
  - Single document UTF-8 JSON payload: max `2 MiB` (`2,097,152` bytes).
  - Single `Batch` / log entry payload: max `8 MiB` (`8,388,608` bytes), max `100` operations per batch.
  - Key levels per keyspace: `1..=16`.
  - Keyspace qualified name `{namespace}/{keyspace}`: max `202` bytes; segments match `[a-z][a-z0-9_]{0,62}`. Internal keyspaces append `.{index}`, `.leases.{consumer}`, or `.deadletter.{consumer}`.

---

## 2. Order-Preserving Key Encoding (`strata-keys`)

Every stored key in memtables, SSTs, log entries, and range bounds begins with the 4-byte big-endian `keyspace_id` followed by concatenated FoundationDB-style tagged tuple elements. Unsigned lexicographic byte comparison (`Ord` on `[u8]`) equals tuple ordering across all levels.

### 2.1 Stored Key Wire Layout

```text
stored_key := be_u32(keyspace_id) || elem_0 || elem_1 || ... || elem_{k-1}
```

SDKs and wire requests omit `keyspace_id` from user-facing `Key` objects; the server and routing layer prepend `be_u32(keyspace_id)`.

### 2.2 Element Type Tags

| Type | Tag byte(s) | Encoding & Ordering |
|---|---|---|
| `null` | `0x00` | No payload. Sorts before all non-null values. Allowed only on `nullable` levels. |
| `bytes` | `0x01` | Raw bytes with every `0x00` byte escaped as `0x00 0xFF`, terminated by `0x00`. |
| `string` | `0x02` | Valid UTF-8 bytes with every `0x00` escaped as `0x00 0xFF`, terminated by `0x00`. |
| `int64` | `0x0C`..`0x1C` | Variable-length signed big-endian integer (FDB `0x14` = zero; positive `0x15`..`0x1C` for 1..8 significant bytes; negative `0x0C`..`0x13` with bitwise-inverted payload of 1..8 bytes). Also stores UTC microsecond timestamps (`i64` since Unix epoch). |
| `uint64` | `0x14`..`0x1C` | Non-negative `int64` encoding for values `0..=i64::MAX`, or `0x1D` + 8-byte big-endian for values `> i64::MAX` (optional StrataDB extension; `int64` is preferred for cross-language SDK portability). |
| `float64` | `0x21` | IEEE 754 `f64` big-endian with sign-flip transform: if negative (`bit 63 == 1`), flip all 64 bits; if positive (`bit 63 == 0`), flip bit 63. `NaN` is rejected; `-0.0` is canonicalized to `+0.0`. |
| `bool` | `0x26` / `0x27` | `0x26` = `false`, `0x27` = `true`. No payload. |
| `uuid` | `0x30` | 16 raw bytes in RFC 9562 network (big-endian) byte order. UUIDv7 values sort chronologically. |

### 2.3 Reserved Internal Key Namespaces (`0xFE` / `0xFF`)

Keys whose first byte immediately after `be_u32(keyspace_id)` is `0xFE` or `0xFF` are reserved for engine-internal metadata and sort strictly after all user keys:

| Prefix after `keyspace_id` | Scope | Purpose |
|---|---|---|
| `0xFE 0x01 || idempotency_key_bytes` | Keyspace-level (or `group_prefix \|\| 0xFE 0x01 \|\| key` for group-local durability) | Durable idempotency record stored in SSTs so retries survive restarts, splits, and flushes inside the 5-minute window. |
| `0xFE 0x10 || be_u64(source_partition_id)` | Index keyspace | Index maintainer checkpoint record (`{"position": u64, "sourceEpoch": u64}`) stored inside the index keyspace itself. |
| `0xFF` | Reserved | Sentinel / exclusive upper-bound ceiling. |

Group-level idempotency keys (`group_prefix || 0xFE || idempotency_key`) stay colocated inside the transaction group so they move automatically with the group during partition splits without scanning or copying across siblings.

### 2.4 Prefix & Skip-Scan Range Math

- **Contiguous prefix `[start, end)`:** `start = encode_prefix(ks_id, e_0..e_m)`; `end = exclusive_end(start)` (increment the last non-`0xFF` byte and truncate trailing `0xFF` bytes; `None` means unbounded).
- **Wildcard skip-scan & cardinality fallback:** For a pattern containing wildcards (`*`) before exact levels (e.g. `storefront/products` pattern `*:audio:sony:*:wh1000xm5`), the iterator seeks to the next distinct value at the wildcard level `v_i`, jumps directly to `prefix || v_i || exact_suffix`, yields matches, and advances past `exclusive_end(prefix || v_i || exact_suffix)` without scanning intervening keys. If a leading wildcard has high cardinality and the skip-scan exceeds its consecutive empty-seek cutoff (default `64` empty seeks without yielding a match), the executor automatically falls back to a sequential prefix scan over the enclosing range and reports the fallback in `Explain`.

---

## 3. Binary Log, Journal & Archive Formats

STLE frames carry a versioned payload. The full-profile archive wraps the stored journal payload in STLE v3 without changing its bytes. Archive segments preserve complete STLE frames verbatim.

### 3.1 Log Entry Frame (`STLE`)

```text
Offset  Size  Field
0       4     magic            "STLE" (0x53 0x54 0x4C 0x45)
4       1     version          1 (v1); 2 reserved for TTL; 3 (full-profile journal)
5       1     kind             1=Write, 2=Barrier, 3=Seal(Split), 4=Noop, 5=ProfileSeal
6       2     flags            bit 0: zstd compressed payload; bit 1: staged A5 (v3 only); bits 2..15: 0
8       8     partition_id     u64 LE
16      8     epoch            u64 LE
24      8     position         u64 LE (1-based monotonic sequence per partition)
32      8     hlc_us           u64 LE (commit HLC timestamp, microseconds)
40      8     prev_epoch       u64 LE (epoch of position - 1; 0 for position 1)
48      4     payload_len      u32 LE (<= 8 MiB)
52      4     header_crc32c    u32 LE (CRC32C over bytes 0..52)
56      N     payload          payload_len bytes (uncompressed or zstd)
56+N    4     payload_crc32c   u32 LE (CRC32C over payload bytes)
```

Total header + trailer overhead: `60` bytes.

An STLE v3 frame with the staged A5 flag carries durable journal bytes awaiting publication. Archive readers require the uploader's recorded activation and expose the frame only when that upload epoch's `owner_history.last_position` in the pinned head or its checkpoints covers the frame position. Unflagged frames use the existing activation checks. Readers must support this flag before writers place staged frames in shared segments.

#### STLE v1 Entry Kind Payloads

1. **`Write` (kind = 1):**
   - `payload_version: u8` (`1` = standard; `2` = adds per-op `reason`, `ttl_mode`, `ttl_s`, `expires_at_us`)
   - `idempotency_key_len: u16` + UTF-8 bytes (0..=128 bytes; empty if none)
   - `request_fingerprint: [u8; 32]` (BLAKE3 or SHA-256 of canonical mutation request; all zeroes if unused — enables strict `IDEMPOTENCY_CONFLICT` detection on mismatched retries)
   - `op_count: u16` followed by `op_count` operations:
     - `op_kind: u8` (`1=Put`, `2=Patch`, `3=Delete`)
     - `key_len: u16` + encoded `stored_key`
     - `new_doc_len: u32` + UTF-8 JSON bytes (`0` for `Delete`)
     - `old_doc_len: u32` + UTF-8 JSON bytes (always present for `Delete` of existing key; present for `Put`/`Patch` when keyspace `feed_images == NEW_AND_OLD` and previous doc existed)
     - *(v2 only)* `reason: u8` (`1=Write`, `2=Expired`, `3=Evicted`), `ttl_mode: u8` (`0=Default`, `1=Never`, `2=Duration`), `ttl_s: u32`, `expires_at_us: u64` (`0` = never).
2. **`Barrier` (kind = 2):**
   - `reason: u8` (`1=EpochStart`, `2=Shrink`, `3=SplitChildStart`, `4=ProfileSwitchStart`)
   - `lineage_seal_position: u64` (parent's seal position for reason 3, or old log's `ProfileSeal` position for reason 4; `0` otherwise)
   - `parent_partition_id: u64` (`0` unless reason 3)
3. **`Seal` / Split Seal (kind = 3):**
   - `split_key_len: u16` + encoded split boundary key (group boundary)
   - `left_child_id: u64`, `right_child_id: u64`
   - `child_epoch: u64` (`parent_epoch + 1`)
4. **`Noop` (kind = 4):** Empty payload. Reserved; owners write no `Noop` in v1.
5. **`ProfileSeal` (kind = 5):**
   - `from_profile: u8` (`1=object`, `2=memory-object`, `3=full`)
   - `to_profile: u8`
   - `switch_epoch: u64`

#### STLE v3 Full-Profile Journal Payloads

The header and checksums use the same layout as v1, with `version = 3`. The flags field is zero for ordinary journal frames and has bit 1 set for staged A5 frames. The payload is the exact tagged journal `LogRecord`:

- **Barrier (`kind = 2`)** carries tag `0x01` followed by the eight-byte big-endian activation epoch, equal to the frame epoch. Its frame `hlc_us` is zero.
- **Write (`kind = 1`)** carries tag `0x02` followed by the encoded `DocLogRecord`. The frame `hlc_us` equals the record's update timestamp in microseconds.

A `DocLogRecord` starts with `record_version: u8` (`1` = standard; `2` = adds per-mutation `delete_reason` and `expiry` TTL metadata), `request_kind: u8` (1=Put, 2=Patch, 3=Delete, 4=Batch), `updated_at_micros: i64`, `request_fingerprint: u64`, an optional idempotency key (`u16` byte length followed by UTF-8 bytes, length zero when absent), and `mutation_count: u16`. The mutations follow in request order. Each starts with the mutation kind (`u8`) and stored key (`u16` length followed by key bytes):

| Kind | Fields after stored key |
| --- | --- |
| 1 (Put) | New JSON, `has_previous: u8` (0 or 1), and the previous snapshot if present |
| 2 (Patch) | New JSON and previous snapshot |
| 3 (Delete) | Previous snapshot |
| 4 (NoopDelete) | None |

JSON fields have a `u32` byte length followed by the original UTF-8 document bytes. A previous snapshot is JSON followed by `epoch: u64`, `position: u64`, and `updated_at_micros: i64`. Multi-byte fields in the journal payload are big-endian.

Replay v3 in position order using the journal codec. After validating the frame, reconstruct a journal entry from its epoch, position, and complete payload. Decode the tag with `LogRecord::decode` and decode writes with `DocLogRecord::decode`. The document codec preserves before-images, operation order, and idempotency metadata.

### 3.2 Node-Wide Local Journal (`FormattedJournal` / `NodeJournal`)

A single shared append-only segmented journal per node serves all hosted partitions. Each active batch uses one group-commit `fdatasync` for the record data, followed by durable publication of the confirmed end.

- **Directory layout:**
  - `journal/seg-{seq:012}.open` — the active shared segment.
  - `journal/seg-{seq:012}.end` — the active segment's durable confirmed-end marker.
  - `journal/seg-{seq:012}.log` — sealed shared segments (target roll size `64 MiB`).
  - `journal/bases.bin` — durable per-partition base & truncation table, replaced atomically via write → `fsync` → rename → dir-`fsync` before the trimmer deletes any old segment.
  - `journal/promises/{partition_id:020}.bin` — durable per-partition promise and minimum witness point. Persist the promise before answering `Promise` / `Append`. A partition with no valid promise record has **no state**, even if journal entries exist for it (prevents a wiped node from rejoining a quorum and violating `I3`).
  - `node.json` — persisted `node_id` (if generated) and strictly monotonic `node_epoch` bumped on every boot.

#### Shared Segment Header

A 32-byte header starts each shared segment.

```text
Offset  Size  Field
0       8     magic          "STNJSEG1"
8       2     version        1 (u16 LE)
10      2     flags          bit 0: sealed (u16 LE)
12      8     sequence       nonzero u64 LE, matches the segment filename
20      4     index_crc32c   u32 LE (copy of the sealed STJX footer checksum)
24      4     reserved       0
28      4     crc32c         u32 LE (over bytes 0..28)
```

The record area begins at offset 32 and interleaves `STJC` controls, `STJK` recovery checkpoints, and unflagged `STLE` v3 entries. Under the journal directory lock, the writer streams the segment into a private staging directory, makes the file read-only, and syncs its data and metadata. It checks the namespace again, then creates the canonical name by linking the synced file descriptor. Durable publication and recovery require Linux with procfs and a filesystem that supports hard links and directory sync. Restore tools that modify a live journal use the same directory lock and treat sealed files as immutable.

If a link reports an error and the canonical name resolves to the synced inode, the writer proceeds with finalization. An uncertain link result preserves staging and returns a confirmation handle. Finalization removes the staging link and syncs the pinned staging directory. It verifies the final file's length, bytes, and identity, syncs the file and journal directory, and rechecks the namespace and verified file version. A confirmation handle repeats finalization under the original directory lock. A new write reconciles leftover staging before checking for an existing sequence.

Legacy recovery rejects duplicate sequences and checks each segment header against its filename before reclaiming files. Shared recovery validates the namespace and the `STJX` v2 index under the directory lock. It reconciles staging, syncs the file and directory, and checks that the canonical name still refers to the validated file. Partition replay checks each selected record's checksum and partition identity and each extent's position bounds and digest. Replay publishes the recovered state after the visit succeeds.

#### Active Segment Confirmed End

An active segment has zero flags and a zero `index_crc32c`. The directory lock covers active creation, append and recovery. The standalone sealed writer refuses to replace an active file. A surviving marker can be reconciled during standalone restore of a sequence required by a committed trim. Creation publishes a marker at offset 32 before publishing the empty active segment so recovery can finish an interrupted creation.

Provision the journal directory before opening an active segment. For the journal directory and each newly created ancestor, sync its parent directory to persist the new entry before any active open or append acknowledgment. Syncing the journal directory persists entries inside it. Durability of the journal directory's own name depends on its parent.

```text
Offset  Size  Field
0       8     magic          "STNJEND1"
8       8     sequence       nonzero u64 LE, matches the segment filename
16      8     confirmed_end  u64 LE, exclusive byte offset in the active file
24      4     crc32c         u32 LE (over bytes 0..24)
```

After syncing the appended records, the writer syncs a fresh marker in the private staging directory, renames it over the previous marker and syncs both directories before acknowledging the batch. An uncertain append faults the handle until reopen.

The active format additionally requires a filesystem configuration with crash-atomic rename from the private staging directory into the journal directory. A crash during replacement, including before either directory sync completes, must leave the canonical `.end` name referring to either the previous durable marker or the newly synced marker. A crash during initial marker publication may leave the name absent or referring to the synced empty marker.

The filesystem and storage stack must keep all synced bytes below the confirmed end readable and unchanged if a crash or power loss interrupts an append or the truncation of an unconfirmed tail. The confirmed end can fall within a sector, so either operation can touch a sector that also holds confirmed bytes.

Reopen validates the active header and every record through the confirmed end before modifying the file. A missing or invalid marker for an existing file, a truncated confirmed prefix, or any invalid record within that prefix prevents recovery. Bytes beyond the confirmed end belong to an unconfirmed append and are discarded even if some frames are complete. This keeps failed writeback from turning cache-visible bytes into confirmed records. Reopen syncs the file and directory before exposing the confirmed prefix. Legacy recovery refuses directories with an active file or confirmed-end marker.

#### Active Segment Rotation

The active writer checks both the configured record-byte limit and the sealed index's extent limit before writing a batch. A continuation of the last partition's run uses the existing extent. Reopen derives the extent count from the confirmed records.

Rotation holds the journal directory lock, reconciles leftover staging, and streams only the confirmed records to the sealed writer for the same sequence. Before publishing the sealed name, it syncs the journal directory and rechecks the confirmed-end marker. This persists a visible marker left by an interrupted append. Rotation uses the sealed writer's staging and create-only publication, then checks every sealed extent. While the active file exists, rotation compares the sealed record area with the exact confirmed active bytes. It syncs the sealed file and journal directory before unlinking the active file. It syncs that removal before unlinking and syncing removal of the confirmed-end marker.

Retry with the same sequence after an interrupted rotation. If the sealed name is absent, rotation streams the active prefix again. If the sealed name exists, rotation verifies the sealed file and reconciles any remaining active file and marker. A marker left after removal of the active file must match the sealed record-area end. Durable sealed recovery refuses a sequence while its active file or confirmed-end marker exists. Open the next active sequence after rotation finishes.

Ordinary rotation reports a capacity error when an older active prefix has more runs than a sealed index supports. Quiesce the journal and call `seal_active_segment_split` with the active sequence and the last sequence in the reserved range. The split packs the active outputs first, then assigns any displaced sealed successors to consecutive sequences in their original order. A sealed successor beyond the occupied range keeps its sequence. The split reports the required last sequence before publishing or moving any sealed file if the reservation is the wrong size.

The `.shared-journal-split` intent contains magic `STNJSPL2` followed by the active sequence, last active output sequence, last reserved sequence, confirmed-end offset, pending relocation source, and pending relocation destination. It stores those fields as little-endian `u64` values in that order. A little-endian `u32` stores the CRC32C of the preceding 56 bytes. Both relocation fields are zero when no move is pending.

The split persists the intent before changing sealed files and moves displaced successors in descending sequence order. Each move rewrites the sequence in the sealed header, verifies the destination against the source, and syncs the destination before unlinking the original. It syncs that removal before durably advancing the relocation cursor. Once relocation is complete, the split verifies each active output against its slice of the confirmed bytes. Both active files are retained until all outputs have been verified and synced, with the same unlink order as ordinary rotation.

Shared journal entry points refuse access while the intent exists. Retry with the same range and byte limit after an interruption. The split removes and syncs the intent after retiring the active files. Resume journal use with an unused sequence after the existing sealed segments.

After a committed trim, a split retry without an intent that would extend the suffix watermark requires a consecutive sealed range through its last output and prior rotation of any earlier active segment.

#### Node-Wide Segment Ownership

`NodeJournal` holds the directory lock from startup through append and rotation. It accepts batches spanning multiple partitions and rolls before writing a batch that would exceed the active byte or extent limit. A batch that cannot fit in an empty segment fails before rotation. If rotation fails after it starts changing files, reopen before continuing.

The full-profile shared journal adapter binds each numeric slot to its authoritative partition name using `journal/partition-{partition_id:020}.id`. The file contains eight bytes of magic `STNJID01`, a little-endian `u64` partition ID, the UTF-8 name, and a little-endian CRC32C over preceding bytes. Startup confirms the exact binding before opening a partition handle. The first binding is a create-only publication for a slot with no existing records or promise. It follows durable creation of the `promises` directory and first segment. Any published binding requires the existing promise directory and at least one segment file. Legacy recovery rejects shared partition bindings.

A bound slot may have no promise file during first-promise bootstrap. In that case, its confirmed history may contain only resets to the default log point. Startup reports corruption if it finds any other record without the slot's promise.

Reopen checks the retained sealed sequences for gaps, completes rotation if the last sealed sequence still has active artifacts, and opens the active successor. Recovery validates the already published sealed copy even if its record area exceeds the current active byte limit. The configured limit applies when opening the active segment. An active sequence without a sealed copy must immediately follow the retained sealed segments when any are present. Partition replay visits sealed extents in sequence order and then projects the confirmed active records for that partition.

The partition `LogDevice` handles share a writer queue and expose confirmed partition views. Open handles and their queued operations keep the view attached. The writer releases the view after the last attachment and its queued work are gone. The writer stages adjacent appends, resets, and recovery checkpoints in queue order and confirms the group as one active batch. Each request must pass record encoding before it can advance the staged partition tail. If group confirmation fails, callers with sequence errors that depend on the staged tail receive the commit error. Independent validation errors still reach their callers. A promise update runs between record batches.

Each shared journal replay page returns its base point, optional replay context, and entries from the same confirmed partition view. A reset discards the context even if it selects the same point. Replica startup checks the base against the durable promise and checks that the suffix follows it without gaps. Startup and tail reconciliation require the same base and context on every page, including empty pages. The base supplies the durable tip when the suffix is empty. The replica starts with a zero commit index and advances it through the replication protocol.

The shared writer rejects a reset whose base epoch exceeds the confirmed promise before staging any record for that request. Epoch recovery probes with a nonzero replay base use a distinct response variant. A recovering owner checks that both logs have the same point at the later base before reconciling entries above it. A peer's retained tip and witness floor alone cannot establish prior-quorum completeness when its replay base is nonzero.

If the local replay base covers the published prior activation barrier, a complete prior-quorum peer with a matching replay boundary must supply the exact barrier record before it can count as a witness for that epoch. The full-profile runtime requires a zero journal replay base until it can restore the document and replay metadata prefix. It checks the base before creating a head, advertising liveness, or spawning services.

Until the partition has a promise, its handle reads an empty log and refuses log changes. An empty append without a truncate drains earlier queued work even when the partition has no promise. Before publishing the first promise, the writer verifies the physical integrity of the partition's existing records and syncs an empty reset. The reset prevents replay from reviving those records. Recovery first verifies the scanned records and extent digests, including those before the latest confirmed reset. It then builds the logical view from that reset's base and replays only the records that follow it. In the surviving history, an entry must match the preceding position's epoch and a truncate must match the exact retained point. Trim hints leave the confirmed prefix available until the trimmer can persist the required bases.

#### Replica Promise Record

Each 44-byte `STNJPM01` file starts with the eight-byte magic and four little-endian `u64` fields. The fields hold the partition ID, promised epoch, witness position, and witness epoch in that order. A little-endian CRC32C covers the first 40 bytes. Readers reject malformed records and partition IDs that differ from the filename.

The journal directory lock protects the monotonic merge with the current promise. The writer syncs a fresh staging file, atomically renames it into the promise directory, and syncs both directories before confirming the update. Reopen syncs the promise directory and its parent. A failed publication requires reopen before accepting any more operations. A missing record provides no promise, regardless of the contents of the journal segments.

#### Shared Journal Base Table

`bases.bin` begins with the eight-byte magic `STNJBAS1`, the first covered sealed sequence, the last covered sealed sequence, and the partition row count. Both sequences are inclusive, nonzero, and stored as little-endian `u64` values, as is the count. Each 80-byte row contains the partition ID, base position, base epoch, checkpoint presence flag, checkpoint position, checkpoint epoch, and the 32-byte checkpoint digest. Integer fields are little-endian `u64` values. A base point is the partition's logical tail at the end of the last covered sequence, after applying earlier resets and truncations. The checkpoint flag is 0 or 1. With flag 0, the checkpoint position, epoch, and digest are zero-filled. Rows appear in strictly increasing partition ID order. The table supports up to 65,536 rows and ends in a little-endian CRC32C covering all preceding bytes.

The node journal confirms the entire table under its directory lock. It records the first sealed sequence from the journal layout when publishing a prepared table for the caller's sealed boundary. Publication syncs a fresh file, renames it over the current table, and syncs the staging and journal directories. Each prepared replacement advances the last covered sequence. Repeating the same table is idempotent. A failed publication requires reopening before the journal accepts further operations. Reopen validates the table and confirms its durability.

With a prepared table, the sealed journal starts at its recorded first sequence and contains every sequence through the boundary. Active writers verify that entire range. Active writers, new sealed copies created by rotation, and new offline splits require sequences above the last covered sequence. Rotation retries can verify an existing sealed copy and retire its corresponding active files within the prepared range. Standalone sealed restores can fill a missing sequence at or above the recorded first sequence. Partition replay reads all confirmed records.

A committed trim uses magic `STNJTRM2`. After the magic, the first sequence is the retained suffix watermark and the second sequence is the inclusive trim boundary. The watermark is strictly greater than the boundary. The row count, rows, and checksum use the prepared table layout. The boundary authorizes unlinking only that canonical sealed file. Recovery skips its header, rejects sealed sequences below it, and requires a consecutive retained range through the watermark. The last required sequence can be a sealed segment or an existing active file with a valid confirmed end. Active open confirms the file and its marker before advancing the watermark and handing out the writer. Rotation counts the confirmed active source at its sequence when verifying the retained range. It syncs the sealed replacement and directory and advances the watermark if needed before retiring the active file and marker. Reopen can finish retiring an active file whose sealed replacement survives alongside later sealed segments. Reopen verifies the promises for its trimmed partitions before completing an interrupted unlink. Partition replay starts at its recorded base and checkpoint. Standalone restores can fill missing sealed sequences within the required range above the trim boundary. Extending the committed watermark requires a consecutive sealed range through the target and prior rotation of any earlier active segment. Standalone publication and sealed recovery open sync the sealed file and its directory before advancing the watermark. A pending publication can retry this update. Before reserving output sequences, a new offline split checks that the original suffix reaches the watermark with the confirmed active source counted at its sequence. An interrupted split uses its durable intent to resume relocation and publication. A surviving truncate that crosses a proposed cut blocks reclamation if it is valid against the committed history. An invalid truncate that survives the latest reset is corruption. The durable `trimmed` marker contains the eight-byte magic `STNJTOK1` and is synced before the first unlink. A journal with that marker requires a committed base table.

A committed trim that requires replay context uses magic `STNJTRM3`. The header and partition rows follow `STNJTRM2`. After the rows and before the CRC32C, each context has a partition ID and byte length as little-endian `u64` values followed by 1 to 256 opaque bytes. The context section contains exactly one record for each nonzero base, in strictly increasing partition ID order. The section is empty when every base is zero. Committing an explicit context plan uses `STNJTRM3` even when the section is empty and the journal has no previous context table. The context and its base commit together before unlinking. A caller attaching context verifies its meaning at the exact base. The journal confirms the exact plan against the open journal, sealed file, and retained suffix before committing it. A later cut carries context for partitions absent from the removed segment. Once the journal commits an `STNJTRM3` table, every later committed trim retains that magic, including cuts that reset every base to zero. Context for a partition replayed through a subsequent reset is historical and cannot seed that replay. Readers continue to support legacy `STNJTRM2` cuts without context.

Document replay context uses `STNJDOC1` followed by the generation, cut log position and epoch, last mutation position, maximum committed HLC through the cut, and the retained expiration entry position and epoch. The HLC is a nonnegative little-endian `i64`. The context then records the nonzero exact-cut manifest version (`u64`) and its published manifest CRC32C (`u32`). Integer fields are little-endian. The partition ID occupies the remaining bytes. Retain the immutable checkpoint manifest while any confirmed cut references it. Its metadata can be verified independently of the SSTs it names.

A cut that carries a sealed recovery digest uses `STNJDOC2`. It adds the 32-byte sealed recovery anchor digest after the manifest CRC32C and before the partition ID. The anchor point is the cut point from the same context. Capture the digest from the complete committed journal or from the verified archived prefix and retained journal after an earlier cut. Capture binds the bytes to an observed head token and the guarded replay anchor of an open journal attachment. The trim planner supplies the current head token and its journal's live anchor, verifies the archive and retention frontiers independently, and maintains authority through publication of the context and cut. Capture and comparison only supply evidence for that decision. Startup continues to accept `STNJDOC1` and checks the exact-cut manifest and retained expiration evidence for both versions.

An archive-backed cut that uses a fold to prove expiration uses `STNJDOC3`. After the sealed digest, it adds the nonzero published witness manifest version (`u64`), its published CRC32C (`u32`), and a 32-byte SHA-256 digest of the retained journal suffix through the witness manifest's applied position. Integers are little-endian. The digest input starts with the ASCII bytes `stratadb expiration fold suffix v1`, followed by generation (`u64`), partition ID byte length (`u64`), partition ID bytes, cut position (`u64`), and cut epoch (`u64`). Each entry from immediately after the cut through the witness contributes its position (`u64`), epoch (`u64`), payload byte length (`u64`), and payload bytes in order. The last 32 bytes are a SHA-256 fingerprint of the ASCII bytes `stratadb document replay scope v1`, the generation (`u64`), and the partition ID bytes. The decoder compares the fingerprint with its expected scope. The fixed-size encoding fits the replay context limit with every supported partition ID.

The witness manifest is newer than the exact-cut manifest and covers the retained expiration entry. When startup uses the pinned fold to prove expiration, it verifies the witness manifest and its tables and checks the suffix digest before installing the commit floor, even after `CURRENT` advances. Startup must complete those checks before a retained published activation barrier can advance the commit floor. Retain the witness manifest and its tables while any confirmed cut references them. Startup still accepts `STNJDOC1` and `STNJDOC2`.

Recovery checks the context scope and cut point against the confirmed replay base. The verified content-bound serving manifest must cover the cut. Recovery checks the pinned manifest checksum, scope, content binding, and exact cut metadata. When the serving fold ends at the cut, its metadata must also match. When it ends later, the checkpoint must reference an older manifest version. The retained committed entry must prove expiry with a document timestamp strictly more than five minutes past the cut HLC. Recovery seeds the cut metadata, verifies the serving fold by replaying retained entries, and rebuilds retry responses and the overlay from the committed suffix.

An immutable proposed cut record lives at `gen-{g}/partitions/{pid}/journal-cuts/r-{head_revision:020}-{digest}.json`, where `digest` is the lowercase SHA-256 of the complete JSON bytes. The version-1 record contains the generation, partition ID, observed owner node, boot, epoch and head revision, an optional preceding reference, and the exact `STNJDOC2` or `STNJDOC3` context bytes as a JSON array. References identify the observed head revision and the 32 digest bytes. The predecessor revision cannot be greater. Publishers verify the predecessor in the same generation and partition before creating a successor record. Cuts at the same head revision require the same owner identity and a strictly increasing cut position. Readers bound records to 4096 bytes and verify the digest, revision, partition scope, and context. Use create-only writes and confirm exact bytes on a duplicate or indeterminate result. The record supplies evidence for an authority check before local reclamation.

After an indeterminate create, any store error during readback preserves the original create error. A successful readback that establishes different bytes or an oversized record is rejected.

#### Journal Control Record (`STJC`, 48 bytes fixed)

Appended inline in the same `write` + `fdatasync` batch as the `STLE` entries that follow it so truncations and resets never rewrite bytes shared by other partitions:

```text
Offset  Size  Field
0       4     magic          "STJC"
4       1     version        1
5       1     kind           1=Reset(new/recreated log), 2=Truncate(log matching/recovery)
6       2     reserved       0
8       8     partition_id   u64 LE
16      8     epoch          u64 LE
24      8     position       u64 LE (new base position for Reset; keep-through position for Truncate)
32      8     prev_epoch     u64 LE (epoch of `position`)
40      4     reserved2      0
44      4     crc32c         u32 LE (over bytes 0..44)
```

Position zero denotes the empty boundary and requires `prev_epoch = 0`. A positive boundary position has a nonzero `prev_epoch` at most the control record's `epoch`.

#### Shared Journal Recovery Checkpoint (`STJK`, 68 bytes fixed)

```text
Offset  Size  Field
0       4     magic          "STJK"
4       1     version        1
5       3     reserved       0
8       8     partition_id   u64 LE
16      8     position       u64 LE
24      8     epoch          u64 LE
32      32    digest         sealed recovery anchor digest
64      4     crc32c         u32 LE (over bytes 0..64)
```

The partition handle saves a checkpoint through the same confirmed batch path as an append or reset. The last checkpoint after the partition's latest reset is the recovered value. A reset clears the checkpoint when it becomes confirmed. Sealed extents cover checkpoints by partition and checkpoint position. Readers must support `STJK` before opening shared journals that contain these records. Recovery verifies the advisory point and digest against the journal and activation history before reusing it.

#### Sealed Segment Index Trailer (`STJX`)

When rolling a segment, the writer appends the extent table after the last record and finishes with a 32-byte footer.

```text
Offset  Size  Field
0       4     magic          "STJX"
4       1     version        1 or 2
5       3     reserved       0
8       8     index_offset   u64 LE (absolute, from the start of the segment file)
16      8     index_len      u64 LE
24      4     entry_count    u32 LE
28      4     crc32c         u32 LE (extent table bytes followed by footer bytes 0..28)
```

Each extent starts with `partition_id`, followed by `min_pos`, `max_pos`, `byte_offset`, and `byte_len`. All five fields are little-endian `u64` values. An extent covers a contiguous run for one partition. A partition can appear in several runs. Extents are in physical order and cover the record area exactly once, from the first record offset through `index_offset`. Every extent has positive length and `min_pos <= max_pos`. Position bounds include control and checkpoint records, so a reset or truncate to an empty boundary can contribute position zero.

In v1 the table length is exactly `40 * entry_count`. In v2 each row ends with a 32-byte SHA-256 digest of that extent's exact encoded record bytes, including record checksums. The v2 table length is exactly `72 * entry_count`, and the footer checksum covers the digests along with the extent fields. Both versions limit the table to 64 MiB. Before seeking to the table or allocating extent storage, the sealed reader requires at least 48 record bytes per claimed extent in aggregate and verifies that the footer checksum matches `index_crc32c` in the header. The reader then validates the table's extent coverage and recalculates the footer checksum. It verifies each selected extent's digest while streaming its records. Active recovery validates records up to the durable confirmed end and discards any torn append beyond it (`LD1`–`LD4`).

#### Trimming & Disk Headroom

The node journal can plan a base table for its oldest sealed segment from caller-verified retention points. Each partition in the segment needs a durable promise and a retention point beyond all its recorded positions in the segment. The planner verifies the actual sealed frames and computes the partition points and checkpoints after the segment's resets and truncations. If replay of a partition depends on a confirmed reset in the surviving suffix, the cut is blocked. The planner stores consecutive entries at the same epoch as one run and returns an I/O error if those runs exceed its 16 MiB replay budget across all partitions. After exhausting that budget, the planner keeps validating the partition's tail and reuses the last validated truncate point when the next truncate retains the same position. A lookup for any other uncached epoch reads only records before the truncate. The main scan verifies every extent in full. Confirmed corruption takes priority over replay budget exhaustion. Reclamation requires validating that the surviving suffix can replay from the proposed bases and publishing the cut durably before unlinking the segment.

Under the journal lock, `NodeJournal::reclaim_oldest` validates replay from the proposed bases through the surviving suffix and checks supplied retention points against the resulting journal positions. It verifies the active confirmed-end marker against the scanned prefix and checks the durable promises for all committed rows, including idle partitions. It records the active sequence as the suffix watermark and syncs the committed table and trim marker before unlinking the oldest sealed file and syncing the directory. A later cut starts from the existing replay bases and carries forward partitions absent from the segment it reclaims.

`JournalTrimmer` captures a confirmed boundary in writer queue order and scans it off the writer. The writer rechecks the boundary before accepting the result. If concurrent writes advance it, the request returns `None` and the caller can retry. Only one maintenance request runs at a time. Dropping it cancels verification between records, while durable publication and cleanup run to completion once started. After durable reclamation, attached readers see the updated point, context, and retained entries together. A partition with a later retained reset keeps the replay state determined by that reset. Callers coordinate with consumers that cache log history and supply current retention evidence and the exact cut's replay context.

If a required sequence is missing its segment files and its confirmed-end marker survives, the caller can restore independently verified records with the standalone sealed writer. Before linking the replacement, the writer checks that the encoded record area ends exactly at the offset in the valid marker. It syncs the sealed file and directory before unlinking the marker and syncing the directory again. A pending publication can retry marker retirement. If the sealed copy survives an interruption, rotation recovery can verify it and finish the cleanup.

A background trimmer runs every `10 s` and after each segment roll. Segments are deleted **oldest first**, only after every partition with live records in that segment has a durable base in `bases.bin` strictly past the segment (i.e., archived, folded into an SST manifest, and past the 5-minute idempotency window). Retained journal bytes count toward the local-disk backpressure signal (`50%` soft / `80%` hard); local state of a removed replica is deleted after `1 h` (or immediately if it alone pins the oldest segment above the soft threshold).

#### Local Recovery Checkpoint

The per-partition `FormattedJournal` stores the latest advisory recovery checkpoint in its CRC32C-protected commit batches. Operation tag `5` contains the checkpoint position and epoch as two little-endian `u64` values, followed by the 32-byte sealed recovery anchor digest. Snapshot compaction carries the checkpoint forward, and journal reset discards it. When reopen finds a checkpoint, it verifies the live segments and reclaims obsolete ones before copying the active prefix into a synced replacement. The copy must match the digest of the bytes validated during replay. It replaces the discovered active filename and syncs the directory before publishing state. A checkpoint-free journal reopens in place. Durable formatted-journal recovery checkpoints require Unix directory sync and a reader that supports this operation.

### 3.3 Archived Log Segments (`STSG`) & Segment Fences (`STFN`)

All tier profiles (`full`, `object`, and `memory-object`) share one unified node-wide segment uploader per retention class (`hot`, `standard`, `archive`) using dense per-incarnation sequence numbers (`1, 2, 3, ...`) with `PutMode::Create`:

- **Unified segment path:**
  `gen-{g}/segments/{retention_class}/{node_id}/{node_epoch}/{seq:012}.stsg`
- **Default `p0` segment path:**
  `gen-{g}/segments/p0/{retention_class}/{node_id}/{node_epoch}/{seq:012}.stsg`
  Segments and fences in this namespace belong to `p0`. The hexadecimal head `0000000000000000` uses the unified path.
- **Other textual partition segment path:**
  `gen-{g}/segments/by-partition/{encoded_partition_id}/{retention_class}/{node_id}/{node_epoch}/{seq:012}.stsg`
  The encoded partition ID scopes binary frame ID zero to that head. Portable IDs use 1–128 ASCII bytes from `[A-Za-z0-9._-]`, excluding `.` and `..`.

The path preserves node IDs matching `[a-z0-9][a-z0-9._-]{0,62}`. Any other portable node ID is encoded with a leading underscore. For both encoded node and partition IDs, split the original bytes into chunks of at most 64 bytes, encode each chunk in lowercase hex, and join the chunks with a slash.

`full` archiving and degraded RF-1 commits run this uploader with `max_in_flight = 1`; stateless `object` / `memory-object` profiles run the same uploader with `max_in_flight = 1..=4`, contiguous `seq` prefix commits, and a configurable idle-silent flush tick (see [protocol.md](protocol.md#6-stateless-object-store-log-object--memory-object-profiles)).

> **Physical deletion & retention classes:** Because segments multiplex all partitions on a node within a retention class, `DropKeyspace` purges a dropped keyspace's SSTs and manifests via cluster-wide GC immediately after `purge_after_ms`, while historical archived segments age out with their retention class. Workloads requiring fast physical erasure should assign a short or dedicated `retention_class`.

#### Segment Object Layout (`STSG`)

```text
Header (32 bytes):
  magic "STSG" (4B), version=1 (1B), flags (1B), reserved (2B),
  node_epoch (u64), seq (u64), created_at_ms (u64)

Body:
  Zero or more concatenated STLE frames (verbatim, never re-encoded)

Index (64 bytes per partition-epoch run):
  partition_id (u64), upload_epoch (u64), first_pos (u64), last_pos (u64),
  byte_offset (u64), byte_len (u64), min_hlc_us (u64), max_hlc_us (u64)

Footer (32 bytes):
  index_offset (u64), index_entries (u32), reserved (u32),
  footer_crc32c (u32), magic_tail "GSTZ" (4B), total_crc32 (u32), padding (4B)
```

- **Checksums and bounds.** `footer_crc32c` covers the first 16 bytes of the footer. `total_crc32` is IEEE CRC-32 (CRC-32/ISO-HDLC, reflected polynomial `0xEDB88320`, initial value and final XOR `0xFFFFFFFF`). It covers every preceding byte in the object through `magic_tail`, including the embedded STLE CRC32C fields. The different polynomial lets the segment-level checksum detect equal-length payload substitutions or swaps with valid STLE trailers that an outer CRC32C would miss. The object limit is 16 MiB including its header, index, and footer. Flags, reserved bytes, and padding are zero in v1.
- **Run boundaries:** Index entries are in physical body order and cover the body exactly. Each run contains consecutive positions for a single partition and upload epoch. The frame's entry epoch may precede its upload epoch, since a new owner can archive frames recovered from an earlier epoch.
- **`upload_epoch` trust rule:** Every index entry records the `upload_epoch` under which the owner uploaded those frames. Readers trust frames only when inline owner history or a checkpoint records activation (`first_position >= 1`) and the exact uploader node ID and nonzero incarnation. Zero-incarnation legacy entries lack uploader evidence. A frame whose entry epoch equals its upload epoch is trusted only at or after `first_position`. Recovered frames from earlier entry epochs must precede `first_position`. In an authorized run, a frame at `first_position` must be a `Barrier` from the upload epoch. The reader rejects the segment and stays at the same slot if the activation frame has the wrong kind or a recovered frame reaches or exceeds `first_position`. If the reader omits frames within a run, it returns the remaining contiguous spans in physical order.
- **Dense sequence fencing (`STFN`):** To fence a deposed degraded RF-1 owner or `object`-profile owner, the takeover candidate writes a create-only `STFN` fence object at the owner's next unallocated sequence number (or first gap for `oblog`):
  ```text
  magic "STFN" (4B), version=1 (1B), reserved (3B),
  fenced_node_epoch (u64), seq (u64), fenced_by_epoch (u64),
  created_at_ms (u64), crc32c (u32, over the preceding 40 bytes)
  ```
  Because sequence numbers are dense and `PutMode::Create` is atomic (`OS1`), once `STFN` lands at `seq`, the deposed incarnation can never land `seq` or any trusted segment beyond it.
  First-gap fencing requires the takeover caller to verify continuous protection against deletion and replacement for the exact physical stream since its creation. This protection covers the entire stream, including shared partitions, and persists while the old incarnation can publish or require fencing and while any reader relies on the fence. The cursor refuses to seal if any slot may have expired. Even with a newly enabled retention exemption, an expired slot is indistinguishable from an unused slot.
  The fence cursor processes one physical slot per step. After a create conflict or indeterminate response, it reads that same slot again. A data segment that wins the create remains in the prefix. A valid existing fence is reused because the physical slot is already sealed, including when another partition used a different `fenced_by_epoch` in the shared stream.
  The liveness-checked fence cursor verifies the uploader against the pinned activation history and checks the head version at the gap. The caller passes the same storm guard used by takeover, and the cursor checks it before retirement or fence creation. A newer heartbeat already supersedes the uploader. Otherwise it establishes retirement with a conditional write to the observed liveness object, then checks the head version again before creating the fence. A renewal that wins the CAS leaves the gap available for retry. An ambiguous retirement requires durable readback.
- **Archive reads.** A stream reader matches the object header's node epoch and sequence to the requested slot. It walks the contiguous sequence prefix and stops at the first absent slot or a valid fence. A reader may retry an absent slot after more objects land. Run authorization uses a pinned partition-head snapshot. A live reader may refresh activation evidence within the same generation before reading a newer upload epoch, without moving the sequence cursor. The reader walks the selected snapshot's checkpoint chain as needed and reuses validated activation evidence across slots and retries. An unreadable or invalid required checkpoint leaves the reader at the same slot.
  Fenced replay reads trusted entries from a caller-verified journal point through the recorded physical seal. Catalog publication can lag behind this replay. Completion requires every preceding physical slot, the exact recorded fence, and the same partition-head version used to authorize the replay. The caller selects all streams from a takeover snapshot loaded from the authoritative store and seals them using that same store instance. Before publishing a sealed-only claim, takeover verifies that the replay reaches the pinned A5 watermark and uses that head version for the claim CAS. Restore replays again under the claimed head. If the head changes or the CAS conflicts, the caller discards the staged entries and starts again from a fresh snapshot.
  Takeover preparation steps through discovery, stream selection, and checked fencing. It uses the head's final retention class and selects one or more historical classes from an explicit caller assignment or a single class from a unique catalog hint. The caller supplies continuous protection for every physical stream before any retirement or fence write. Discovery outages count toward the takeover storm guard's cooldown. Preparation checks each physical slot once per successful scan and charges its replay cost for every activation range that shares the stream. Plan binding reads back the original head. Restore verifies the archived entries and seals through the existing two replay passes.

  The sealed recovery planner derives journal ranges from activation positions in the pinned head and its history checkpoints. Planning reads at most eight checkpoints per step and reads back the exact head before returning a plan. Replay selects uploads from each recorded activation and clips each historical range immediately before the next activation barrier. An authorized successor copy can fill a gap in an earlier stream. Copies at the same journal position must agree. Historical streams use the retention class of the matching protected seal. If several classes match an incarnation, the caller supplies the historical activation's class. The final range uses the head's class and has no position limit. Both replay passes check every selected range through its physical seal. Planning caps their aggregate physical slot reads, including each repeated scan and terminal seal, at 65,536. A takeover using the plan must claim against the same store and head version used to select those ranges.

### 3.4 Node Catalog Objects

Sealed replay discovery checks catalog spans against the uploader incarnations authorized by the pinned partition history. A span from a later activation can point to recovered entries before that activation's barrier. The final stream is required independently of catalog publication. Seal binding reuses the discovery history, and physical replay verifies the hinted entries and exact head version.

Path: `gen-{g}/catalogs/{node_id}/{node_epoch}/{YYYYMMDDTHHMM}.json` (UTC minute bucket, `PutMode::Create`, skipped when idle).

Catalog paths use the same portable node-ID encoding as segments. Catalog spans and watermarks identify authoritative heads by their actual IDs, including textual IDs. A textual segment's spans all belong to the head named by its segment namespace.

```json
{
  "schema_version": 1,
  "node_id": "node-a",
  "node_epoch": 4,
  "created_at_ms": 1793664000000,
  "segments": [
    {
      "retention_class": "standard",
      "seq": 42,
      "path": "gen-1/segments/standard/node-a/4/000000000042.stsg",
      "partitions": [
        { "partition_id": "0000000000000001", "upload_epoch": 7, "first_pos": 1001, "last_pos": 1450 }
      ]
    }
  ],
  "archived_hwm": {
    "0000000000000001": 1450
  }
}
```

- A publisher groups segment receipts by the UTC minute in which it observes them. A minute with no receipts has no catalog. Catalog objects are capped at 64 MiB and use create-only writes. When a bucket is occupied or a create is ambiguous, publication succeeds on byte-for-byte readback equality. A readback with different bytes is a conflict.
- Full-profile publishers follow landed sequence notifications and read the stored prefix to verify activation before cataloging runs. A wall clock that moves backward leaves observations in the newest opened minute. A graceful shutdown attempts to publish the last observed minute within its time budget. Catalog publication runs independently of segment uploads.
- `archived_hwm` counts the contiguous prefix of trusted frames for each partition. Staged pre-activation uploads can appear in `segments` for observability. When a reader-verified segment crosses a gap, progress through the contiguous prefix is retained and the segment can be retried after the gap is filled. Replay checks the stored segments and activation evidence when using catalog hints.
- Journal replay uses matching catalog spans as a sequence limit. It reads every preceding slot in the selected stream and stops at a gap or fence. Starting from a verified log point, it emits version 3 entries in contiguous position order with matching predecessor epochs. Calls that reach the checkpoint work limit return `HistoryPending` and resume the same slot on the next call. A catalog watermark or the end of a catalog gives no assurance about a journal position or unpublished segments.
- Discovery reads at most 64 immediate catalog paths per listing page for one uploader incarnation and validates one catalog body per step. The cursor retains its place on transient failures and reports missing or invalid bodies so discovery can continue past them.
- On restart, the live full-profile owner can reuse positions that match both catalog replay and its committed, applied journal. A resumed stream publishes its verified suffix spans without a standalone `archived_hwm`. A later restart verifies the prior streams again and uploads from the first position for which it lacks proof.

### 3.5 Envelope-Encrypted Object Framing (`STEN`)

When client-managed KMS envelope encryption (`[network.security.kms]`) is enabled, `EncryptedObjectStore` wraps every object written to primary object storage in a self-describing chunked `AES-256-GCM` `STEN` v1 envelope. Each object uses a fresh 256-bit CSPRNG Data Encryption Key (DEK) wrapped by the configured `KeyManagementService` (local static KEK, AWS KMS, GCP Cloud KMS, Azure Key Vault, or HashiCorp Vault Transit).

```text
Header (variable length, big-endian integers):
  0..4     magic             "STEN" (0x53 0x54 0x45 0x4E)
  4        version           1 (chunked AES-256-GCM)
  5..9     chunk_size        u32 BE (plaintext bytes per chunk; default 65_536; 1..=16_777_216)
  9..17    plaintext_len     u64 BE (exact unencrypted byte length)
  17..19   key_id_len        u16 BE (1..=256)
  ..       key_id            UTF-8 KMS key identifier
  ..+2     wrapped_dek_len   u16 BE (1..=4096)
  ..       wrapped_dek       opaque KMS-wrapped 256-bit DEK
  ..+12    base_nonce        12 bytes (96-bit CSPRNG base nonce)

Body (chunk_count = max(1, ceil(plaintext_len / chunk_size)) chunks):
  For chunk i in 0..chunk_count:
    ciphertext_i             len = chunk_size (last chunk = remainder; 0 for empty plaintext)
    gcm_tag_i                16 bytes (AES-256-GCM authentication tag)
```

- **Per-chunk nonce derivation:** `nonce_i[0..4] = base_nonce[0..4]`, `nonce_i[4..12] = base_nonce[4..12] XOR be_u64(i)`.
- **Per-chunk AAD:** `be_u64(header.len()) || header_bytes || be_u64(aad.len()) || aad || be_u64(i) || u8(is_final)`, where `aad` is the UTF-8 object path. Binding the full header, path, chunk index, and finality flag prevents path substitution, chunk reordering, truncation, and header tampering.
- **Ranged reads and `head()`:** Ranged reads fetch only the overlapping chunks (`O(range)` I/O) and authenticate each chunk against the full header and path AAD. `head()` reads the `STEN` header and returns exact `plaintext_len` in `ObjectMeta.size`.

---

## 4. Base Store SSTables & Manifests

### 4.1 SSTable Binary Layout (`STST`)

Immutable sorted runs flushed from memtables (every `5 min` or `64 MiB`) and compacted in background.

- **Path:** `gen-{g}/partitions/{partition_id}/sst/{ulid}.sst` (immutable, `PutMode::Create`).
- **Object writes and reads:** Allocate the ULID from the environment's wall time in milliseconds and 80 random bits. Keep the same path and table bytes when retrying. After an indeterminate or rejected conditional create, an exact bounded readback confirms the durable object. Table references from this writer include the lowercase hexadecimal SHA-256 of the complete file. Readers check a present digest, the file size, the indexed key bounds, and the record count against the reference.
- **Format:** Integers are little-endian. Data blocks start at byte zero, followed by the index, filter, and footer. The encoded object and total raw record bytes are each capped at `64 MiB`. The writer validates the record and its key order before checking either size limit. On a size-limit error, callers can finalize the accepted prefix and retry the rejected record in the next table. The data blocks, index, and filter each end with a four-byte CRC32C over their preceding section bytes. Handles include those checksums.
  - Data blocks contain one zstd frame each with a `64 KiB` uncompressed target. A single larger record gets its own block. Keys are strictly increasing across the file.
  - Record layout (v1): `key_len (u16) || key || position (u64) || epoch (u64) || timestamp_us (i64) || flags (u8) || value_len (u32) || value_bytes`. The position and epoch preserve the document commit version. Bit 0 marks a tombstone with zero value bytes. All other flag bits are zero.
  - Record layout (v2, TTL-enabled): adds `ttl_mode (u8)`, `ttl_s (u32)`, `expires_at_us (u64)`.
  - The v1 index starts with a `u32` block count. Each block entry stores, in order, its first and last keys with `u16` lengths, a `u64` byte offset, and four `u32` fields for stored length, uncompressed length, record count, and expected block CRC32C. Stored length includes the CRC32C trailer. Before decompressing a block, the reader verifies its CRC32C against both the trailer and the index entry. The v2 index adds `min_expires_at_us` so expiry sweeps can skip unaffected blocks.
  - The Bloom filter uses `10 * record_count` bits and seven probes over each full stored key, including tombstones. Read the first two little-endian `u64` words of the key's SHA-256 digest and set the low bit of the second word to obtain the stride. For probe numbers zero through six, add the probe number times the stride to the first word with 64-bit wraparound, then reduce modulo the bit count. Within a byte, bit zero is the least significant bit.
  - The 48-byte v1 footer stores `"STST"`, a `u16` version, a zero `u16` reserved field, the index and filter handles in that order as `(u64 offset, u32 length, u32 expected CRC32C)` tuples, a zero `u32` reserved field, and a `u32` CRC32C over its first 44 bytes. Opening a table verifies the index and filter CRC32C against both their trailers and the footer before either section can affect a lookup.
  - Opening also decodes one data block at a time to verify its first and last keys against the indexed bounds and to check every key against the Bloom filter. After validation, an index or Bloom miss requires no block decompression.

### 4.2 Manifest & `current` Pointer

- **Versioned manifest path:** `gen-{g}/partitions/{partition_id}/manifests/m-{manifest_version:012}.json` (immutable, `PutMode::Create`).
- **Cut checkpoint path:** `gen-{g}/partitions/{partition_id}/manifests/cuts/{position}-{epoch}.bin`, with decimal position and epoch. The immutable 12-byte reference contains a nonzero `u64` manifest version followed by the `u32` manifest CRC32C, both little-endian. Before a publication advances a content-bound folded prefix or replaces its replay metadata, the publisher verifies the previous manifest against the observed current pointer and confirms the checkpoint before submitting the pointer CAS. A same-prefix compaction can defer checkpoint creation while it preserves the replay metadata and content binding. If a checkpoint already references an older verified manifest with the same prefix, the publisher reuses it. Trim preparation can use the reference after the serving prefix advances. Reads verify the manifest checksum, scope, content binding, and exact journal point. Keep the reference and its manifest and tables available for pending or confirmed cuts. If an older fold advanced before its checkpoint was preserved, trim preparation requires other verified evidence of the exact fold.
- **Current pointer path:** `gen-{g}/partitions/{partition_id}/manifests/current` (CAS-updated JSON):
  ```json
  {
    "generation": 1,
    "partition_id": "0000000000000001",
    "manifest_version": 12,
    "writer_epoch": 7,
    "applied_position": 48200,
    "updated_at_ms": 1793664001234,
    "reserved_through": 12,
    "write_nonce": 9337,
    "manifest_crc32c": 3653066748
  }
  ```
- **Manifest fence:** After activating its epoch-start barrier, a new owner CASes `current` against the observed token with its new `writer_epoch`. Once the fence commits, a deposed owner's in-flight flush fails its CAS. Fencing, reservation, and publication require a nonzero `owner_node_epoch` on the active head that matches the local boot and passes the liveness supersession check. A legacy unstamped head must activate a stamped successor epoch before granting publication authority.
- **Boot supersession:** Before submitting a reservation against an observed pointer token, the writer registers its boot, generation, partition, and owner epoch in the node's manifest boot registry. A higher boot raises the registry's admission floor and rewrites the exact pointer tokens for older registrations before publishing its first heartbeat. Each rewrite advances the pointer timestamp and preserves the visible manifest, its checksum and applied position, and the reservation high-water mark. A reservation registered before the floor advances is covered by the rewrites. A later reservation from an older boot fails admission. A publication uses the token from its reservation, so a stale publication cannot replace the fenced pointer even when the local journal promise still matches. A failed or cancelled renewal leaves the floor in place so a retry can finish fencing.
- **Boot registry:** `cluster/manifest-boots/{node}/registry` is CAS-updated JSON containing the minimum boot, the last registered slot, the contiguous fenced prefix, and an optional `retirement` barrier containing the exact heartbeat CAS precondition in `expected` (`null` for a create). Registrations use immutable numbered slots under `slots/`. A CAS on the registry commits a slot, and a competing writer can complete a prepared slot before adding its own. Create-only `grants/{boot}/{generation}/{partition}/{epoch}` markers name their committed manifest slot. Journal cut pins use the slots and grants defined in §5.2. The writer verifies the registry covers that slot and that it still has the granted identity before reusing it. The fence follows the committed slots by number and does not depend on prefix listing. Checked archive retirement installs the barrier after reserving its intent on the head. While the heartbeat precondition still matches, the barrier closes admission for new manifest reservations and cut pins for the node. Retirement invalidates the tokens registered by boots the new liveness record would supersede before writing that record. A heartbeat renewal or head writer can win the original heartbeat CAS and reopen admission for eligible boots. A retry can use the same barrier while the precondition still matches. Boot fencing requires the reserving writer, liveness renewer, and checked archive retirement to implement this protocol.
- **Reservation and publication:** The empty base uses version and position zero. Before creating an immutable manifest, the writer reserves the next version by incrementing `reserved_through` with an exact-token CAS. The reservation preserves the visible version and applied position. The writer checks the activated owner and its epoch, creates the reserved manifest, and publishes it by CAS against the reservation token. If a local journal exists, the object-store adapter dispatches each reservation or visibility CAS under the journal's promise guard with a durable promise that matches the writer epoch. Dispatch follows asynchronous preparation such as filesystem lock acquisition or cloud request construction. An in-progress promise update makes admission retryable. Cancelling a guarded visibility write leaves an ambiguous outcome only if the adapter dispatched it. The exact pointer token orders an in-flight write against a successor's manifest fence. A definite rejection of a guarded reservation returns a conflict without pointer readback. Indeterminate reservations still use exact readback. A new fence preserves the reservation high-water mark. An unreachable manifest can leave a gap in version numbers. Each CAS advances `updated_at_ms` and records a write nonce. A nonempty pointer records the CRC32C of the immutable manifest bytes.
- **Write receipts:** On `Indeterminate`, `Precondition`, or `AlreadyExists`, fence and reservation receipts require an exact pointer match on bounded readback. Publication readback and retries can confirm a still-visible version after a reservation or fence rewrites the pointer. Confirmation validates the stored manifest and its checksum and checks the pointer's scope, version, applied position, and epoch before comparing the stored bytes with the requested bytes. The first successful publication CAS or confirmed readback records a receipt in memory for the lifetime of the reservation. Any later confirmation must match the exact bytes in that receipt. When a newer version is visible or readback is unavailable, retries and recovery return the recorded pointer snapshot for those bytes. This includes unavailable readback after an indeterminate immutable create. A different payload conflicts with the receipt. Observed corruption remains an error even when a receipt exists.
- **Unknown publication outcomes:** Only an activated owner with the reservation token can write a new publication. Loss of authority while the token still matches leaves a pending publication ambiguous. A changed token and a lower visible version rule out the publication. Without a receipt, a newer visible version leaves a possible commit ambiguous because version gaps are allowed, and an unavailable readback preserves that ambiguity. If no pointer CAS could have committed, an indeterminate immutable create with unavailable readback reports ambiguity at the manifest path. Guarded adapters report a definite conditional rejection only when the attempt could not have written. The rejection resolves only that attempt. If another fold is visible and no attempt could have committed, publication returns a conflict.
- **Pointer size and extensions:** Unknown fields may occupy up to 256 KiB when compactly encoded as a standalone JSON object with their raw values retained. The entire pointer is limited to 256 KiB plus 512 bytes, leaving room for all defined fields at their maximum widths. Rewrites retain extensions from pointers accepted under the original 256 KiB limit, including when the rewritten record needs the extra space. Readers with the original limit reject pointers larger than 256 KiB.
- **Manifest contents:** `generation`, `manifest_version`, `partition_id`, `writer_epoch`, `applied_position`, `applied_hlc_us`, and `levels: [[SstRef]]`. Each `SstRef` holds `file_id`, `path`, `size_bytes`, `min_key`, `max_key`, `key_count`, `source_partition_id`, `content_sha256`, and optional `min_expires_at_us`. Key bounds are inclusive and serialized as lowercase hexadecimal. Publication and load require all references to use the manifest partition's canonical SST path. Before creating a fold or a general manifest, publication opens each referenced durable SST in a bounded read, including unchanged references from the previous manifest. It checks the size, key bounds, and record count. It records the whole-object SHA-256 of the verified bytes and checks it against any digest supplied by the caller and any digest recorded for that path in the previous manifest. Historical manifests may omit `content_sha256`. The maximum record position and maximum record epoch are checked independently against the proposed applied position and writer epoch. Each successful publication sets `table_refs_verified: true`. Inherited tables from parent partitions require durable split lineage validation. Level zero is newest first. Higher levels have sorted, nonoverlapping ranges.
- **SST compaction:** Load the source manifest through the scoped visibility pointer and verify its checksum before selecting tables. Prepare the oldest level-zero table together with every level-one table whose inclusive key range overlaps it. The inputs and outputs each have a budget of 16 tables and 128 MiB of encoded bytes. Use content-bound references, verify their data and version bounds, and stream sorted keys with at most one decoded block per input. Keep the highest version and use manifest order to break ties, including for tombstones. A disjoint level-zero table moves to its sorted level-one position by reusing its reference. Publication reserves against the source manifest version and checksum in the same scope, then publishes the replacement with the reserved pointer token. Both CASes require the promise guard of a local journal bound to the manifest partition. The replacement retains the applied position, HLC, and folded replay metadata. Compaction carries forward verification for exact references from the content-bound source manifest when its position and epoch bounds remain valid. It verifies every new durable SST and retains that verification for retries of the same reservation. Retries also reuse the reserved manifest version and immutable table names. Retain old objects for pinned readers, lineage references, and later garbage collection.
- **Compaction scheduling:** The active full-profile owner checks for work on a one-second cadence. It automatically promotes disjoint level-zero tables by reusing their objects and rewrites overlapping L0/L1 tables once lineage-aware garbage collection (`I10`) tracks superseded SSTs and manifests across a two-scan `1 h` grace period. The worker releases the document-store lock before preparing or publishing. It shares a per-partition FIFO publication permit with due folds for at most five seconds per turn, covering reservation, publication, and immediate reconciliation. It releases the permit before local adoption or the retry delay. If a turn times out after acquiring a reservation, the next turn can reuse it and reconcile any submitted visibility CAS. Installation uses the same pinned receipt and committed-prefix checks as a fold. The overlay, earlier read captures, and before-images of the same folded prefix remain valid across compaction adoption.
- **Folded replay metadata:** A manifest can include `folded_replay` with `applied_epoch` and `last_mutation_position`. The epoch belongs to the entry at `applied_position`. The document position includes logged no-ops and is zero for a barrier-only history. A fold carries it across later barriers and bounded batches. A fold starting from a historical manifest without this field can record it once a document log entry reaches the previously published HLC. When present, these two fields also bound the epoch and position of every SST record. An older manifest remains usable for document reads without this metadata.
- **Point lookups:** Pin one validated manifest for the folded prefix. When `table_refs_verified` is true, skip tables whose inclusive bounds exclude the key and probe at most one table in each level above zero. When the flag is false or absent, check each table's actual bounds before returning a result. Verify the recorded content digest for every opened table that has one. Every matching record's commit position and epoch must fit the pinned manifest or the lookup fails. Return the record with the highest `(epoch, position)` across matches, keeping the first match for equal versions. A tombstone shadows older values.
- **Read caches:** A pinned snapshot can retain up to 128 verified readers with a `128 MiB` budget for encoded bytes and index data, and up to 512 decoded blocks with a `32 MiB` budget for decompressed bytes and parsed records. Each cache evicts its least recently used entries. The cache belongs to one manifest and admits only tables with a checked content digest. Cached point lookups use the same Tokio runtime that loaded the snapshot. One cold reader fill can run at a time per snapshot. Each fill accepts up to 128 distinct lookup keys. Additional lookups for a registered key share its result, and excess distinct keys receive a retryable busy error. Concurrent misses for the same table block share one decode. Point lookups can reuse already verified bytes until eviction or the snapshot is dropped. Plain snapshots, digestless references, recovery scans, and manifest publication read directly from storage.
- **Committed memtable fold:** Capture the owner's applied commit position and pin the base through a manifest reservation. Read contiguous committed entries after the base, stopping at the captured position or a budget of `64 MiB` of journal payloads and 65,536 entries. Keep each journal entry whole, including multi-mutation batches. The fold retains the latest document mutation per key in sorted order and prepends its durable SSTs to level zero. If the visible manifest has unverified references or lacks table digests, the fold rebuilds from the beginning of the committed journal in bounded batches and publishes only after covering at least the legacy watermark. Deletes produce tombstones. For both CASes, the fold verifies the active head and requires the local journal's promise guard. The exact reservation token serializes the visibility CAS with a successor's manifest fence. A write already submitted can complete until that fence wins. The successor preserves any committed fold it observes when fencing. Concurrent reservations and publications may both pass admission. The update that wins the exact pointer token determines whether the base advances or the old base stays visible. Preflight includes the full serialized manifest and digests before SST upload. Retries on the same capture reuse the reservation and its prepared SST paths. Unreachable tables remain eligible for lineage-aware garbage collection. Barrier-only folds can advance the applied position without adding tables. The folded watermark records document coverage. Idempotency replay continues to use the retained journal.
- **Fold scheduling:** A live boot-stamped full-profile owner starts a fold after five minutes of observed pending work or after measuring `64 MiB` of unfolded committed journal payloads. The worker measures bounded committed pages above the visible base and carries the deadline forward while a partial fold leaves older work pending. It releases the document-store lock before measuring or publishing. After an ambiguous publication it retains the capture while its reservation can still publish or confirm its version. If manifest preflight exceeds the size limit, scheduling waits for a newer visible manifest before building another fold. An idle owner allocates no new manifest versions. After publication, the worker retains the exact verified receipt until local installation can proceed, including while the owner is idle. Installation takes the active document and replica locks without waiting and excludes durable promise changes while it installs the pinned manifest. Another published manifest can advance the durable base while an earlier committed receipt is installed locally. The overlay preserves all mutations after the installed prefix, and every owner request still checks its own authority. A newer base replaces the prior one and releases values and tombstones at or below its folded position. The owner tracks deletes while its first base is pending so deletes in the committed suffix still shadow that base. Earlier read captures continue using the pinned view they captured.
- **Owner recovery:** A full-profile server verifies and pins an SST manifest whose writer epoch and applied position fit the recovered owner prefix. Its memtable overlay contains values and tombstones from the committed suffix. Applied overlay values and tombstones take precedence over the base. After confirming owner authority, the server captures the applied value or the pinned base under the owner lock, then resolves a cold point lookup after releasing the lock. Mutation conditions and before-images consult the same view. A newer writer epoch on the pinned pointer fences the recovering owner, even when the visible manifest still belongs to an older epoch. Both recovery paths verify every SST reference before serving. The engine also offers eager materialization for callers that need a live-only map. That path selects the newest record per key and omits tombstones from the materialized state. Its temporary merge allows up to 65,536 rows, including tombstones, and 64 MiB of retained key and value payloads. If the next row would exceed either limit, recovery discards the merge, finishes verifying the pinned tables, and replays the entire committed journal. With a usable base, recovery validates every record in the covered journal prefix and rebuilds the durable HLC and idempotency responses, then applies document mutations from the committed suffix. Before installing the base, recovery checks any recorded folded replay epoch, last document position, and HLC against that journal replay. An absent base or a legacy manifest without verified content digests uses committed journal replay. After archive preparation, startup rechecks the durable head and the replica’s local durable promise before attaching the archive source and publishing the store. After a staged installation fence, startup reloads the head. A successor claim lets the former owner start as a replica. An unchanged head leaves the fence in effect. If a manifest, SST, or final head read is unavailable during staged startup or protected recovery, the server backs off, reloads the owner head, and retries. Missing referenced objects and integrity errors, including corrupt heads on reload, fail startup.

---

## 5. Coordination Records & Object-Store Path Map

All cluster objects live beneath `gen-{cluster_generation}/`.

| Path | Mode | Purpose |
|---|---|---|
| `cluster/generation.json` | CAS | Active `cluster_generation` pointer (`{"generation": 1, "cluster_id": ..., "promoted_region": ..., "promoted_at_us": ...}`). |
| `cluster/nodes/{node_id}` | CAS | Per-node liveness, `incarnation` (`node_epoch`), `advertise_addr`, capabilities, and owned RF-1/oblog partitions. |
| `cluster/node-incarnations/{node_id}` | CAS | Runtime boot-incarnation high-water mark, retained across liveness repair. |
| `gen-{g}/cluster/leases/{lease_name}.json` | CAS | Named cluster leases (`schema`, `consumer-cleanup`, `rebalancer`, `upgrade-gate`), `30 s` TTL, `10 s` renew, monotonic `fencing_token`. |
| `gen-{g}/namespaces/{ns}.json` | CAS | Namespace metadata: `access` (`read`/`write`/`admin` role lists, `null` = cluster admins only) and `consumer_group_ttl_s` (default `604800`, `0` = never). |
| `gen-{g}/keyspace_ids/{id:08}.claim` | Create | Create-only keyspace ID claim preventing duplicate IDs without a controller. |
| `gen-{g}/keyspaces/{ns}/{ks}/schema.json` | CAS | Authoritative keyspace schema, indexes, TTL, PITR window, `tier_profile`, `state` (`active`/`dropped`), `purge_after_ms`, `schema_version`, `state_version`. |
| `gen-{g}/keyspaces/{ns}/{ks}/routing/v-{ver:012}.json` | Create | Immutable routing table version (sorted partition ranges `[min_key, max_key)`). |
| `gen-{g}/keyspaces/{ns}/{ks}/routing/current` | CAS | Hint pointer to latest routing version; readers probe forward `v+1` if a crash occurred between create and pointer update. |
| `partitions/{pid}/head` | CAS | Authoritative partition head record (epoch, owner, replicas, `joint_replicas`, `standby`, `fresh_members`, `followers`, `owner_history`, `history_checkpoint`, `tier_profile`, `retention_class`, `state`). |
| `gen-{g}/partitions/{pid}/history/e-{max_epoch:012}.json` | Create | Immutable spilled `owner_history` checkpoint preserving activated `(partition_epoch, node_id, node_epoch, first_position, last_position)` entries past `head.json`'s inline cap for cold archive and PITR reads. |
| `gen-{g}/consumers/{ns}/{ks}/{consumer}.json` | CAS | Consumer group registry (updated at most every `60 s`): `created_by`, `recent_principals` (newest 10), `last_active_at_ms`, `lag`, `dead_letter_count`, `dropping`. |
| `gen-{g}/consumers/{ns}/{ks}/{consumer}.dropped` | Create | 30-day drop marker so `EnsureConsumer` reports `recreated = true` when a dropped group restarts. |
| `gen-{g}/advice/{node_id}/{YYYYMMDDTHHMM}.json` | Create | Per-node sampled query-shape summaries emitted every `10 min`, retained `7 d`, merged by `GetIndexAdvice`. |
| `gen-{g}/audit/{YYYYMMDD}/{ulid}.json` | Create | Immutable audit records for schema applies, drops, consumer drops, restores, and unsafe recovery. |
| `gen-{g}/pitr/{YYYYMMDDTHH}/checkpoint.json` | Create | Hourly PITR checkpoint metadata (`7 d` default window). |

### 5.1 Node Liveness Record (`cluster/nodes/{node_id}`)

Checked stream fencing records a `retired_through` incarnation floor at the heartbeat key. An older published heartbeat can carry the floor and continue renewing. Renewal preserves the floor and rejects incarnations at or below it, except for the exact heartbeat still present. Keep this state while a retired boot can still renew. Cancelling a retirement intent adds or increments `fence_cancellations` to consume the pending heartbeat CAS token without recording a renewal. If the cancellation wins a create race at a missing heartbeat key, the new object contains `node_id`, a zero `retired_through`, and the cancellation counter. Keep heartbeat keys while a pending retirement may use their CAS tokens.

```json
{
  "schema_version": 1,
  "node_id": "node-a",
  "zone": "zone-a",
  "node_epoch": 4,
  "advertise_addr": "http://10.0.1.12:7400",
  "renewed_at_ms": 1793664000000,
  "capabilities": {
    "log_device": "local-file",
    "memory_bytes": 17179869184,
    "profiles": ["object", "memory-object", "full"]
  },
  "degraded_owned": ["0000000000000001"],
  "degraded_owned_truncated": false,
  "oblog_owned": ["0000000000000009"],
  "oblog_owned_truncated": false
}
```

- `degraded_owned` and `oblog_owned` are each capped at `1,000` partition IDs with a truncation flag so peers can locate any one-member partition whose owner expired without scanning every partition head. If either `*_truncated` flag is `true` on an expired node, takeover candidates fall back to a bounded `LIST gen-{g}/partitions/` scan ([protocol.md](protocol.md#53-owner-loss--takeover)).
- `capabilities.log_device` is `"none"`, `"local-file"`, or `"volume-file"`. Stateless pods (`"none"`) advertise `["object", "memory-object"]` only.
- Before publishing liveness or using its local identity, a boot must confirm a CAS reservation of a strictly newer `node_epoch`. Keep the reservation for as long as the node ID can be reused. The record stores `node_epoch` and an unsigned `checksum_crc32c` over the UTF-8 bytes of the node ID, a literal `:`, and the decimal `node_epoch`. On first reservation, the runtime uses the maximum of the available liveness hint and the retained incarnation stamps in authoritative heads (`partitions/{pid}/head`) and their checkpoint chains. If a listed head or referenced checkpoint cannot be read and validated, boot fails. Upgrade every process that can boot with the same node ID before using its reservation. A boot with an indeterminate reservation ends without using the attempted incarnation.

### 5.2 Partition Head Record (`partitions/{pid}/head`)

```json
{
  "schema_version": 1,
  "partition_id": "0000000000000001",
  "keyspace": "default/products",
  "keyspace_id": 1,
  "head_version": 14,
  "epoch": 7,
  "owner": "node-a",
  "owner_node_epoch": 4,
  "replicas": ["node-a", "node-b"],
  "rf": 2,
  "target_rf": 2,
  "degraded": false,
  "joint_replicas": null,
  "standby": [],
  "fresh_members": [],
  "followers": [],
  "tier_profile": "full",
  "retention_class": "standard",
  "state": "active",
  "range": { "min_key_hex": "", "max_key_hex": "" },
  "split_in_progress": null,
  "split_result": null,
  "profile_change": null,
  "profile_history": [],
  "owner_history": [
    {
      "partition_epoch": 6,
      "node_id": "node-b",
      "node_epoch": 3,
      "first_position": 1,
      "last_position": 1000
    },
    {
      "partition_epoch": 7,
      "node_id": "node-a",
      "node_epoch": 4,
      "first_position": 1001,
      "last_position": null
    }
  ],
  "updated_at_ms": 1793664001234
}
```

Key invariants on the head record:
- The head revision strictly increases on every logical head transition, including same-epoch updates such as activation, so secondary-store mirroring paths (`head/v-{head_version}`) never collide. Inline-only heads use `revision` (and readers accept the legacy `head_version` spelling). The same CAS that publishes the first `history_checkpoint` switches the field to `checkpoint_revision` and adds `history_checkpoint_crc32c`, an unsigned 32-bit CRC32C over the UTF-8 compact JSON array `[history_checkpoint, owner_history]`. Encode the inline map in ascending numeric epoch order with decimal string keys. Encode entry fields as specified for checkpoints below. Checkpointed heads require all three fields. Readers verify the checksum before accepting the head or returning its CAS token. Legacy writers require `revision` or `head_version`, so they cannot load checkpointed heads for updates. Upgrade all eligible writers before allowing partitions to reach their first spill during a rolling upgrade.
- A staged RF-1 activation records `a5_archive_mode: "staged"` with its boot stamp, barrier, and published A5 watermark. Owners need a staged uploader to rehydrate or advance that epoch. An absent mode indicates `legacy`. Heads with staged mode in inline or checkpointed history use `staged_a5_revision`. The first CAS that spills a staged entry records its epoch in `staged_a5_checkpoint_epoch`, which subsequent head updates preserve. When that marker is present, `history_checkpoint_crc32c` covers `[history_checkpoint, owner_history, staged_a5_checkpoint_epoch]`, using the same compact JSON encoding. Pending checked fencing uses `retirement_staged_a5_revision` for these heads. Upgrade eligible readers and writers to support these fields before enabling staged activation.
- A protected staged owner can publish an irreversible shared-only A5 cutover at its current epoch. The cutover CAS records `shared_a5_since_epoch` and changes the current entry's mode to `shared` without advancing the watermark. Future degraded activations record `shared` with their barrier. Quorum epochs retain the cutover marker. Heads carrying it use `shared_a5_revision` or `retirement_shared_a5_revision` during checked fencing. When a history checkpoint exists, its head checksum covers `[history_checkpoint, owner_history, staged_a5_checkpoint_epoch, shared_a5_since_epoch]`, using JSON `null` for an absent staged checkpoint epoch.
- Checked fencing conditionally writes `boot_retirement` into the authorizing head. The record stores the original logical head token, an increasing serial, and one operation. The `intent` operation records the target boot and exact heartbeat CAS precondition. Once retirement is durable, a second head CAS reserves `stream_fence` with the uploader ID, retention class, and STFN fields for the exact slot. Readers keep the logical token. Head writers use the physical token and consume the heartbeat precondition or resolve the reserved slot before replacing the head or operation. A valid segment also resolves the slot. A sealed slot bars head updates that would reuse its retired uploader boot. When replacing the operation, writers record `owner_stream_sealed` if the seal belongs to the current owner boot. Intent records use `retirement_revision` or `retirement_checkpoint_revision` to fence legacy head writers. Enable checked fencing after all head and heartbeat writers support this format.
- A legacy A5 head can pin an immutable journal cut through a dedicated conditional update. The candidate must name the observed revision, owner, boot, epoch and preceding reference, and the retry expiration entry must be at or below the acknowledged A5 watermark. The writer observes the physical head token before registering the owner boot, generation, partition and head epoch with the boot registry (§4.2). Before a newer heartbeat or checked retirement can supersede that boot, the fence closes admission and invalidates the physical token of each matching unreserved head by CAS, preserving its recovery evidence. An existing reservation or a competing head CAS also consumes the physical token. Pins preserve the logical revision and change the physical token by replacing the checked cut reference. A fence uses `journal_cut_fence_revision` and adds or increments a positive `journal_cut_fence_serial` to change the token while preserving the logical head. This revision spelling requires both the serial and `journal_cut_fence_crc32c`. The checksum covers the UTF-8 compact JSON array `[generation, partition_id, revision, shared_a5_since_epoch, has_staged_a5_history, history_checkpoint, archived_journal_cut, journal_cut_fence_serial]`, with JSON `null` for absent optional fields. Readers validate the fence fields and the existing recovery checksums before accepting the head or its token. A later head transition or a pin with a new cut reference uses the applicable ordinary revision spelling and omits the fence fields. After an indeterminate or conflicting fence write, durable readback must confirm that the physical token changed. The pin checks boot supersession before submitting its exact head CAS. Following an indeterminate result, it recognizes an exact decoded match as committed and a changed physical token as a conflict. Callers receive the logical head token.
- Cut pin slots use `cut_head_epoch` in place of the manifest slot's `epoch` field and use `grants/{boot}/{generation}/{partition}/cut-head-{epoch}` for their grants. The required unsigned 32-bit `cut_slot_crc32c` covers the UTF-8 compact JSON array `["cut_head_epoch", boot, generation, partition, cut_head_epoch]`. Readers validate it before using the slot for admission or fence progress. Upgrade eligible head readers, head writers, liveness renewers, and checked retirement writers before pinning journal cuts.
- All other head updates carry `archived_journal_cut` unchanged. Heads carrying a cut use `journal_cut_revision` for ordinary updates. Checked fencing on those heads uses `retirement_journal_cut_revision`. The required `journal_cut_crc32c` covers the UTF-8 compact JSON array `[generation, partition_id, shared_a5_since_epoch, has_staged_a5_history, history_checkpoint, archived_journal_cut]`. Use JSON `null` for an absent shared cutover marker or history checkpoint path. Encode the reference object with `head_revision` first and `digest` second, using a decimal byte array. For generation 1, partition `p0`, no shared marker, no staged history, no checkpoint, and a revision-2 reference with an all-zero digest, the checksum is `0xbbff1688`. `has_staged_a5_history` is true when inline history contains a staged epoch or `staged_a5_checkpoint_epoch` is present. Existing history checkpoint checksums still apply.
- `state` is strictly `"active"`, `"split"`, or `"dropped"`. Runtime observations (`Regrowing`, `Throttled`, `FailingOver`) are never stored in the head.
- `rf` MUST equal `replicas.len()`; `degraded` MUST equal `(tier_profile == "full" && replicas.len() < target_rf)`.
- `joint_replicas` is non-null whenever a set change is in progress **or** whenever `replicas.len() == 1` (including `object` / `memory-object` profiles) until the epoch commits its barrier and clears `joint_replicas` via same-epoch CAS activation.
- `owner_history` entries carry `partition_epoch`, `node_id`, `node_epoch`, `first_position` (populated on activation), and `last_position`. A present `first_position` must be at least 1 in both inline history and checkpoints. Inline `owner_history` in `head.json` is capped (default `64` recent entries) so CAS payloads stay small; **entries MUST NOT be dropped while any archived segment within the partition's retention or PITR window still references their `upload_epoch`**. Before trimming inline entries from `head.json`, the owner MUST write an immutable overflow checkpoint (`gen-{g}/partitions/{pid}/history/e-{max_epoch:012}.json`, `PutMode::Create`, chained to the previous checkpoint if any) and record its path in `head.history_checkpoint`. `ArchiveReader` consults `history_checkpoint` whenever a segment's `upload_epoch` predates inline `owner_history`.
- Checkpoints encode `schema_version: 1`, `generation`, `partition_id`, an optional `previous` checkpoint path, and `entries` in ascending partition epoch order. The required `checksum_crc32c` is an unsigned 32-bit CRC32C over the UTF-8 compact JSON encoding of those payload fields in the order listed. Encode entry fields in order as `partition_epoch`, `node_id`, `node_epoch`, `first_position`, `last_position`, `a5_archive_mode` (omit for `legacy`), and `abandoned` (omit when false). Omit absent optional fields and encode a missing `node_epoch` as zero when computing the checksum. Readers verify the checksum before using entries or following the predecessor.
- Each checkpoint contains at most 64 entries. Its last epoch matches the filename, and every entry follows the previous checkpoint's last epoch. The head's inline history follows the newest checkpoint's last epoch. Writers spill exactly the oldest entry when advancing a full inline history. Competing proposals that read the same head produce the same checkpoint, so an orphan from a failed CAS can be reused. Prepare the checkpoint from the token-matched head and confirm its durability before publishing its reference with the head CAS. In full-tier degraded takeover, the successor CAS also publishes the A6 fence reference and revokes the previous owner’s authority. Confirm the referenced fence before successor recovery and activation, retrying its create if the winning owner stops after the CAS.
- On degraded activation, `owner_history[epoch].last_position` records the uploaded barrier. The owner advances it monotonically by same-epoch head CAS after uploading an A5 batch and before acknowledging it. An epoch change carries the acknowledged position plus one, or its predecessor's pending `next_seq`, as a recovery floor in `archive_fence`. Takeover also takes the maximum with the live upload scan. The floor refers to the partition journal and survives reconfiguration and a change in the fenced survivor. Recovery must place its barrier at or after `next_seq`. Fenced restore requires a recorded A5 position from the last activation and verifies coverage of both watermarks and any later live A5 upload.
- Head CAS preserves the retention class while the current activation has an acknowledged A5 position, an unactivated claim carries an A5 floor, or sealed recovery is pending. This keeps the final recovery stream in the class that holds the required journal prefix.
- A head CAS preserves all retained history from the token-matched head. A successor epoch starts unactivated with no `first_position`. Same-epoch activation may record the first barrier position together with the local owner's established boot incarnation. Legacy activated heads can omit the barrier position. Ownership-changing takeover stamps the boot incarnation on its new epoch when available. An intact owner restarting under a different established incarnation keeps its replica configuration and activates a successor epoch before serving writes. The prior epoch retains its original uploader evidence. After all eligible readers and writers support the `abandoned` field, a takeover can explicitly record it for a still-unactivated predecessor in the successor CAS. An ordinary restart of a boot-stamped degraded full-profile claim with an archive fence and no prior quorum also records abandonment in its successor CAS when the predecessor has no recorded log positions. All eligible readers and writers for these partitions must support the checkpointed abandonment marker. Restore skips only explicitly abandoned epochs when looking for the last activation.
- An opt-in degraded full-profile takeover writes `sealed_recovery_required: true` on its boot-stamped unactivated head. Ordinary recovery defers while this field is set. The same boot can retry sealed restore under the pinned head. After the claimant's incarnation expires, a sealed successor marks it abandoned and carries the pending A5 recovery floor in the same CAS. A sealed takeover records an optional `sealed_recovery_anchor` in the claim CAS. It can also fill in a missing anchor on an existing claim before replay. The anchor's `point` identifies the verified journal prefix, and `digest` is a 32-byte SHA-256 array. A retry preserves an existing anchor and verifies its digest against the durable prefix or against the prefix reconstructed by replay from an earlier verified point. A local anchor must agree with the pinned activation history. The digest hashes the ASCII string `stratadb sealed recovery anchor v1`, the partition ID byte length and bytes, and the generation. Then it hashes each contiguous entry through the anchor as position, epoch, payload byte length, and payload bytes. Integers in the digest input are unsigned 64-bit little-endian. Successful activation removes the sealed recovery fields. Enable this mode after all eligible readers and writers support the sealed claim fields and the checkpointed abandonment marker.
- `fresh_members` stamps each learner or newly placed member with `{ "node_id": "...", "node_epoch": 5 }` so a node that crashes and wipes its disk (bumping `node_epoch`) can never mistake its empty disk for a fresh placement.
- `profile_change` holds advisory intent (`from_profile`, `to_profile`, `started_at_ms`); `profile_history` records every committed switch (`seal_position`, `old_log_last_position`, `from_profile`, `to_profile`, `switch_epoch`).

### 5.3 Keyspace Schema Record (`keyspaces/{ns}/{ks}/schema.json`)

```json
{
  "generation": 1,
  "keyspace_id": 1,
  "namespace": "storefront",
  "keyspace": "products",
  "schema_version": 3,
  "state_version": 5,
  "state": "active",
  "purge_after_ms": null,
  "tier_profile": "full",
  "retention_class": "standard",
  "key_levels": [
    { "name": "department", "level_type": "string" },
    { "name": "category", "level_type": "string" },
    { "name": "brand", "level_type": "string" },
    { "name": "model", "level_type": "string" },
    { "name": "sku", "level_type": "string" }
  ],
  "group_depth": 2,
  "max_group_bytes": null,
  "feed_images": "new-and-old",
  "default_ttl_s": null,
  "indexes": [
    {
      "name": "by_brand",
      "kind": "global",
      "fields": ["/brand", "/price"],
      "state": "active"
    }
  ],
  "updated_at_ms": 1793664000000
}
```

- `schema_version` increments ONLY on declared schema mutations (`ApplySchema`, `AlterKeyspace`).
- `state_version` increments on engine-internal state transitions (e.g., index `building` → `active` under the `schema` lease) so background transitions never cause `SCHEMA_VERSION_CONFLICT` for concurrent `ApplySchema` runs.

### 5.4 Secondary-Store Dual Upload Mirroring (Opt-In Seam)

The `ObjectStore` role seam (`primary` + optional `secondary`) is preserved for future opt-in cross-region / cross-cloud DR. When enabled, nodes mirror immutable objects (`segments/`, `history/`, `sst/`, `manifests/m-*`, `manifests/cuts/`, `journal-cuts/`, `catalogs/`, `keyspace_ids/`, `routing/v-*`, `pitr/`, `audit/`, `degraded/`) plus versioned copies of mutable records (`head/v-{head_version}.json`, `schema/v-{schema_version}-{state_version}.json`) to the secondary `ObjectStore`. Liveness records, named leases, and consumer registries are NOT mirrored (they are meaningless in a restored cluster).
