# StrataDB TLA+ Protocol Specifications

Formal TLA+ models for StrataDB's core distributed safety protocols, mirroring the invariants verified by deterministic simulation in `crates/strata-sim/`.

## Specifications

| Spec | Config | Invariants Checked |
| --- | --- | --- |
| `StrataConsensus.tla` | `StrataConsensus.cfg` | `A1` (monotonic `promised_epoch`), `A2` (prefix match), `A3` (commit <= quorum), `A4` (activation barrier before data), `A5` (degraded RF-1 upload-before-ack), `A6` (takeover fence), `I1` (durability), `I3` (log agreement), `I4` (single owner per epoch) |
| `StrataSplit.tla` | `StrataSplit.cfg` | `I7` (metadata-only split atomicity: pre-`Seal` abort safety, post-`Seal` roll-forward convergence, zero lost or duplicated keys across parent/children) |
| `StrataProfileSwitch.tla` | `StrataProfileSwitch.cfg` | `R1` (in-place tier-profile migration preserving `partition_id`, monotonic epochs, and crash roll-forward after `ProfileSeal`) |

## Running TLC Locally

```bash
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -config spec/StrataConsensus.cfg spec/StrataConsensus.tla
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -config spec/StrataSplit.cfg spec/StrataSplit.tla
java -XX:+UseParallelGC -cp tla2tools.jar tlc2.TLC -workers auto -config spec/StrataProfileSwitch.cfg spec/StrataProfileSwitch.tla
```
