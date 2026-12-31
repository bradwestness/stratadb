"""Brokerless competing-consumer client (`StrataFeed/Consume*`) for KEDA worker scaling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Sequence

if TYPE_CHECKING:
    from .client import StrataClient

_MAX_PULL_RECORDS = 1024


def _as_int(val: Any, default: int = 0) -> int:
    if val is None or isinstance(val, bool):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _clamp_pull_limit(limit: int) -> int:
    return min(_MAX_PULL_RECORDS, max(1, int(limit)))


@dataclass(frozen=True)
class LeasedFeedRecord:
    partition_id: str
    delivery_id: int
    op_index: int
    attempt: int
    lease_expires_at_ms: int
    change: dict[str, Any]


@dataclass(frozen=True)
class ConsumePullResult:
    records: list[LeasedFeedRecord]
    acked_floor: int
    lag_entries: int
    in_flight: int
    sealed_children: list[str]


@dataclass(frozen=True)
class CompetingBatchOutcome:
    processed: int
    nacked: int


class CompetingFeedConsumer:
    """High-level brokerless competing-consumer client (`KEY_STICKY` default or `UNORDERED`)."""

    def __init__(
        self,
        client: StrataClient,
        consumer_group: str,
        worker_id: str,
        *,
        namespace: str | None = None,
        keyspace: str | None = None,
        mode: str = "KEY_STICKY",
        max_records: int = 32,
        visibility_timeout_ms: int = 30_000,
        max_delivery_attempts: int = 5,
    ) -> None:
        self._client = client
        self._ks = {
            "namespace": namespace or client.default_keyspace["namespace"],
            "keyspace": keyspace or client.default_keyspace["keyspace"],
        }
        self._consumer_group = consumer_group
        self._worker_id = worker_id
        self._mode = mode
        self._max_records = _clamp_pull_limit(max_records)
        self._visibility_timeout_ms = visibility_timeout_ms
        self._max_delivery_attempts = max_delivery_attempts
        self._active_partitions: list[str] = []
        self._drainable_partitions: set[str] = set()
        self._sealed_partitions: set[str] = set()

    def discover_partitions(self) -> list[str]:
        res = self._client.get_routing(
            namespace=self._ks["namespace"],
            keyspace=self._ks["keyspace"],
        )
        for part in res.value.get("partitions") or []:
            if not isinstance(part, dict):
                continue
            pid = part.get("partition_id")
            if isinstance(pid, str) and pid and pid not in self._sealed_partitions and pid not in self._active_partitions:
                self._active_partitions.append(pid)
        return list(self._active_partitions)

    def pull_partition(
        self,
        partition_id: str,
        max_records: int | None = None,
    ) -> ConsumePullResult:
        limit = _clamp_pull_limit(max_records if max_records is not None else self._max_records)
        res = self._client._post_rpc(
            "/strata.v1.StrataFeed/ConsumePull",
            {
                "keyspace": self._ks,
                "consumer_group": self._consumer_group,
                "partition_id": partition_id,
                "worker_id": self._worker_id,
                "mode": self._mode,
                "max_records": limit,
                "visibility_timeout_ms": self._visibility_timeout_ms,
                "max_delivery_attempts": self._max_delivery_attempts,
            },
            is_write=False,
        )
        records = [
            LeasedFeedRecord(
                partition_id=partition_id,
                delivery_id=_as_int(r.get("delivery_id"), 0),
                op_index=_as_int(r.get("op_index"), 0),
                attempt=max(1, _as_int(r.get("attempt"), 1)),
                lease_expires_at_ms=_as_int(r.get("lease_expires_at_ms"), 0),
                change=dict(r.get("change")) if isinstance(r.get("change"), dict) else {},
            )
            for r in (res.value.get("records") or [])
            if isinstance(r, dict)
        ]
        if partition_id not in self._sealed_partitions and partition_id not in self._active_partitions:
            self._active_partitions.append(partition_id)
        if records:
            self._drainable_partitions.add(partition_id)
        sealed = res.value.get("sealed")
        sealed_children: list[str] = []
        if isinstance(sealed, dict):
            self._sealed_partitions.add(partition_id)
            if partition_id in self._active_partitions:
                self._active_partitions.remove(partition_id)
            for child in sealed.get("child_partition_ids") or []:
                if isinstance(child, str) and child:
                    sealed_children.append(child)
                    if child not in self._sealed_partitions and child not in self._active_partitions:
                        self._active_partitions.append(child)
        return ConsumePullResult(
            records=records,
            acked_floor=_as_int(res.value.get("acked_floor"), 0),
            lag_entries=_as_int(res.value.get("lag_entries"), 0),
            in_flight=_as_int(res.value.get("in_flight"), 0),
            sealed_children=sealed_children,
        )

    def pull(self, max_records: int | None = None) -> list[LeasedFeedRecord]:
        if not self._active_partitions:
            self.discover_partitions()
        remaining = _clamp_pull_limit(max_records if max_records is not None else self._max_records)
        out: list[LeasedFeedRecord] = []
        for pid in list(self._active_partitions):
            if remaining <= 0:
                break
            try:
                res = self.pull_partition(pid, remaining)
                out.extend(res.records)
                remaining -= len(res.records)
            except Exception:
                if out:
                    return out
                raise
        return out

    def ack(self, partition_id: str, delivery_ids: Sequence[int]) -> int:
        ids = [int(i) for i in delivery_ids]
        if not ids:
            return 0
        res = self._client._post_rpc(
            "/strata.v1.StrataFeed/ConsumeAck",
            {
                "keyspace": self._ks,
                "consumer_group": self._consumer_group,
                "partition_id": partition_id,
                "worker_id": self._worker_id,
                "delivery_ids": ids,
            },
            is_write=False,
        )
        return _as_int(res.value.get("acked_count"), 0)

    def nack(
        self,
        partition_id: str,
        delivery_id: int,
        reason: str = "",
        *,
        terminal: bool = False,
    ) -> str:
        res = self._client._post_rpc(
            "/strata.v1.StrataFeed/ConsumeNack",
            {
                "keyspace": self._ks,
                "consumer_group": self._consumer_group,
                "partition_id": partition_id,
                "worker_id": self._worker_id,
                "delivery_id": int(delivery_id),
                "reason": reason,
                "terminal": terminal,
            },
            is_write=False,
        )
        outcome = res.value.get("outcome")
        return str(outcome) if outcome is not None else "stale"

    def extend_lease(self, partition_id: str, delivery_ids: Sequence[int]) -> int:
        ids = [int(i) for i in delivery_ids]
        if not ids:
            return 0
        res = self._client._post_rpc(
            "/strata.v1.StrataFeed/ConsumeExtendLease",
            {
                "keyspace": self._ks,
                "consumer_group": self._consumer_group,
                "partition_id": partition_id,
                "worker_id": self._worker_id,
                "delivery_ids": ids,
            },
            is_write=False,
        )
        return _as_int(res.value.get("extended_count"), 0)

    def drain(self, *, graceful: bool = True) -> int:
        released = 0
        targets = list(dict.fromkeys([*self._active_partitions, *sorted(self._drainable_partitions)]))
        for pid in targets:
            res = self._client._post_rpc(
                "/strata.v1.StrataFeed/ConsumeRelease",
                {
                    "keyspace": self._ks,
                    "consumer_group": self._consumer_group,
                    "partition_id": pid,
                    "worker_id": self._worker_id,
                    "graceful": graceful,
                },
                is_write=False,
            )
            released += _as_int(res.value.get("released_count"), 0)
            self._drainable_partitions.discard(pid)
        return released

    def poll_and_process(
        self,
        handler: Callable[[LeasedFeedRecord], None],
        *,
        max_records: int | None = None,
    ) -> CompetingBatchOutcome:
        records = self.pull(max_records)
        acks: dict[str, list[int]] = {}
        processed = 0
        nacked = 0
        first_err: Exception | None = None
        for rec in records:
            try:
                handler(rec)
                acks.setdefault(rec.partition_id, []).append(rec.delivery_id)
                processed += 1
            except Exception as exc:
                try:
                    self.nack(rec.partition_id, rec.delivery_id, str(exc), terminal=False)
                except Exception as nack_exc:
                    if first_err is None:
                        first_err = nack_exc
                nacked += 1
        for pid, ids in acks.items():
            try:
                self.ack(pid, ids)
            except Exception as ack_exc:
                if first_err is None:
                    first_err = ack_exc
        if first_err is not None:
            raise first_err
        return CompetingBatchOutcome(processed=processed, nacked=nacked)
