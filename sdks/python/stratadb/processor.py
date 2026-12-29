"""Scale-out ChangeFeedProcessor + live server-backed LiveChangeFeedProcessor (`DL-01`..`DL-05`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Sequence

from .errors import StrataError

if TYPE_CHECKING:
    from .client import CallResult, StrataClient


@dataclass(frozen=True)
class FeedRecord:
    partition_id: str
    position: int
    key: list[Any]
    payload: Any


@dataclass(frozen=True)
class PoisonChange:
    record: FeedRecord
    reason: str
    attempts: int
    idempotency_key: str


@dataclass(frozen=True)
class BatchOutcome:
    processed: int
    dead_lettered: list[PoisonChange]


def deadletter_idempotency_key(partition_id: str, position: int, op_index: int = 0) -> str:
    """Canonical dead-letter idempotency key (`dl:{partition_id}:{position}:{op_index}`)."""
    return f"dl:{partition_id}:{position}:{op_index}"


class ChangeFeedProcessor:
    def __init__(
        self,
        consumer_group: str,
        *,
        policy: str = "DeadLetter",
        max_attempts: int = 5,
        on_poison: Callable[[PoisonChange], None] | None = None,
    ) -> None:
        self._consumer_group = consumer_group
        self._policy = policy
        self._max_attempts = max(1, max_attempts)
        self._on_poison = on_poison
        self._dead_letters: list[PoisonChange] = []

    def process_batch(
        self,
        records: Sequence[FeedRecord],
        handler: Callable[[FeedRecord], None],
    ) -> BatchOutcome:
        processed = 0
        newly_dead: list[PoisonChange] = []
        for rec in records:
            last_err: Exception | None = None
            attempts_used = 0
            succeeded = False
            for attempt in range(1, self._max_attempts + 1):
                attempts_used = attempt
                try:
                    handler(rec)
                    succeeded = True
                    processed += 1
                    break
                except Exception as exc:
                    last_err = exc
                    if isinstance(exc, StrataError) and exc.kind == "Deserialization":
                        break
            if not succeeded:
                poison = PoisonChange(
                    record=rec,
                    reason=str(last_err or "unknown handler error"),
                    attempts=attempts_used,
                    idempotency_key=deadletter_idempotency_key(rec.partition_id, rec.position, 0),
                )
                if self._policy == "Stop":
                    raise StrataError("PoisonStop", poison.reason, attempts=poison.attempts)
                if self._policy == "Handler" and self._on_poison is not None:
                    self._on_poison(poison)
                else:
                    self._dead_letters.append(poison)
                    newly_dead.append(poison)
        return BatchOutcome(processed=processed, dead_lettered=newly_dead)

    def replay_dead_letters(self, handler: Callable[[FeedRecord], None]) -> int:
        remaining: list[PoisonChange] = []
        replayed = 0
        for item in self._dead_letters:
            try:
                handler(item.record)
                replayed += 1
            except Exception:
                remaining.append(item)
        self._dead_letters = remaining
        return replayed

    def pending_dead_letters(self) -> list[PoisonChange]:
        return list(self._dead_letters)


class LiveChangeFeedProcessor:
    """Live server-backed change-feed processor wiring EnsureConsumer, Subscribe, DLQ Put, and Checkpoint."""

    def __init__(
        self,
        client: StrataClient,
        consumer_group: str,
        *,
        namespace: str | None = None,
        keyspace: str | None = None,
        policy: str = "DeadLetter",
        max_attempts: int = 5,
        on_poison: Callable[[PoisonChange], None] | None = None,
    ) -> None:
        self._client = client
        self._consumer_group = consumer_group
        self._namespace = namespace or client.default_keyspace["namespace"]
        self._keyspace = keyspace or client.default_keyspace["keyspace"]
        self._inner = ChangeFeedProcessor(
            consumer_group,
            policy=policy,
            max_attempts=max_attempts,
            on_poison=on_poison,
        )
        self._deadletter_keyspace: str | None = None

    def start(self, *, principal: str = "python-sdk") -> CallResult:
        res = self._client.ensure_consumer(
            self._consumer_group,
            principal=principal,
            namespace=self._namespace,
            keyspace=self._keyspace,
        )
        dl = res.value.get("deadletter_keyspace")
        if isinstance(dl, str) and dl:
            self._deadletter_keyspace = dl
        return res

    def poll_and_process(
        self,
        handler: Callable[[FeedRecord], None],
        *,
        from_beginning: bool = False,
        max_items: int = 100,
    ) -> BatchOutcome:
        effective_max = max(1, max_items)
        partitions = self._discover_active_partitions()
        total_processed = 0
        total_dead: list[PoisonChange] = []
        for pid in partitions:
            outcome = self._poll_partition(pid, handler, from_beginning=from_beginning, max_items=effective_max)
            total_processed += outcome.processed
            total_dead.extend(outcome.dead_lettered)
        return BatchOutcome(processed=total_processed, dead_lettered=total_dead)

    def _discover_active_partitions(self) -> list[str | None]:
        try:
            res = self._client.get_routing(namespace=self._namespace, keyspace=self._keyspace)
        except StrataError as exc:
            if exc.kind == "NotFound":
                return [None]
            raise
        raw_parts = res.value.get("partitions")
        if not isinstance(raw_parts, list):
            return [None]
        seen: set[str] = set()
        ids: list[str | None] = []
        for part in raw_parts:
            if not isinstance(part, dict) or part.get("sealed") is True:
                continue
            pid = part.get("partition_id")
            if isinstance(pid, str) and pid and pid not in seen:
                seen.add(pid)
                ids.append(pid)
        return ids or [None]

    def _poll_partition(
        self,
        partition_id: str | None,
        handler: Callable[[FeedRecord], None],
        *,
        from_beginning: bool,
        max_items: int,
    ) -> BatchOutcome:
        ks_ref = {"namespace": self._namespace, "keyspace": self._keyspace}
        sub_req: dict[str, Any] = {
            "keyspace": ks_ref,
            "consumer_group": self._consumer_group,
            "max_items": max_items,
            "from_beginning": from_beginning,
            "from_checkpoint": not from_beginning,
        }
        if partition_id:
            sub_req["partition_id"] = partition_id
        sub_res = self._client.subscribe_batch(sub_req)
        records, safe_cursors = _parse_subscribe_response(sub_res.value, partition_id or "", max_items)

        outcome = self._inner.process_batch(records, handler)
        for poison in outcome.dead_lettered:
            self.persist_dead_letter(poison)
        if safe_cursors:
            cur_arr = [
                {"partition_id": pid, "epoch": epoch, "position": pos}
                for pid, (epoch, pos) in safe_cursors.items()
            ]
            self._client.checkpoint(
                {
                    "keyspace": ks_ref,
                    "consumer_group": self._consumer_group,
                    "cursors": cur_arr,
                }
            )
        return outcome

    def persist_dead_letter(self, poison: PoisonChange) -> CallResult:
        dl_ks = self._deadletter_keyspace or f"{self._keyspace}.deadletter.{self._consumer_group}"
        return self._client.put(
            {
                "keyspace": {"namespace": self._namespace, "keyspace": dl_ks},
                "key": [poison.record.partition_id, poison.record.position, 0],
                "json": {
                    "partitionId": poison.record.partition_id,
                    "position": poison.record.position,
                    "reason": poison.reason,
                    "attempts": poison.attempts,
                    "idempotencyKey": poison.idempotency_key,
                },
                "idempotency_key": poison.idempotency_key,
            }
        )


def _normalize_epoch(epoch: int, position: int) -> int:
    return 0 if position == 0 else max(1, epoch)


def _parse_subscribe_response(
    body: dict[str, Any],
    fallback_pid: str,
    max_items: int,
) -> tuple[list[FeedRecord], dict[str, tuple[int, int]]]:
    records: list[FeedRecord] = []
    pending: dict[str, tuple[int, int]] = {}
    inferred_safe: dict[str, tuple[int, int]] = {}
    for item in body.get("items") or []:
        if not isinstance(item, dict):
            continue
        item_type = item.get("type")
        cur = item.get("cursor") if isinstance(item.get("cursor"), dict) else {}
        if item_type == "change":
            pid = str(cur.get("partition_id") or fallback_pid)
            epoch = int(cur.get("epoch", 1))
            pos = int(cur.get("position", 0))
            if pid:
                prev = pending.get(pid)
                if prev is not None and pos > prev[1]:
                    inferred_safe[pid] = prev
                pending[pid] = (_normalize_epoch(epoch, pos), pos)
            raw_key = item.get("key")
            key = list(raw_key) if isinstance(raw_key, list) else ["<unknown>"]
            records.append(FeedRecord(pid, pos, key, item.get("payload")))
        elif item_type == "heartbeat":
            pid = str(cur.get("partition_id") or fallback_pid)
            pos = int(cur.get("position", 0))
            prev = pending.get(pid)
            if prev is not None and pos >= prev[1]:
                inferred_safe[pid] = prev
                del pending[pid]
        elif item_type == "sealed":
            pid = str(item.get("partition_id") or "")
            prev = pending.pop(pid, None)
            if prev is not None:
                inferred_safe[pid] = prev

    explicit_safe = body.get("safe_cursors")
    if isinstance(explicit_safe, list):
        server_safe: dict[str, tuple[int, int]] = {}
        for cur in explicit_safe:
            if not isinstance(cur, dict):
                continue
            pid = str(cur.get("partition_id") or "")
            if not pid:
                continue
            epoch = int(cur.get("epoch", 1))
            pos = int(cur.get("position", 0))
            server_safe[pid] = (_normalize_epoch(epoch, pos), pos)
        return records, server_safe

    if len(records) < max_items:
        inferred_safe.update(pending)
    return records, inferred_safe
