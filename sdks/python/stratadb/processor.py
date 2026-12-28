"""Scale-out ChangeFeedProcessor with single-record poison isolation and DLQ replay."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Sequence

from .errors import StrataError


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


def deadletter_idempotency_key(consumer_group: str, partition_id: str, position: int) -> str:
    return f"dlq:{consumer_group}:{partition_id}:{position}"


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
                    idempotency_key=deadletter_idempotency_key(
                        self._consumer_group, rec.partition_id, rec.position
                    ),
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
