"""Canonical language-neutral StrataDB SDK error taxonomy (`specs/client-behavior.md` §7)."""

from __future__ import annotations

from typing import Any


class StrataError(Exception):
    """Structured StrataDB error that never leaks transport exception types."""

    def __init__(
        self,
        kind: str,
        message: str,
        *,
        reason: str | None = None,
        outcome_unknown: bool = False,
        attempts: int = 1,
        retry_after_ms: int | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.reason = reason if reason is not None else kind
        self.message = message
        self.outcome_unknown = outcome_unknown
        self.attempts = attempts
        self.retry_after_ms = retry_after_ms


def map_http_status_to_error(
    status: int,
    body: dict[str, Any] | None,
    attempts: int,
) -> StrataError:
    payload = body or {}
    reason = str(payload.get("reason") or "")
    message = str(payload.get("message") or f"HTTP {status}")
    meta = payload.get("metadata")
    retry_after_ms: int | None = None
    if isinstance(meta, dict) and "retry_after_ms" in meta:
        try:
            retry_after_ms = int(meta["retry_after_ms"])
        except (TypeError, ValueError):
            retry_after_ms = None

    kind = "Internal"
    if status == 409 and reason == "IDEMPOTENCY_CONFLICT":
        kind = "IdempotencyConflict"
    elif status == 409:
        kind = "VersionConflict"
    elif status == 412 and reason == "CONDITION_FAILED":
        kind = "ConditionFailed"
    elif status == 412:
        kind = "PatchFailed"
    elif status == 404 and reason == "KEYSPACE_NOT_FOUND":
        kind = "KeyspaceNotFound"
    elif status == 404:
        kind = "NotFound"
    elif status == 400:
        kind = "InvalidArgument"
    elif status == 401:
        kind = "Unauthenticated"
    elif status == 403:
        kind = "PermissionDenied"
    elif status == 429:
        kind = "RateLimited"
    elif status == 503:
        kind = "Unavailable"

    return StrataError(
        kind,
        message,
        reason=reason,
        attempts=attempts,
        retry_after_ms=retry_after_ms,
    )
