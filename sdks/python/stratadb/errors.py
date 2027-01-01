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
        redirect_endpoint: str | None = None,
        routing_version: int | None = None,
        namespace: str | None = None,
        required_level: str | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.reason = reason if reason is not None else kind
        self.message = message
        self.outcome_unknown = outcome_unknown
        self.attempts = attempts
        self.retry_after_ms = retry_after_ms
        self.redirect_endpoint = redirect_endpoint
        self.routing_version = routing_version
        self.namespace = namespace
        self.required_level = required_level


def map_http_status_to_error(
    status: int,
    body: dict[str, Any] | None,
    attempts: int,
) -> StrataError:
    payload = body or {}
    reason = str(payload.get("reason") or "")
    message = str(payload.get("message") or f"HTTP {status}")
    meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}

    raw_retry = payload.get("retry_after_ms")
    if raw_retry is None:
        raw_retry = meta.get("retry_after_ms")
    retry_after_ms: int | None = None
    if raw_retry is not None:
        try:
            retry_after_ms = int(raw_retry)
        except (TypeError, ValueError):
            retry_after_ms = None

    redirect_endpoint: str | None = None
    routing_version: int | None = None
    redirect_obj = payload.get("moved") if isinstance(payload.get("moved"), dict) else (
        payload.get("not_owner") if isinstance(payload.get("not_owner"), dict) else None
    )
    if redirect_obj is not None:
        if isinstance(redirect_obj.get("owner_addr"), str):
            redirect_endpoint = redirect_obj["owner_addr"]
        if isinstance(redirect_obj.get("routing_version"), int):
            routing_version = redirect_obj["routing_version"]
    if redirect_endpoint is None and isinstance(meta.get("owner_addr"), str):
        redirect_endpoint = meta["owner_addr"]

    kind = "Internal"
    if status == 410 or reason == "POSITION_EXPIRED":
        kind = "PositionExpired"
    elif reason == "MOVED" or "moved" in payload:
        kind = "Moved"
    elif reason == "NOT_OWNER" or "not_owner" in payload:
        kind = "NotOwner"
    elif status == 409 and reason == "IDEMPOTENCY_CONFLICT":
        kind = "IdempotencyConflict"
    elif status in (409, 412) and reason == "CONDITION_FAILED":
        kind = "ConditionFailed"
    elif status == 409:
        kind = "VersionConflict"
    elif status == 412:
        kind = "PatchFailed"
    elif status == 404 and reason == "KEYSPACE_DROPPED":
        kind = "KeyspaceDropped"
    elif status == 404 and reason == "KEYSPACE_NOT_FOUND":
        kind = "KeyspaceNotFound"
    elif status == 404:
        kind = "NotFound"
    elif status == 400 and reason == "LIMIT_EXCEEDED":
        kind = "LimitExceeded"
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
        redirect_endpoint=redirect_endpoint,
        routing_version=routing_version,
        namespace=meta.get("namespace") if isinstance(meta.get("namespace"), str) else None,
        required_level=(
            meta.get("required_level") if isinstance(meta.get("required_level"), str) else None
        ),
    )


def _is_archived_durability(val: Any) -> bool:
    if isinstance(val, bool):
        return False
    if val == 2:
        return True
    if isinstance(val, str):
        return val.strip().lower() in ("archived", "durability_archived")
    return False


def verify_achieved_durability(
    requested: Any,
    parsed: dict[str, Any],
    attempts: int,
) -> None:
    """Enforces that ARCHIVED write requests receive explicit ARCHIVED confirmation."""
    if not _is_archived_durability(requested):
        return
    if not _is_archived_durability(parsed.get("achieved_durability")):
        raise StrataError(
            "Unavailable",
            "server did not confirm requested ARCHIVED durability",
            reason="ARCHIVE_DURABILITY_UNCONFIRMED",
            outcome_unknown=True,
            attempts=attempts,
        )
