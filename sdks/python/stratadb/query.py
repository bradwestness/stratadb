"""Time-travel (`get_as_of`, `history`), `aggregate` pushdown, and live `watch_batch` helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .client import CallResult, StrataClient


class StrataQueryClient:
    """Exploratory query extension client (`get_as_of`, `history`, `aggregate`, `watch_batch`)."""

    def __init__(self, client: StrataClient) -> None:
        self._client = client

    def get_as_of(
        self,
        key: list[Any],
        as_of_micros: int,
        *,
        consistency: str | None = None,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        payload: dict[str, Any] = {
            "keyspace": self._client._ks_ref(namespace, keyspace),
            "key": list(key),
            "as_of_micros": int(as_of_micros),
        }
        if consistency is not None:
            payload["consistency"] = consistency
        return self._client._post_rpc("/strata.v1.StrataData/Get", payload, is_write=False)

    def history(
        self,
        key: list[Any],
        *,
        as_of_micros: int | None = None,
        since_micros: int | None = None,
        limit: int = 100,
        reverse: bool = False,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        payload: dict[str, Any] = {
            "keyspace": self._client._ks_ref(namespace, keyspace),
            "key": list(key),
            "limit": int(limit),
            "reverse": bool(reverse),
        }
        if as_of_micros is not None:
            payload["as_of_micros"] = int(as_of_micros)
        if since_micros is not None:
            payload["since_micros"] = int(since_micros)
        return self._client._post_rpc("/strata.v1.StrataData/History", payload, is_write=False)

    def aggregate(
        self,
        pattern: list[Any],
        metrics: list[dict[str, Any]],
        *,
        group_by: list[str] | None = None,
        filter_cel: str | None = None,
        consistency: str | None = None,
        include_metrics: bool = False,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        payload: dict[str, Any] = {
            "keyspace": self._client._ks_ref(namespace, keyspace),
            "pattern": list(pattern),
            "metrics": list(metrics),
            "include_metrics": bool(include_metrics),
        }
        if group_by is not None:
            payload["group_by"] = list(group_by)
        if filter_cel is not None:
            payload["filter_cel"] = filter_cel
        if consistency is not None:
            payload["consistency"] = consistency
        return self._client._post_rpc("/strata.v1.StrataData/Aggregate", payload, is_write=False)

    def watch_batch(
        self,
        pattern: list[Any],
        *,
        filter_cel: str | None = None,
        include_initial: bool = False,
        partition_id: str | None = None,
        max_items: int = 100,
        wait_ms: int = 200,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        payload: dict[str, Any] = {
            "keyspace": self._client._ks_ref(namespace, keyspace),
            "pattern": list(pattern),
            "include_initial": bool(include_initial),
            "max_items": int(max_items),
            "wait_ms": int(wait_ms),
        }
        if filter_cel is not None:
            payload["filter_cel"] = filter_cel
        if partition_id is not None:
            payload["partition_id"] = partition_id
        return self._client._post_rpc("/strata.v1.StrataFeed/Watch", payload, is_write=False)
