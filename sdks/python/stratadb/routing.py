"""Multi-endpoint routing, full-jitter backoff, TTL & key validation, 10 s index cache, and query advisor."""

from __future__ import annotations

import datetime
import math
import random
import threading
import time
from dataclasses import dataclass
from typing import Any, Sequence

from .errors import StrataError

MAX_IMMEDIATE_REDIRECTS = 3
SCHEMA_CACHE_TTL_SECONDS = 10.0
_MAX_I64 = (1 << 63) - 1


@dataclass(frozen=True)
class QueryRecommendation:
    code: str
    severity: str
    message: str


def validate_ttl_seconds(ttl: int | float | datetime.timedelta | None) -> int | None:
    """Validates TTL is whole seconds >= 1 (`TT-05`), rejecting sub-second or zero TTLs."""
    if ttl is None:
        return None
    if isinstance(ttl, bool):
        raise StrataError("InvalidArgument", "ttl_seconds must be an integer >= 1", reason="INVALID_TTL")
    if isinstance(ttl, datetime.timedelta):
        total = ttl.total_seconds()
        if total < 1.0 or ttl.microseconds != 0:
            raise StrataError(
                "InvalidArgument",
                f"TTL timedelta must be whole seconds >= 1 s (got {ttl})",
                reason="INVALID_TTL",
            )
        return int(total)
    if isinstance(ttl, float):
        if not math.isfinite(ttl) or ttl < 1.0 or not ttl.is_integer():
            raise StrataError(
                "InvalidArgument",
                f"ttl_seconds must be whole seconds >= 1 (got {ttl})",
                reason="INVALID_TTL",
            )
        return int(ttl)
    if not isinstance(ttl, int) or ttl < 1:
        raise StrataError(
            "InvalidArgument",
            f"ttl_seconds must be >= 1 (got {ttl})",
            reason="INVALID_TTL",
        )
    return ttl


def normalize_key_components(key: Sequence[Any]) -> list[Any]:
    """Normalizes tuple key components, rejecting naive `datetime`, `NaN`, and `u64 > i64::MAX`."""
    out: list[Any] = []
    for part in key:
        if isinstance(part, datetime.datetime):
            if part.tzinfo is None or part.utcoffset() is None:
                raise StrataError(
                    "InvalidArgument",
                    "naive datetime (tzinfo=None) is rejected in tuple keys; pass timezone-aware UTC datetime",
                    reason="NAIVE_DATETIME",
                )
            micros = int(round(part.timestamp() * 1_000_000))
            out.append({"$ts": micros})
        elif isinstance(part, float) and math.isnan(part):
            raise StrataError("InvalidArgument", "NaN is rejected in tuple keys", reason="INVALID_FLOAT")
        elif isinstance(part, int) and not isinstance(part, bool) and part > _MAX_I64:
            raise StrataError(
                "InvalidArgument",
                "integer values exceeding i64::MAX are rejected in tuple keys",
                reason="INT_OVERFLOW",
            )
        else:
            out.append(part)
    return out


def normalize_endpoint_url(url: str) -> str:
    return url.strip().rstrip("/")


def is_http_endpoint(url: str) -> bool:
    lower = url.strip().lower()
    return lower.startswith("http://") or lower.startswith("https://")


def compute_backoff_seconds(attempt: int, retry_after_ms: int | None = None) -> float:
    """Computes full-jitter backoff (`50..2000 ms`, or `retry_after_ms * [1.0, 1.2]`)."""
    if retry_after_ms is not None and retry_after_ms > 0:
        jitter = 1.0 + random.random() * 0.2
        return max(0.001, (retry_after_ms * jitter) / 1000.0)
    shift = min(max(0, attempt - 1), 6)
    ceiling_ms = min(50 * (1 << shift), 2000)
    return max(0.001, (random.uniform(1.0, float(ceiling_ms))) / 1000.0)


def analyze_query(
    keys_examined: int,
    docs_returned: int,
    seeks: int,
    has_filter: bool,
) -> list[QueryRecommendation]:
    """Local query-metrics advisor (`QM-03`..`QM-04`)."""
    recs: list[QueryRecommendation] = []
    if has_filter and keys_examined >= 100 and keys_examined >= max(1, docs_returned) * 10:
        recs.append(
            QueryRecommendation(
                code="LOW_SELECTIVITY_FILTER",
                severity="warn",
                message=(
                    f"Filter examined {keys_examined} keys for {docs_returned} returned docs; "
                    "consider a secondary index or tighter key prefix."
                ),
            )
        )
    if seeks > 16:
        recs.append(
            QueryRecommendation(
                code="HIGH_SEEK_COUNT",
                severity="info",
                message=f"Scan performed {seeks} seeks; consider narrowing wildcard positions.",
            )
        )
    return recs


class RoutingState:
    """Thread-safe seed failover (2 consecutive failures), owner hints, and 10 s schema cache."""

    def __init__(self, primary_url: str, additional_endpoints: Sequence[str] | None = None) -> None:
        seeds = [normalize_endpoint_url(primary_url)]
        for ep in additional_endpoints or ():
            norm = normalize_endpoint_url(ep)
            if norm and norm not in seeds:
                seeds.append(norm)
        self._seeds = seeds
        self._lock = threading.Lock()
        self._failures: dict[str, int] = {}
        self._owners: dict[str, str] = {}
        self._partition_owners: dict[str, str] = {}
        self._schemas: dict[str, tuple[dict[str, Any], float]] = {}
        self._cursor = 0

    def select_endpoint(self, ks_key: str, partition_id: str | None = None) -> str:
        with self._lock:
            if partition_id:
                p_owner = self._partition_owners.get(f"{ks_key}#{partition_id}")
                if p_owner:
                    return p_owner
            owner = self._owners.get(ks_key)
            if owner:
                return owner
            return self._seeds[self._cursor % len(self._seeds)]

    def update_routes(self, ks_key: str, routing_response: dict[str, Any]) -> None:
        parts = routing_response.get("partitions")
        if not isinstance(parts, list):
            return
        set_ks = False
        with self._lock:
            for part in parts:
                if isinstance(part, dict):
                    owner = part.get("owner_addr")
                    pid = part.get("partition_id")
                    if isinstance(owner, str) and is_http_endpoint(owner):
                        norm = normalize_endpoint_url(owner)
                        if not set_ks:
                            self._owners[ks_key] = norm
                            set_ks = True
                        if isinstance(pid, str) and pid:
                            self._partition_owners[f"{ks_key}#{pid}"] = norm

    def record_success(self, endpoint: str) -> None:
        with self._lock:
            self._failures.pop(endpoint, None)

    def record_failure(self, endpoint: str) -> bool:
        with self._lock:
            count = self._failures.get(endpoint, 0) + 1
            self._failures[endpoint] = count
            if count >= 2 and len(self._seeds) > 1:
                self._failures[endpoint] = 0
                return True
            return False

    def next_alternate_seed(self, current: str) -> str:
        with self._lock:
            if len(self._seeds) <= 1:
                return current
            for _ in range(len(self._seeds)):
                self._cursor = (self._cursor + 1) % len(self._seeds)
                cand = self._seeds[self._cursor]
                if cand != current:
                    return cand
            return current

    def resolve_redirect(
        self,
        ks_key: str,
        partition_id: str | None,
        parsed: dict[str, Any] | None,
        fallback: str | None,
    ) -> str | None:
        if isinstance(parsed, dict) and isinstance(parsed.get("moved"), dict):
            self.update_routes(ks_key, parsed["moved"])
        if fallback and is_http_endpoint(fallback):
            return normalize_endpoint_url(fallback)
        not_owner = parsed.get("not_owner") if isinstance(parsed, dict) else None
        if isinstance(not_owner, dict):
            owner_node = not_owner.get("owner_node")
            if isinstance(owner_node, str) and is_http_endpoint(owner_node):
                return normalize_endpoint_url(owner_node)
            for h in not_owner.get("replica_hints") or []:
                if isinstance(h, str) and is_http_endpoint(h):
                    return normalize_endpoint_url(h)
        return self.select_endpoint(ks_key, partition_id)

    def get_cached_schema(self, ks_key: str) -> dict[str, Any] | None:
        with self._lock:
            entry = self._schemas.get(ks_key)
            if entry is None:
                return None
            spec, fetched_at = entry
            if time.monotonic() - fetched_at > SCHEMA_CACHE_TTL_SECONDS:
                self._schemas.pop(ks_key, None)
                return None
            return spec

    def put_cached_schema(self, ks_key: str, spec: dict[str, Any]) -> None:
        with self._lock:
            self._schemas[ks_key] = (spec, time.monotonic())
