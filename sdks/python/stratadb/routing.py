"""Multi-endpoint routing, full-jitter backoff, TTL & key validation, 10 s index cache, and query advisor."""

from __future__ import annotations

import datetime
import math
import random
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Sequence

from .errors import StrataError

MAX_IMMEDIATE_REDIRECTS = 3
SCHEMA_CACHE_TTL_SECONDS = 10.0
MAX_HTTP_RESPONSE_BYTES = 16 * 1024 * 1024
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


def parse_validated_endpoint(url: str) -> tuple[str, str, str] | None:
    """Parses an HTTP/HTTPS origin URL without userinfo, path, query, fragment, or control chars."""
    if not isinstance(url, str):
        return None
    trimmed = url.strip()
    if not trimmed or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in trimmed):
        return None
    parsed = urllib.parse.urlsplit(trimmed)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    if parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        return None
    host = (parsed.hostname or "").lower()
    if not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    host_netloc = f"[{host}]" if ":" in host else host
    netloc = f"{host_netloc}:{port}" if port is not None else host_netloc
    return (f"{scheme}://{netloc}", scheme, host)


def normalize_endpoint_url(url: str) -> str:
    parsed = parse_validated_endpoint(url)
    if parsed is None:
        raise StrataError(
            "InvalidArgument",
            f"invalid StrataDB endpoint URL: {url!r}",
            reason="INVALID_ENDPOINT",
        )
    return parsed[0]


def is_http_endpoint(url: str) -> bool:
    return parse_validated_endpoint(url) is not None


def build_no_redirect_opener() -> urllib.request.OpenerDirector:
    """Returns a urllib opener allowing ONLY http/https with automatic 3xx redirects disabled."""
    opener = urllib.request.OpenerDirector()
    opener.add_handler(urllib.request.HTTPHandler())
    opener.add_handler(urllib.request.HTTPSHandler())
    opener.add_handler(urllib.request.HTTPDefaultErrorHandler())
    opener.add_handler(urllib.request.HTTPErrorProcessor())
    return opener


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


@dataclass(frozen=True)
class PartitionRouteEntry:
    partition_id: str
    owner_addr: str
    owner_zone: str
    replicas: tuple[tuple[str, str], ...]


class RoutingState:
    """Thread-safe seed failover (2 consecutive failures), zone-aware routes, and 10 s schema cache."""

    def __init__(
        self,
        primary_url: str,
        additional_endpoints: Sequence[str] | None = None,
        zone: str | None = None,
    ) -> None:
        seeds = [normalize_endpoint_url(primary_url)]
        for ep in additional_endpoints or ():
            if not isinstance(ep, str) or not ep.strip():
                continue
            norm = normalize_endpoint_url(ep)
            if norm not in seeds:
                seeds.append(norm)
        self._seeds = seeds
        self._require_tls = any(s.startswith("https://") for s in seeds)
        trusted: set[str] = set()
        for seed in seeds:
            parsed = parse_validated_endpoint(seed)
            if parsed is not None:
                host = parsed[2]
                trusted.add(host)
                if host in ("localhost", "127.0.0.1", "::1"):
                    trusted.update(("localhost", "127.0.0.1", "::1"))
        self._trusted_hosts = frozenset(trusted)
        self._zone = zone.strip() if isinstance(zone, str) and zone.strip() else None
        self._lock = threading.Lock()
        self._failures: dict[str, int] = {}
        self._routes: dict[str, list[PartitionRouteEntry]] = {}
        self._schemas: dict[str, tuple[dict[str, Any], float]] = {}
        self._cursor = 0

    def validate_route_endpoint(self, raw: str | None) -> str | None:
        if not isinstance(raw, str):
            return None
        parsed = parse_validated_endpoint(raw)
        if parsed is None:
            return None
        normalized, scheme, host = parsed
        if self._require_tls and scheme != "https":
            return None
        if host not in self._trusted_hosts:
            return None
        return normalized

    def select_endpoint(
        self,
        ks_key: str,
        partition_id: str | None = None,
        *,
        eventual: bool = False,
    ) -> str:
        with self._lock:
            parts = self._routes.get(ks_key)
            if parts:
                chosen = next((p for p in parts if partition_id and p.partition_id == partition_id), parts[0])
                if eventual:
                    if self._zone:
                        for addr, rzone in chosen.replicas:
                            if rzone == self._zone and addr:
                                return addr
                        if chosen.owner_zone == self._zone and chosen.owner_addr:
                            return chosen.owner_addr
                    for addr, _ in chosen.replicas:
                        if addr:
                            return addr
                if chosen.owner_addr:
                    return chosen.owner_addr
            return self._seeds[self._cursor % len(self._seeds)]

    def select_fallback_endpoint(
        self,
        ks_key: str,
        partition_id: str | None,
        prev_endpoint: str,
    ) -> str:
        owner = self.select_endpoint(ks_key, partition_id, eventual=False)
        if owner != prev_endpoint:
            return owner
        with self._lock:
            for part in self._routes.get(ks_key, ()):
                if part.owner_addr and part.owner_addr != prev_endpoint:
                    return part.owner_addr
        return self.next_alternate_seed(prev_endpoint)

    def update_routes(self, ks_key: str, routing_response: dict[str, Any]) -> None:
        parts = routing_response.get("partitions")
        if not isinstance(parts, list):
            return
        parsed: list[PartitionRouteEntry] = []
        for part in parts:
            if not isinstance(part, dict) or part.get("sealed") is True:
                continue
            pid = part.get("partition_id") if isinstance(part.get("partition_id"), str) else ""
            owner_raw = part.get("owner_addr") if isinstance(part.get("owner_addr"), str) else ""
            owner_addr = self.validate_route_endpoint(owner_raw) or ""
            owner_zone = part.get("owner_zone") if isinstance(part.get("owner_zone"), str) else ""
            rep_addrs = part.get("replica_addrs") if isinstance(part.get("replica_addrs"), list) else []
            rep_zones = part.get("replica_zones") if isinstance(part.get("replica_zones"), list) else []
            replicas: list[tuple[str, str]] = []
            for idx, raw_addr in enumerate(rep_addrs):
                valid_addr = self.validate_route_endpoint(raw_addr) if isinstance(raw_addr, str) else None
                if valid_addr:
                    rzone = rep_zones[idx] if idx < len(rep_zones) and isinstance(rep_zones[idx], str) else ""
                    replicas.append((valid_addr, rzone))
            if owner_addr or replicas:
                parsed.append(PartitionRouteEntry(pid, owner_addr, owner_zone, tuple(replicas)))
        if parsed:
            with self._lock:
                self._routes[ks_key] = parsed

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
        valid_fb = self.validate_route_endpoint(fallback)
        if valid_fb:
            return valid_fb
        not_owner = parsed.get("not_owner") if isinstance(parsed, dict) else None
        if isinstance(not_owner, dict):
            valid_owner = self.validate_route_endpoint(not_owner.get("owner_node"))
            if valid_owner:
                return valid_owner
            for h in not_owner.get("replica_hints") or []:
                valid_hint = self.validate_route_endpoint(h)
                if valid_hint:
                    return valid_hint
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


def validate_index_spec(spec: dict[str, Any], index_name: str, allow_partial: bool) -> str:
    """Validates index state in a cached KeyspaceSpec and returns 'local' or 'global'."""
    for idx in spec.get("indexes") or []:
        if isinstance(idx, dict) and idx.get("name") == index_name:
            st = int(idx.get("state", 0))
            if st == 2 or (st == 1 and allow_partial):
                sc = idx.get("scope")
                if sc == 1 or (isinstance(sc, str) and sc.lower() == "local"):
                    return "local"
                return "global"
            label = "BUILDING" if st == 1 else ("DROPPING" if st == 3 else "UNKNOWN")
            raise StrataError("IndexNotQueryable", f"index {index_name} is {label}", reason=label)
    raise StrataError("IndexNotQueryable", f"index {index_name} not found", reason="MISSING")


def is_internal_index_entry(raw: dict[str, Any]) -> bool:
    enc = raw.get("encoded_key")
    if isinstance(enc, str):
        low = enc.lower()
        if low.startswith("fe") or (len(low) >= 10 and low[8:10] == "fe"):
            return True
    key = raw.get("key")
    if isinstance(key, list) and key:
        first = key[0]
        if isinstance(first, str) and first.startswith("\x01idx:"):
            return True
    return False


def extract_expected_source_version(body: dict[str, Any]) -> tuple[int | None, int] | None:
    sp = body.get("sourcePosition")
    if isinstance(sp, int) and not isinstance(sp, bool):
        se = body.get("sourceEpoch")
        ep = int(se) if isinstance(se, int) and not isinstance(se, bool) else None
        return (ep, int(sp))
    sv = body.get("sourceVersion")
    if isinstance(sv, int) and not isinstance(sv, bool):
        return (None, int(sv))
    sv_obj = body.get("source_version")
    if isinstance(sv_obj, dict):
        pos = sv_obj.get("position")
        if isinstance(pos, int) and not isinstance(pos, bool):
            ep_raw = sv_obj.get("epoch")
            ep = int(ep_raw) if isinstance(ep_raw, int) and not isinstance(ep_raw, bool) else None
            return (ep, int(pos))
    return None


def collect_index_candidates(
    raw_docs: list[Any],
) -> tuple[list[Any], list[tuple[int | None, int] | None]]:
    keys: list[Any] = []
    expected: list[tuple[int | None, int] | None] = []
    for raw in raw_docs:
        if not isinstance(raw, dict) or is_internal_index_entry(raw):
            continue
        val = raw.get("json") if isinstance(raw.get("json"), dict) else {}
        if val.get("dead") is True:
            continue
        src_hex = val.get("source_key_hex") or val.get("sourceKeyHex")
        if isinstance(src_hex, str) and src_hex:
            keys.append({"$encoded_key": src_hex})
        elif isinstance(val.get("sourceKey"), list):
            keys.append(normalize_key_components(val["sourceKey"]))
        else:
            raw_key = raw.get("key")
            if isinstance(raw_key, list) and raw_key:
                last = raw_key[-1]
                if isinstance(last, str) and last.lower().startswith("0x"):
                    keys.append({"$encoded_key": last[2:]})
                else:
                    keys.append(normalize_key_components(raw_key))
            else:
                continue
        expected.append(extract_expected_source_version(val))
    return keys, expected
