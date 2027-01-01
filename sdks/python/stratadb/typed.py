"""Strongly-typed generic Keyspace[T] with stdlib dataclass hydration, Batch, IndexScan, and PatchOp builders."""

from __future__ import annotations

import dataclasses
import datetime
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Generic, Iterator, Sequence, TypeVar

from .errors import StrataError
from .pattern import parse_key_pattern
from .routing import (
    QueryRecommendation,
    analyze_query,
    collect_index_candidates,
    normalize_key_components,
    validate_ttl_seconds,
)

if TYPE_CHECKING:
    from .client import CallResult, StrataClient

T = TypeVar("T")


@dataclass(frozen=True)
class DocVersion:
    epoch: int
    position: int

    def to_dict(self) -> dict[str, int]:
        return {"epoch": self.epoch, "position": self.position}

    @classmethod
    def from_dict(cls, raw: Any) -> DocVersion:
        if not isinstance(raw, dict):
            return cls(0, 0)
        return cls(int(raw.get("epoch", 0)), int(raw.get("position", 0)))


@dataclass(frozen=True)
class StrataDocument(Generic[T]):
    key: list[Any]
    value: T
    version: DocVersion
    updated_at_micros: int = 0
    expires_at_micros: int | None = None


@dataclass(frozen=True)
class PutResult(Generic[T]):
    version: DocVersion
    previous: StrataDocument[T] | None
    deduplicated: bool
    attempts: int


@dataclass(frozen=True)
class PatchResult(Generic[T]):
    version: DocVersion
    document: StrataDocument[T] | None
    deduplicated: bool
    attempts: int


@dataclass(frozen=True)
class DeleteResult(Generic[T]):
    deleted: bool
    version: DocVersion | None
    previous: StrataDocument[T] | None
    deduplicated: bool
    attempts: int


@dataclass(frozen=True)
class QueryMetrics:
    keys_examined: int
    docs_returned: int
    seeks: int


@dataclass(frozen=True)
class ScanPage(Generic[T]):
    documents: list[StrataDocument[T]]
    filter_errors: int
    metrics: QueryMetrics | None
    attempts: int
    next_page_token: str | None = None
    recommendations: list[QueryRecommendation] = field(default_factory=list)

    def __iter__(self) -> Iterator[StrataDocument[T]]:
        return iter(self.documents)


class PatchOp:
    """Factory helpers for atomic JSON Patch operations."""

    @staticmethod
    def set(path: str, value: Any) -> dict[str, Any]: return {"op": "set", "path": path, "value": value}
    @staticmethod
    def add(path: str, value: Any) -> dict[str, Any]: return {"op": "add", "path": path, "value": value}
    @staticmethod
    def replace(path: str, value: Any) -> dict[str, Any]: return {"op": "replace", "path": path, "value": value}
    @staticmethod
    def remove(path: str) -> dict[str, Any]: return {"op": "remove", "path": path}
    @staticmethod
    def increment(path: str, delta: int | float) -> dict[str, Any]: return {"op": "increment", "path": path, "delta": delta}
    @staticmethod
    def move(from_path: str, to_path: str) -> dict[str, Any]: return {"op": "move", "from_path": from_path, "path": to_path}


class Keyspace(Generic[T]):
    """Strongly-typed StrataDB keyspace supporting dataclasses or custom codecs."""

    def __init__(
        self,
        client: StrataClient,
        namespace: str,
        keyspace: str,
        *,
        model: type[T] | None = None,
        serializer: Callable[[T], Any] | None = None,
        deserializer: Callable[[Any], T] | None = None,
    ) -> None:
        self._client = client
        self._keyspace_ref = {"namespace": namespace, "keyspace": keyspace}
        self._model = model
        self._serializer = serializer
        self._deserializer = deserializer

    def get(
        self,
        key: Sequence[Any],
        *,
        consistency: str | None = None,
    ) -> StrataDocument[T] | None:
        args: dict[str, Any] = {"keyspace": self._keyspace_ref, "key": normalize_key_components(key)}
        if consistency is not None:
            args["consistency"] = consistency
        res = self._client.get(args)
        return self._parse_optional_doc(res.value.get("document"))

    def get_many(
        self,
        keys: Sequence[Sequence[Any]],
        *,
        filter_cel: str | None = None,
        consistency: str | None = None,
    ) -> list[StrataDocument[T] | None]:
        args: dict[str, Any] = {
            "keyspace": self._keyspace_ref,
            "keys": [normalize_key_components(k) for k in keys],
        }
        if filter_cel is not None:
            args["filter_cel"] = filter_cel
        if consistency is not None:
            args["consistency"] = consistency
        res = self._client.get_many(args)
        out: list[StrataDocument[T] | None] = [None] * len(keys)
        items = res.value.get("items") or []
        for idx, item in enumerate(items):
            req_idx = int(item.get("request_index", idx))
            if 0 <= req_idx < len(out):
                out[req_idx] = self._parse_optional_doc(item.get("document"))
        return out

    def put(
        self,
        key: Sequence[Any],
        document: T,
        *,
        if_version: DocVersion | None = None,
        if_not_exists: bool = False,
        idempotency_key: str | None = None,
        ttl_seconds: int | float | datetime.timedelta | None = None,
        never_expire: bool = False,
        return_previous: bool = False,
        durability: str | None = None,
    ) -> PutResult[T]:
        args: dict[str, Any] = {
            "keyspace": self._keyspace_ref,
            "key": normalize_key_components(key),
            "json": self._serialize(document),
        }
        if if_version is not None: args["if_version"] = if_version.to_dict()
        if if_not_exists: args["if_not_exists"] = True
        if idempotency_key is not None: args["idempotency_key"] = idempotency_key
        if ttl_seconds is not None: args["ttl_seconds"] = validate_ttl_seconds(ttl_seconds)
        if never_expire: args["never_expire"] = True
        if return_previous: args["return_previous"] = True
        if durability is not None: args["durability"] = durability
        res = self._client.put(args)
        return PutResult(
            version=DocVersion.from_dict(res.value.get("version")),
            previous=self._parse_optional_doc(res.value.get("previous")),
            deduplicated=bool(res.value.get("deduplicated", False)),
            attempts=res.attempts,
        )

    def patch(
        self,
        key: Sequence[Any],
        ops: Sequence[dict[str, Any]],
        *,
        precondition_cel: str | None = None,
        if_version: DocVersion | None = None,
        idempotency_key: str | None = None,
        ttl_seconds: int | float | datetime.timedelta | None = None,
        never_expire: bool = False,
        return_document: bool = True,
        durability: str | None = None,
    ) -> PatchResult[T]:
        args: dict[str, Any] = {
            "keyspace": self._keyspace_ref,
            "key": normalize_key_components(key),
            "ops": list(ops),
            "return_document": return_document,
        }
        if precondition_cel is not None:
            args["precondition_cel"] = precondition_cel
        if if_version is not None:
            args["if_version"] = if_version.to_dict()
        if idempotency_key is not None:
            args["idempotency_key"] = idempotency_key
        if ttl_seconds is not None:
            args["ttl_seconds"] = validate_ttl_seconds(ttl_seconds)
        if never_expire:
            args["never_expire"] = True
        if durability is not None:
            args["durability"] = durability
        res = self._client.patch(args)
        return PatchResult(
            version=DocVersion.from_dict(res.value.get("version")),
            document=self._parse_optional_doc(res.value.get("document")),
            deduplicated=bool(res.value.get("deduplicated", False)),
            attempts=res.attempts,
        )

    def delete(
        self,
        key: Sequence[Any],
        *,
        if_version: DocVersion | None = None,
        idempotency_key: str | None = None,
        durability: str | None = None,
    ) -> DeleteResult[T]:
        args: dict[str, Any] = {"keyspace": self._keyspace_ref, "key": normalize_key_components(key)}
        if if_version is not None:
            args["if_version"] = if_version.to_dict()
        if idempotency_key is not None:
            args["idempotency_key"] = idempotency_key
        if durability is not None:
            args["durability"] = durability
        res = self._client.delete(args)
        ver_raw = res.value.get("version")
        return DeleteResult(
            deleted=bool(res.value.get("deleted", False)),
            version=DocVersion.from_dict(ver_raw) if isinstance(ver_raw, dict) else None,
            previous=self._parse_optional_doc(res.value.get("previous")),
            deduplicated=bool(res.value.get("deduplicated", False)),
            attempts=res.attempts,
        )

    def delete_range(
        self,
        *,
        start_key: Sequence[Any] | None = None,
        start_key_encoded: str | None = None,
        end_key: Sequence[Any] | None = None,
        max_deletes: int | None = None,
        durability: str | None = None,
    ) -> CallResult:
        """Executes a bounded half-open range deletion (`StrataData/DeleteRange`)."""
        args: dict[str, Any] = {"keyspace": self._keyspace_ref}
        if start_key is not None: args["start_key"] = normalize_key_components(start_key)
        if start_key_encoded is not None: args["start_key_encoded"] = start_key_encoded
        if end_key is not None: args["end_key"] = normalize_key_components(end_key)
        if max_deletes is not None: args["max_deletes"] = max_deletes
        if durability is not None: args["durability"] = durability
        return self._client.delete_range(args)

    def batch(
        self,
        ops: Sequence[dict[str, Any]],
        *,
        idempotency_key: str | None = None,
        durability: str | None = None,
    ) -> CallResult:
        """Executes an atomic multi-key batch write (`StrataData/Batch`)."""
        wire_ops: list[dict[str, Any]] = []
        for op in ops:
            item = dict(op)
            if "key" in item:
                item["key"] = normalize_key_components(item["key"])
            if item.get("op") == "put" and "json" in item:
                item["json"] = self._serialize(item["json"])
            wire_ops.append(item)
        args: dict[str, Any] = {"keyspace": self._keyspace_ref, "ops": wire_ops}
        if idempotency_key is not None:
            args["idempotency_key"] = idempotency_key
        if durability is not None:
            args["durability"] = durability
        return self._client.batch(args)

    def scan(
        self,
        pattern: str | Sequence[Any],
        *,
        filter_cel: str | None = None,
        limit: int = 100,
        page_token: str | None = None,
        consistency: str | None = None,
        include_metrics: bool = False,
        index_hint: str | None = None,
        reverse: bool = False,
    ) -> ScanPage[T]:
        if isinstance(pattern, str):
            pat_arr = [
                "*" if el.get("kind") == "any" else el.get("value", "*")
                for el in parse_key_pattern(pattern)
            ]
        else:
            pat_arr = list(pattern)
        args: dict[str, Any] = {
            "keyspace": self._keyspace_ref,
            "pattern": pat_arr,
            "limit": limit,
            "include_metrics": include_metrics,
            "reverse": reverse,
        }
        if filter_cel is not None:
            args["filter_cel"] = filter_cel
        if page_token is not None:
            args["page_token"] = page_token
        if consistency is not None:
            args["consistency"] = consistency
        if index_hint is not None:
            args["index_hint"] = index_hint
        res = self._client.scan(args)
        docs = [self._parse_doc(d) for d in (res.value.get("documents") or [])]
        m = res.value.get("metrics")
        metrics = (
            QueryMetrics(
                keys_examined=int(m.get("keys_examined", 0)),
                docs_returned=int(m.get("docs_returned", 0)),
                seeks=int(m.get("seeks", 0)),
            )
            if isinstance(m, dict)
            else None
        )
        next_token = res.value.get("next_page_token")
        recs = (
            analyze_query(
                metrics.keys_examined,
                metrics.docs_returned,
                metrics.seeks,
                filter_cel is not None,
            )
            if metrics is not None
            else []
        )
        return ScanPage(
            documents=docs,
            filter_errors=int(res.value.get("filter_errors", 0)),
            metrics=metrics,
            attempts=res.attempts,
            next_page_token=next_token if isinstance(next_token, str) and next_token else None,
            recommendations=recs,
        )

    def scan_all(
        self,
        pattern: str | Sequence[Any],
        *,
        filter_cel: str | None = None,
        limit: int = 100,
        consistency: str | None = None,
        include_metrics: bool = False,
        index_hint: str | None = None,
        reverse: bool = False,
    ) -> Iterator[StrataDocument[T]]:
        """Lazily iterates across all pages of a scan following `next_page_token`."""
        page_token: str | None = None
        while True:
            page = self.scan(
                pattern,
                filter_cel=filter_cel,
                limit=limit,
                page_token=page_token,
                consistency=consistency,
                include_metrics=include_metrics,
                index_hint=index_hint,
                reverse=reverse,
            )
            yield from page.documents
            if not page.next_page_token:
                break
            page_token = page.next_page_token

    def index_scan(
        self,
        index_name: str,
        pattern: str | Sequence[Any],
        *,
        limit: int = 100,
        allow_partial: bool = False,
        verify_source_version: bool = True,
        filter_cel: str | None = None,
        consistency: str | None = None,
    ) -> list[StrataDocument[T]]:
        """Executes an indexed scan with 10 s cached schema check and `(sourceEpoch, sourcePosition)` verify."""
        scope = self._client.check_index_queryable(
            index_name,
            allow_partial=allow_partial,
            namespace=self._keyspace_ref["namespace"],
            keyspace=self._keyspace_ref["keyspace"],
        )
        if scope == "local":
            return self.scan(
                pattern, filter_cel=filter_cel, limit=limit, consistency=consistency, index_hint=index_name
            ).documents
        pat_arr = (
            ["*" if el.get("kind") == "any" else el.get("value", "*") for el in parse_key_pattern(pattern)]
            if isinstance(pattern, str)
            else list(pattern)
        )
        scan_args: dict[str, Any] = {
            "keyspace": {
                "namespace": self._keyspace_ref["namespace"],
                "keyspace": f"{self._keyspace_ref['keyspace']}.index.{index_name}",
            },
            "pattern": pat_arr,
            "limit": limit,
        }
        if consistency is not None:
            scan_args["consistency"] = consistency
        raw_docs = self._client.scan(scan_args).value.get("documents") or []
        keys, expected = collect_index_candidates(raw_docs)
        if not keys:
            return []
        gm_args: dict[str, Any] = {"keyspace": self._keyspace_ref, "keys": keys}
        if filter_cel is not None:
            gm_args["filter_cel"] = filter_cel
        if consistency is not None:
            gm_args["consistency"] = consistency
        fetched: list[StrataDocument[T] | None] = [None] * len(keys)
        for idx, item in enumerate(self._client.get_many(gm_args).value.get("items") or []):
            req_idx = int(item.get("request_index", idx))
            if 0 <= req_idx < len(fetched):
                fetched[req_idx] = self._parse_optional_doc(item.get("document"))
        return [
            doc
            for doc, exp in zip(fetched, expected)
            if doc is not None
            and (
                not verify_source_version
                or exp is None
                or (doc.version.position == exp[1] and (exp[0] is None or doc.version.epoch == exp[0]))
            )
        ]

    def _serialize(self, document: T) -> Any:
        if self._serializer is not None:
            return self._serializer(document)
        if dataclasses.is_dataclass(document) and not isinstance(document, type):
            return dataclasses.asdict(document)
        return document

    def _deserialize(self, raw: Any) -> T:
        try:
            if self._deserializer is not None:
                return self._deserializer(raw)
            if self._model is not None and dataclasses.is_dataclass(self._model):
                if not isinstance(raw, dict):
                    raise StrataError("Deserialization", "expected JSON object for dataclass")
                fields = {f.name for f in dataclasses.fields(self._model)}
                filtered = {k: v for k, v in raw.items() if k in fields}
                return self._model(**filtered)
            return raw  # type: ignore[return-value]
        except StrataError:
            raise
        except Exception as exc:
            raise StrataError("Deserialization", str(exc)) from exc

    def _parse_optional_doc(self, raw: Any) -> StrataDocument[T] | None:
        return self._parse_doc(raw) if isinstance(raw, dict) else None

    def _parse_doc(self, raw: dict[str, Any]) -> StrataDocument[T]:
        return StrataDocument(
            key=list(raw.get("key") or []),
            value=self._deserialize(raw.get("json")),
            version=DocVersion.from_dict(raw.get("version")),
            updated_at_micros=int(raw.get("updated_at_micros", 0)),
            expires_at_micros=(
                int(raw["expires_at_micros"]) if raw.get("expires_at_micros") is not None else None
            ),
        )
