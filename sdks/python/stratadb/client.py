"""Connect / HTTP-JSON StrataDB Python client using only the Python standard library."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Sequence, TypeVar

from .auth import TokenCache, TokenProvider
from .errors import StrataError, map_http_status_to_error, verify_achieved_durability
from .query import StrataQueryClient
from .keys import generate_uuidv7
from .routing import (
    MAX_HTTP_RESPONSE_BYTES,
    MAX_IMMEDIATE_REDIRECTS,
    RoutingState,
    build_no_redirect_opener,
    compute_backoff_seconds,
    normalize_endpoint_url,
    validate_index_spec,
    validate_ttl_seconds,
)
from .typed import Keyspace

MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024
T = TypeVar("T")


@dataclass(frozen=True)
class CallResult:
    value: dict[str, Any]
    attempts: int


class StrataClient:
    def __init__(
        self,
        base_url: str,
        *,
        additional_endpoints: Sequence[str] | None = None,
        zone: str | None = None,
        namespace: str = "default",
        keyspace: str = "default",
        max_retries: int = 49,
        timeout_seconds: float | None = None,
        operation_timeout_seconds: float = 30.0,
        attempt_timeout_seconds: float = 5.0,
        write_retry_window_seconds: float = 240.0,
        validate_on_start: bool = False,
        pre_registered_keyspaces: Sequence[str] | None = None,
        bearer_token: str | None = None,
        token_provider: TokenProvider | None = None,
        token_refresh_ahead_seconds: float = 300.0,
    ) -> None:
        self.base_url = normalize_endpoint_url(base_url)
        self.zone = zone
        self.default_keyspace = {"namespace": namespace, "keyspace": keyspace}
        self.max_retries = max(0, max_retries)
        self.operation_timeout_seconds = (
            max(0.001, timeout_seconds)
            if timeout_seconds is not None
            else max(0.001, operation_timeout_seconds)
        )
        self.attempt_timeout_seconds = max(0.001, attempt_timeout_seconds)
        self.write_retry_window_seconds = max(0.001, write_retry_window_seconds)
        self.timeout_seconds = self.attempt_timeout_seconds
        self._validate_on_start = validate_on_start
        self._pre_registered_keyspaces = list(pre_registered_keyspaces or ())
        self._tokens = TokenCache(
            bearer_token=bearer_token,
            token_provider=token_provider,
            refresh_ahead_seconds=token_refresh_ahead_seconds,
        )
        self._routing = RoutingState(self.base_url, additional_endpoints, zone=self.zone)
        self._opener = build_no_redirect_opener()
        self._closed = False
        self.query = StrataQueryClient(self)

    def __enter__(self) -> StrataClient:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def close(self) -> None:
        """Marks this client closed; subsequent calls fail fast with `CLIENT_CLOSED`."""
        self._closed = True

    def start(self) -> None:
        """Validates pre-registered keyspaces at startup when `validate_on_start=True` (`EX-06`)."""
        if not self._validate_on_start:
            return
        for raw in self._pre_registered_keyspaces:
            if "/" in raw:
                ns, ks = raw.split("/", 1)
            else:
                ns, ks = self.default_keyspace["namespace"], raw
            self.describe_keyspace(namespace=ns, keyspace=ks)

    def keyspace(
        self,
        keyspace: str | None = None,
        *,
        namespace: str | None = None,
        model: type[T] | None = None,
        serializer: Callable[[T], Any] | None = None,
        deserializer: Callable[[Any], T] | None = None,
    ) -> Keyspace[T]:
        return Keyspace(
            self,
            namespace or self.default_keyspace["namespace"],
            keyspace or self.default_keyspace["keyspace"],
            model=model,
            serializer=serializer,
            deserializer=deserializer,
        )

    def health(self) -> CallResult:
        return self._post_rpc("/strata.v1.StrataAdmin/Health", {}, is_write=False)

    def get_routing(
        self,
        *,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        ks_ref = {
            "namespace": namespace or self.default_keyspace["namespace"],
            "keyspace": keyspace or self.default_keyspace["keyspace"],
        }
        res = self._post_rpc("/strata.v1.StrataAdmin/GetRouting", {"keyspace": ks_ref}, is_write=False)
        self._routing.update_routes(f"{ks_ref['namespace']}/{ks_ref['keyspace']}", res.value)
        return res

    def describe_keyspace(
        self,
        *,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        ks_ref = {
            "namespace": namespace or self.default_keyspace["namespace"],
            "keyspace": keyspace or self.default_keyspace["keyspace"],
        }
        return self._post_rpc(
            "/strata.v1.StrataAdmin/DescribeKeyspace",
            {"keyspace": ks_ref},
            is_write=False,
        )

    def check_index_queryable(
        self,
        index_name: str,
        *,
        allow_partial: bool = False,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> str:
        """Checks index queryability via 10 s cached `DescribeKeyspace` and returns index scope."""
        ns = namespace or self.default_keyspace["namespace"]
        ks = keyspace or self.default_keyspace["keyspace"]
        cache_key = f"{ns}/{ks}"
        spec = self._routing.get_cached_schema(cache_key)
        if spec is None:
            res = self.describe_keyspace(namespace=ns, keyspace=ks)
            raw_spec = res.value.get("spec")
            if not isinstance(raw_spec, dict):
                raise StrataError("IndexNotQueryable", f"index {index_name} missing", reason="MISSING")
            spec = raw_spec
            self._routing.put_cached_schema(cache_key, spec)
        return validate_index_spec(spec, index_name, allow_partial)

    def put(self, args: dict[str, Any]) -> CallResult:
        if "ttl_seconds" in args and args["ttl_seconds"] is not None:
            args = dict(args)
            args["ttl_seconds"] = validate_ttl_seconds(args["ttl_seconds"])
        encoded = json.dumps(args.get("json")).encode("utf-8")
        if len(encoded) > MAX_CLIENT_DOC_BYTES:
            raise StrataError(
                "LimitExceeded",
                f"document size {len(encoded)} exceeds 2 MiB limit",
                reason="DOCUMENT_TOO_LARGE",
            )
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Put", payload, is_write=True)

    def get(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Get", payload, is_write=False)

    def get_many(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/GetMany", payload, is_write=False)

    def patch(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        if "ttl_seconds" in payload and payload["ttl_seconds"] is not None:
            payload["ttl_seconds"] = validate_ttl_seconds(payload["ttl_seconds"])
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Patch", payload, is_write=True)

    def delete(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Delete", payload, is_write=True)

    def delete_range(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/DeleteRange", payload, is_write=True, idempotent=False)

    def batch(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        for op in payload.get("ops") or ():
            if isinstance(op, dict) and op.get("ttl_seconds") is not None:
                op["ttl_seconds"] = validate_ttl_seconds(op["ttl_seconds"])
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Batch", payload, is_write=True)

    def scan(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Scan", payload, is_write=False)

    def explain(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Explain", payload, is_write=False)

    def snapshot(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Snapshot", payload, is_write=False)

    def ensure_consumer(
        self,
        consumer_group: str,
        *,
        principal: str = "python-sdk",
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        ks_ref = {
            "namespace": namespace or self.default_keyspace["namespace"],
            "keyspace": keyspace or self.default_keyspace["keyspace"],
        }
        return self._post_rpc(
            "/strata.v1.StrataAdmin/EnsureConsumer",
            {"keyspace": ks_ref, "consumer_group": consumer_group, "principal": principal},
            is_write=False,
        )

    def create_keyspace(self, spec: dict[str, Any], *, if_not_exists: bool = True) -> CallResult:
        return self._post_rpc(
            "/strata.v1.StrataAdmin/CreateKeyspace",
            {"spec": dict(spec), "if_not_exists": if_not_exists},
            is_write=False,
        )

    def apply_schema(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("namespace", self.default_keyspace["namespace"])
        return self._post_rpc("/strata.v1.StrataAdmin/ApplySchema", payload, is_write=False)

    def list_keyspaces(self, *, namespace: str | None = None) -> CallResult:
        ns = namespace or self.default_keyspace["namespace"]
        return self._post_rpc("/strata.v1.StrataAdmin/ListKeyspaces", {"namespace": ns}, is_write=False)

    def drop_keyspace(
        self, *, namespace: str | None = None, keyspace: str | None = None, grace_period_seconds: int | None = None
    ) -> CallResult:
        payload: dict[str, Any] = {"keyspace": self._ks_ref(namespace, keyspace)}
        if grace_period_seconds is not None:
            payload["grace_period_seconds"] = grace_period_seconds
        return self._post_rpc("/strata.v1.StrataAdmin/DropKeyspace", payload, is_write=False)

    def undrop_keyspace(self, *, namespace: str | None = None, keyspace: str | None = None) -> CallResult:
        return self._post_rpc("/strata.v1.StrataAdmin/UndropKeyspace", {"keyspace": self._ks_ref(namespace, keyspace)}, is_write=False)

    def list_consumers(self, *, namespace: str | None = None, keyspace: str | None = None) -> CallResult:
        return self._post_rpc("/strata.v1.StrataAdmin/ListConsumers", {"keyspace": self._ks_ref(namespace, keyspace)}, is_write=False)

    def drop_consumer(
        self, consumer_group: str, *, force: bool = False, namespace: str | None = None, keyspace: str | None = None
    ) -> CallResult:
        payload = {"keyspace": self._ks_ref(namespace, keyspace), "consumer_group": consumer_group, "force": force}
        return self._post_rpc("/strata.v1.StrataAdmin/DropConsumer", payload, is_write=False)

    def get_index_advice(self, *, namespace: str | None = None, keyspace: str | None = None) -> CallResult:
        return self._post_rpc("/strata.v1.StrataAdmin/GetIndexAdvice", {"keyspace": self._ks_ref(namespace, keyspace)}, is_write=False)

    def set_upgrade_gate(self, paused: bool, reason: str, *, target_version: str = "") -> CallResult:
        return self._post_rpc(
            "/strata.v1.StrataAdmin/SetUpgradeGate",
            {"paused": paused, "target_version": target_version, "reason": reason},
            is_write=False,
        )

    def get_upgrade_gate(self) -> CallResult:
        return self._post_rpc("/strata.v1.StrataAdmin/GetUpgradeGate", {}, is_write=False)

    def _ks_ref(self, namespace: str | None, keyspace: str | None) -> dict[str, str]:
        return {
            "namespace": namespace or self.default_keyspace["namespace"],
            "keyspace": keyspace or self.default_keyspace["keyspace"],
        }

    def subscribe_batch(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataFeed/Subscribe", payload, is_write=False)

    def checkpoint(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataFeed/Checkpoint", payload, is_write=False)

    def get_checkpoints(
        self,
        consumer_group: str,
        *,
        namespace: str | None = None,
        keyspace: str | None = None,
    ) -> CallResult:
        ks_ref = {
            "namespace": namespace or self.default_keyspace["namespace"],
            "keyspace": keyspace or self.default_keyspace["keyspace"],
        }
        return self._post_rpc(
            "/strata.v1.StrataFeed/GetCheckpoints",
            {"keyspace": ks_ref, "consumer_group": consumer_group},
            is_write=False,
        )

    def _post_rpc(
        self, path: str, payload: dict[str, Any], *, is_write: bool, idempotent: bool = True
    ) -> CallResult:
        if self._closed:
            raise StrataError("InvalidArgument", "StrataClient has been closed", reason="CLIENT_CLOSED")
        body = json.dumps(payload).encode("utf-8")
        ks_obj = payload.get("keyspace") if isinstance(payload.get("keyspace"), dict) else self.default_keyspace
        ks_key = f"{ks_obj.get('namespace', 'default')}/{ks_obj.get('keyspace', 'default')}"
        partition_id = payload.get("partition_id") if isinstance(payload.get("partition_id"), str) else None
        eventual = (not is_write) and str(payload.get("consistency", "")).lower() == "eventual"
        endpoint = self._routing.select_endpoint(ks_key, partition_id, eventual=eventual)
        max_attempts = self.max_retries + 1
        deadline = (
            min(self.operation_timeout_seconds, self.write_retry_window_seconds)
            if is_write
            else self.operation_timeout_seconds
        )
        started = time.monotonic()
        attempts = 0
        immediate_redirects = 0
        auth_refreshed = False
        ambiguous_write = False
        pending_fresh: str | None = None
        has_pending_fresh = False
        last_error = "operation timed out"

        while (attempts < max_attempts or has_pending_fresh) and (time.monotonic() - started) < deadline:
            attempts += 1
            if has_pending_fresh:
                used_token = pending_fresh
                pending_fresh = None
                has_pending_fresh = False
            else:
                used_token = self._tokens.get_token(force_refresh=False)

            headers = {"Content-Type": "application/json"}
            if used_token:
                headers["Authorization"] = f"Bearer {used_token}"
            req = urllib.request.Request(f"{endpoint}{path}", data=body, headers=headers, method="POST")
            try:
                with self._opener.open(req, timeout=self.attempt_timeout_seconds) as resp:
                    raw_bytes = resp.read(MAX_HTTP_RESPONSE_BYTES + 1)
                if len(raw_bytes) > MAX_HTTP_RESPONSE_BYTES:
                    raise StrataError("LimitExceeded", "HTTP response exceeds 16 MiB limit", reason="RESPONSE_TOO_LARGE", attempts=attempts)
                raw = raw_bytes.decode("utf-8")
                self._routing.record_success(endpoint)
                parsed = _safe_json(raw) if raw.strip() else {}
                if parsed is None:
                    raise StrataError(
                        "Deserialization",
                        "HTTP 200 response was not valid JSON",
                        reason="BAD_JSON",
                        attempts=attempts,
                    )
                if parsed.get("mode") == "UNSPECIFIED":
                    raise StrataError(
                        "Internal",
                        "server returned UNSPECIFIED enum value",
                        reason="UNSPECIFIED_ENUM",
                        attempts=attempts,
                    )
                if is_write:
                    verify_achieved_durability(payload.get("durability"), parsed, attempts)
                return CallResult(value=parsed, attempts=attempts)
            except urllib.error.HTTPError as exc:
                try:
                    raw = exc.read(MAX_HTTP_RESPONSE_BYTES).decode("utf-8", errors="replace")
                finally:
                    exc.close()
                parsed = _safe_json(raw)
                if exc.code == 401 and self._tokens.can_refresh and not auth_refreshed:
                    auth_refreshed = True
                    pending_fresh = self._tokens.refresh_if_matches(used_token)
                    has_pending_fresh = True
                    continue
                err = map_http_status_to_error(exc.code, parsed, attempts)
                if err.kind in ("Moved", "NotOwner"):
                    last_error = err.message
                    prev_ep = endpoint
                    cand = self._routing.resolve_redirect(ks_key, partition_id, parsed, err.redirect_endpoint)
                    if cand and cand != prev_ep:
                        endpoint = cand
                    else:
                        if path != "/strata.v1.StrataAdmin/GetRouting":
                            try:
                                self.get_routing(namespace=ks_obj.get("namespace"), keyspace=ks_obj.get("keyspace"))
                            except Exception:
                                pass
                        refreshed = self._routing.select_endpoint(ks_key, partition_id, eventual=eventual)
                        endpoint = (
                            refreshed
                            if refreshed != prev_ep
                            else self._routing.select_fallback_endpoint(ks_key, partition_id, prev_ep)
                        )
                    if immediate_redirects < MAX_IMMEDIATE_REDIRECTS:
                        immediate_redirects += 1
                    else:
                        time.sleep(compute_backoff_seconds(attempts, err.retry_after_ms))
                    continue
                if exc.code == 503 and is_write and not idempotent:
                    raise StrataError(
                        "Unavailable", err.message, reason=err.reason, outcome_unknown=True, attempts=attempts
                    ) from None
                if exc.code in (429, 503) and attempts < max_attempts:
                    ambiguous_write = ambiguous_write or is_write
                    last_error = err.message
                    if self._routing.record_failure(endpoint):
                        endpoint = self._routing.next_alternate_seed(endpoint)
                    time.sleep(compute_backoff_seconds(attempts, err.retry_after_ms))
                    continue
                raise err from None
            except StrataError:
                raise
            except Exception as exc:
                ambiguous_write = ambiguous_write or is_write
                last_error = str(exc)
                if self._routing.record_failure(endpoint):
                    endpoint = self._routing.next_alternate_seed(endpoint)
                if (not is_write or idempotent) and attempts < max_attempts and (time.monotonic() - started) < deadline:
                    time.sleep(compute_backoff_seconds(attempts))
                    continue
                raise StrataError(
                    "Timeout",
                    last_error,
                    reason="TIMEOUT",
                    outcome_unknown=ambiguous_write,
                    attempts=attempts,
                ) from None

        raise StrataError(
            "Timeout",
            last_error,
            reason="TIMEOUT",
            outcome_unknown=ambiguous_write,
            attempts=attempts,
        )


def _safe_json(raw: str) -> dict[str, Any] | None:
    try:
        val = json.loads(raw)
        return val if isinstance(val, dict) else None
    except Exception:
        return None
