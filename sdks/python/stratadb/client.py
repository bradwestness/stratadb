"""Connect / HTTP-JSON StrataDB Python client using only the Python standard library."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, TypeVar

from .auth import TokenCache, TokenProvider
from .errors import StrataError, map_http_status_to_error
from .keys import generate_uuidv7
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
        namespace: str = "default",
        keyspace: str = "default",
        max_retries: int = 3,
        timeout_seconds: float = 10.0,
        bearer_token: str | None = None,
        token_provider: TokenProvider | None = None,
        token_refresh_ahead_seconds: float = 60.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.default_keyspace = {"namespace": namespace, "keyspace": keyspace}
        self.max_retries = max_retries
        self.timeout_seconds = timeout_seconds
        self._tokens = TokenCache(
            bearer_token=bearer_token,
            token_provider=token_provider,
            refresh_ahead_seconds=token_refresh_ahead_seconds,
        )

    def __enter__(self) -> StrataClient:
        return self

    def __exit__(self, *_exc: Any) -> None:
        return None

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
        return self._post_rpc("/strata.v1.StrataAdmin/Health", {})

    def get_routing(self) -> CallResult:
        return self._post_rpc(
            "/strata.v1.StrataAdmin/GetRouting", {"keyspace": self.default_keyspace}
        )

    def put(self, args: dict[str, Any]) -> CallResult:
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
        return self._post_rpc("/strata.v1.StrataData/Put", payload)

    def get(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Get", payload)

    def get_many(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/GetMany", payload)

    def patch(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Patch", payload)

    def delete(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        payload.setdefault("idempotency_key", generate_uuidv7())
        return self._post_rpc("/strata.v1.StrataData/Delete", payload)

    def scan(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Scan", payload)

    def explain(self, args: dict[str, Any]) -> CallResult:
        payload = dict(args)
        payload.setdefault("keyspace", self.default_keyspace)
        return self._post_rpc("/strata.v1.StrataData/Explain", payload)

    def _post_rpc(self, path: str, payload: dict[str, Any]) -> CallResult:
        body = json.dumps(payload).encode("utf-8")
        attempts = 0
        auth_refreshed = False
        while True:
            attempts += 1
            headers = {"Content-Type": "application/json"}
            token = self._tokens.get_token(force_refresh=False)
            if token:
                headers["Authorization"] = f"Bearer {token}"
            req = urllib.request.Request(
                f"{self.base_url}{path}", data=body, headers=headers, method="POST"
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                    raw = resp.read().decode("utf-8")
                    parsed = json.loads(raw) if raw else {}
                    if parsed.get("mode") == "UNSPECIFIED":
                        raise StrataError(
                            "Internal",
                            "server returned UNSPECIFIED enum value",
                            reason="UNSPECIFIED_ENUM",
                            attempts=attempts,
                        )
                    return CallResult(value=parsed, attempts=attempts)
            except urllib.error.HTTPError as exc:
                try:
                    raw = exc.read().decode("utf-8", errors="replace")
                finally:
                    exc.close()
                parsed = _safe_json(raw)
                if exc.code == 401 and self._tokens.can_refresh and not auth_refreshed:
                    auth_refreshed = True
                    self._tokens.get_token(force_refresh=True)
                    continue
                err = map_http_status_to_error(exc.code, parsed, attempts)
                if exc.code in (429, 503) and attempts <= self.max_retries:
                    delay_ms = min(err.retry_after_ms or 10, 200)
                    time.sleep(delay_ms / 1000.0)
                    continue
                raise err from None
            except StrataError:
                raise
            except Exception as exc:
                if attempts <= self.max_retries:
                    time.sleep(0.01)
                    continue
                raise StrataError(
                    "Unavailable",
                    str(exc),
                    reason="CONNECTION_ERROR",
                    outcome_unknown=True,
                    attempts=attempts,
                ) from None


def _safe_json(raw: str) -> dict[str, Any] | None:
    try:
        val = json.loads(raw)
        return val if isinstance(val, dict) else None
    except Exception:
        return None
