"""Single-flight OIDC/JWT token cache with proactive expiry refresh and 401 retry (`AC-01`..`AC-06`)."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from .errors import StrataError


@dataclass(frozen=True)
class AccessToken:
    token: str = field(repr=False)
    expires_at: float | None = None  # Unix timestamp in seconds


TokenProvider = Callable[[bool], str | AccessToken]


def validate_bearer_token(token: str) -> None:
    """Validates a bearer token is non-empty visible ASCII (`0x21..=0x7E`, no whitespace or CTLs)."""
    if not token:
        raise StrataError(
            "Unauthenticated",
            "bearer token must not be empty",
            reason="EMPTY_TOKEN",
        )
    for ch in token:
        code = ord(ch)
        if code < 0x21 or code > 0x7E:
            raise StrataError(
                "Unauthenticated",
                "bearer token contains invalid non-ASCII or whitespace characters",
                reason="INVALID_TOKEN",
            )


class TokenCache:
    """Thread-safe single-flight bearer token cache with 5 min default proactive refresh."""

    def __init__(
        self,
        *,
        bearer_token: str | None = None,
        token_provider: TokenProvider | None = None,
        refresh_ahead_seconds: float = 300.0,
    ) -> None:
        if bearer_token is not None:
            validate_bearer_token(bearer_token)
        self._static_token = bearer_token
        self._provider = token_provider
        self._refresh_ahead = max(0.0, refresh_ahead_seconds)
        self._lock = threading.Lock()
        self._cached: AccessToken | None = None

    @property
    def can_refresh(self) -> bool:
        return self._provider is not None

    def get_token(self, *, force_refresh: bool = False) -> str | None:
        if self._provider is None:
            return self._static_token
        if not force_refresh and self._cached is not None and not self._is_expiring(self._cached):
            return self._cached.token
        with self._lock:
            if (
                not force_refresh
                and self._cached is not None
                and not self._is_expiring(self._cached)
            ):
                return self._cached.token
            if force_refresh:
                self._cached = None
            return self._fetch_locked(force_refresh)

    def refresh_if_matches(self, rejected_token: str | None) -> str | None:
        """Single-flight coalesced forced refresh after HTTP 401.

        If another thread already rotated away from `rejected_token` to a non-expired token,
        returns the rotated token without invoking the provider again. Evicts the rejected token
        before invoking the provider so concurrent readers cannot reuse it.
        """
        if self._provider is None:
            return self._static_token
        with self._lock:
            if (
                self._cached is not None
                and self._cached.token != rejected_token
                and (self._cached.expires_at is None or self._cached.expires_at > time.time())
            ):
                return self._cached.token
            self._cached = None
            return self._fetch_locked(True)

    def _fetch_locked(self, force_refresh: bool) -> str:
        assert self._provider is not None
        raw = self._provider(force_refresh)
        normalized = AccessToken(raw) if isinstance(raw, str) else raw
        validate_bearer_token(normalized.token)
        self._cached = normalized
        return normalized.token

    def _is_expiring(self, tok: AccessToken) -> bool:
        return tok.expires_at is not None and tok.expires_at <= time.time() + self._refresh_ahead
