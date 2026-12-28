"""Single-flight OIDC/JWT token cache with proactive expiry refresh and 401 retry."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from .errors import StrataError


@dataclass(frozen=True)
class AccessToken:
    token: str
    expires_at: float | None = None  # Unix timestamp in seconds


TokenProvider = Callable[[bool], str | AccessToken]


class TokenCache:
    """Thread-safe single-flight bearer token cache."""

    def __init__(
        self,
        *,
        bearer_token: str | None = None,
        token_provider: TokenProvider | None = None,
        refresh_ahead_seconds: float = 60.0,
    ) -> None:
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
            if not force_refresh and self._cached is not None and not self._is_expiring(self._cached):
                return self._cached.token
            raw = self._provider(force_refresh)
            normalized = AccessToken(raw) if isinstance(raw, str) else raw
            if not normalized.token or not normalized.token.strip():
                raise StrataError(
                    "Unauthenticated",
                    "token provider returned an empty token",
                    reason="EMPTY_TOKEN",
                )
            self._cached = normalized
            return normalized.token

    def _is_expiring(self, tok: AccessToken) -> bool:
        return tok.expires_at is not None and tok.expires_at <= time.time() + self._refresh_ahead
