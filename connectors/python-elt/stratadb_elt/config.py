"""Connection and extraction configuration for StrataDB Python ELT readers."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Sequence

from stratadb import StrataClient
from stratadb.errors import StrataError
from stratadb.routing import normalize_endpoint_url

from .codec import MAX_SNAPSHOT_BATCH_SIZE

_CATALOG_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")


@dataclass(frozen=True)
class StrataSourceConfig:
    """Connection and extraction settings for StrataDB ELT readers."""

    endpoint: str = "http://127.0.0.1:8080"
    namespace: str = "default"
    keyspace: str = "default"
    additional_endpoints: Sequence[str] = ()
    bearer_token: str | None = field(default=None, repr=False)
    consumer_group: str = "python_elt"
    principal: str = "python_elt"
    batch_size: int = 250
    max_batches_per_run: int | None = None
    timeout_seconds: float = 30.0
    max_retries: int = 10
    include_deletes: bool = True
    emit_envelope: bool = False
    commit_checkpoints: bool = False

    def __post_init__(self) -> None:
        if not self.endpoint or not self.endpoint.strip():
            raise ValueError("endpoint must be non-empty")
        try:
            normalize_endpoint_url(self.endpoint)
            for ep in self.additional_endpoints:
                if ep and ep.strip():
                    normalize_endpoint_url(ep)
        except StrataError as exc:
            raise ValueError(str(exc)) from None
        if not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite number > 0")
        if not _CATALOG_ID_RE.match(self.consumer_group):
            raise ValueError(
                f"consumer_group {self.consumer_group!r} must match [a-z][a-z0-9_]{{0,62}}"
            )
        if self.batch_size < 1 or self.batch_size > MAX_SNAPSHOT_BATCH_SIZE:
            raise ValueError(f"batch_size must be in 1..{MAX_SNAPSHOT_BATCH_SIZE}")
        if self.max_batches_per_run is not None and self.max_batches_per_run < 1:
            raise ValueError("max_batches_per_run must be >= 1 when set")

    def new_client(self) -> StrataClient:
        return StrataClient(
            self.endpoint,
            additional_endpoints=list(self.additional_endpoints),
            namespace=self.namespace,
            keyspace=self.keyspace,
            bearer_token=self.bearer_token,
            operation_timeout_seconds=self.timeout_seconds,
            max_retries=self.max_retries,
        )
