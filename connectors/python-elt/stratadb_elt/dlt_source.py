"""dlt (data load tool) incremental source & resource for StrataDB."""

from __future__ import annotations

from typing import Any, Iterator, Sequence

from .reader import StrataIncrementalReader, StrataSourceConfig

try:
    import dlt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - optional dependency
    dlt = None


def stratadb_resource(
    *,
    endpoint: str = "http://127.0.0.1:8080",
    namespace: str = "default",
    keyspace: str = "default",
    additional_endpoints: Sequence[str] = (),
    bearer_token: str | None = None,
    consumer_group: str = "python_elt",
    principal: str = "python_elt",
    batch_size: int = 250,
    max_batches_per_run: int | None = None,
    timeout_seconds: float = 30.0,
    max_retries: int = 10,
    include_deletes: bool = True,
    emit_envelope: bool = False,
    commit_checkpoints: bool = False,
    state: dict[str, Any] | None = None,
    resource_name: str | None = None,
) -> Any:
    """
    Returns an incremental StrataDB resource backed by gap-free `Snapshot -> Subscribe`.

    When `dlt` is installed, returns a decorated `@dlt.resource` that stores partition cursors
    in `dlt.current.resource_state()` and merges records on `_strata_key`.
    When `dlt` is not installed, returns a callable generator function updating the passed
    `state` dict in place so pipelines and unit tests work with zero extra dependencies.
    """
    cfg = StrataSourceConfig(
        endpoint=endpoint,
        namespace=namespace,
        keyspace=keyspace,
        additional_endpoints=additional_endpoints,
        bearer_token=bearer_token,
        consumer_group=consumer_group,
        principal=principal,
        batch_size=batch_size,
        max_batches_per_run=max_batches_per_run,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
        include_deletes=include_deletes,
        emit_envelope=emit_envelope,
        commit_checkpoints=commit_checkpoints,
    )
    name = resource_name or keyspace
    reader = StrataIncrementalReader(cfg)

    def _sync_state(target: dict[str, Any], updated: dict[str, Any]) -> None:
        target.clear()
        target.update(updated)

    def _extract() -> Iterator[dict[str, Any]]:
        active_state: dict[str, Any]
        if state is not None:
            active_state = state
        elif dlt is not None:
            active_state = dlt.current.resource_state()
        else:
            active_state = {}

        with cfg.new_client() as client:
            yield from reader.read_incremental(
                client,
                active_state,
                on_state_update=lambda updated: _sync_state(active_state, updated),
            )

    if dlt is not None:
        return dlt.resource(
            _extract,
            name=name,
            primary_key="_strata_key",
            write_disposition="merge",
        )
    _extract.__name__ = name
    return _extract


def stratadb_source(
    *,
    endpoint: str = "http://127.0.0.1:8080",
    namespace: str = "default",
    keyspaces: Sequence[str] | None = None,
    additional_endpoints: Sequence[str] = (),
    bearer_token: str | None = None,
    consumer_group: str = "python_elt",
    principal: str = "python_elt",
    batch_size: int = 250,
    max_batches_per_run: int | None = None,
    timeout_seconds: float = 30.0,
    max_retries: int = 10,
    include_deletes: bool = True,
    emit_envelope: bool = False,
    commit_checkpoints: bool = False,
    states: dict[str, dict[str, Any]] | None = None,
) -> Any:
    """
    Returns a multi-keyspace StrataDB `dlt` source (auto-discovering keyspaces via
    `ListKeyspaces` when `keyspaces` is omitted).
    """
    resolved_keyspaces = list(keyspaces) if keyspaces else _discover_keyspaces(
        endpoint=endpoint,
        namespace=namespace,
        additional_endpoints=additional_endpoints,
        bearer_token=bearer_token,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
    )

    def _build_resources() -> list[Any]:
        out: list[Any] = []
        for ks in resolved_keyspaces:
            ks_state = states.setdefault(ks, {}) if states is not None else None
            out.append(
                stratadb_resource(
                    endpoint=endpoint,
                    namespace=namespace,
                    keyspace=ks,
                    additional_endpoints=additional_endpoints,
                    bearer_token=bearer_token,
                    consumer_group=consumer_group,
                    principal=principal,
                    batch_size=batch_size,
                    max_batches_per_run=max_batches_per_run,
                    timeout_seconds=timeout_seconds,
                    max_retries=max_retries,
                    include_deletes=include_deletes,
                    emit_envelope=emit_envelope,
                    commit_checkpoints=commit_checkpoints,
                    state=ks_state,
                    resource_name=ks,
                )
            )
        return out

    if dlt is not None:
        return dlt.source(_build_resources, name=f"stratadb_{namespace}")()
    return _build_resources()


def _discover_keyspaces(
    *,
    endpoint: str,
    namespace: str,
    additional_endpoints: Sequence[str],
    bearer_token: str | None,
    timeout_seconds: float,
    max_retries: int,
) -> list[str]:
    cfg = StrataSourceConfig(
        endpoint=endpoint,
        namespace=namespace,
        keyspace="default",
        additional_endpoints=additional_endpoints,
        bearer_token=bearer_token,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
    )
    with cfg.new_client() as client:
        res = client.list_keyspaces(namespace=namespace)
    names: list[str] = []
    for raw in (res.value or {}).get("keyspaces") or ():
        if isinstance(raw, dict):
            name = str(raw.get("name") or raw.get("keyspace") or "")
        elif isinstance(raw, str):
            name = raw
        else:
            name = ""
        if name and not name.startswith("_") and name not in names:
            names.append(name)
    return sorted(names) if names else ["default"]
