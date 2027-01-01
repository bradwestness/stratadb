"""Airbyte Protocol v0.2 JSON-lines source connector for StrataDB."""

from __future__ import annotations

import time
from typing import Any, Iterator

from .reader import MAX_SNAPSHOT_BATCH_SIZE, StrataIncrementalReader, StrataSourceConfig

DOCUMENT_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "additionalProperties": True,
    "properties": {
        "_strata_key": {"type": "string"},
        "_strata_op": {"type": "string"},
        "_strata_deleted": {"type": "boolean"},
        "_strata_partition_id": {"type": "string"},
        "_strata_epoch": {"type": "integer"},
        "_strata_position": {"type": "integer"},
        "_strata_committed_at_micros": {"type": "integer"},
        "_strata_delete_reason": {"type": "string"},
    },
}


class AirbyteSource:
    """Implements Airbyte Protocol `spec`, `check`, `discover`, and `read` commands."""

    def spec(self) -> dict[str, Any]:
        return {
            "type": "SPEC",
            "spec": {
                "documentationUrl": "https://stratadb.westness.cc/docs/",
                "connectionSpecification": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "title": "StrataDB Source Spec",
                    "type": "object",
                    "required": ["endpoint"],
                    "additionalProperties": True,
                    "properties": {
                        "endpoint": {
                            "type": "string",
                            "title": "StrataDB Endpoint",
                            "description": "Connect/HTTP-JSON gateway URL (e.g. http://127.0.0.1:8080).",
                            "default": "http://127.0.0.1:8080",
                        },
                        "additional_endpoints": {
                            "type": "array",
                            "items": {"type": "string"},
                            "title": "Additional Endpoints",
                            "description": "Optional failover seed node HTTP gateway URLs.",
                        },
                        "namespace": {
                            "type": "string",
                            "title": "Namespace",
                            "default": "default",
                        },
                        "keyspaces": {
                            "type": "array",
                            "items": {"type": "string"},
                            "title": "Keyspaces",
                            "description": "Optional explicit keyspace list; when omitted, discovered via ListKeyspaces.",
                        },
                        "bearer_token": {
                            "type": "string",
                            "title": "Bearer Token",
                            "airbyte_secret": True,
                            "description": "Optional OIDC/JWT bearer token.",
                        },
                        "consumer_group": {
                            "type": "string",
                            "title": "Consumer Group",
                            "default": "airbyte_source",
                            "pattern": "^[a-z][a-z0-9_]{0,62}$",
                        },
                        "batch_size": {
                            "type": "integer",
                            "title": "Batch Size",
                            "default": 250,
                            "minimum": 1,
                            "maximum": MAX_SNAPSHOT_BATCH_SIZE,
                        },
                        "emit_envelope": {
                            "type": "boolean",
                            "title": "Emit CDC Envelope",
                            "default": False,
                        },
                        "commit_checkpoints": {
                            "type": "boolean",
                            "title": "Commit Durable StrataDB Checkpoints",
                            "description": "When enabled, commits already-durable orchestrator cursors to StrataDB at the start of each incremental sync.",
                            "default": False,
                        },
                        "timeout_seconds": {
                            "type": "number",
                            "title": "RPC Timeout (seconds)",
                            "default": 30.0,
                        },
                    },
                },
            },
        }

    def check(self, config: dict[str, Any]) -> dict[str, Any]:
        token = str(config.get("bearer_token") or "")
        try:
            cfg = self._source_config(config, keyspace="default")
            with cfg.new_client() as client:
                health = client.health().value or {}
                if health.get("ready") is False:
                    return _connection_status("FAILED", "StrataDB node reported ready=false")
            return _connection_status("SUCCEEDED")
        except Exception as exc:  # noqa: BLE001
            return _connection_status("FAILED", _redact_secret(str(exc), token))

    def discover(self, config: dict[str, Any]) -> dict[str, Any]:
        token = str(config.get("bearer_token") or "")
        ns = str(config.get("namespace") or "default")
        explicit = config.get("keyspaces")
        if isinstance(explicit, list) and explicit:
            keyspaces = [str(k) for k in explicit if str(k).strip()]
        else:
            try:
                cfg = self._source_config(config, keyspace="default")
                with cfg.new_client() as client:
                    res = client.list_keyspaces(namespace=ns)
                keyspaces = _extract_keyspace_names(res.value)
            except Exception as exc:  # noqa: BLE001
                if token and token in str(exc):
                    raise RuntimeError(_redact_secret(str(exc), token)) from None
                raise

        streams = [
            {
                "name": ks,
                "namespace": ns,
                "json_schema": DOCUMENT_JSON_SCHEMA,
                "supported_sync_modes": ["full_refresh", "incremental"],
                "source_defined_cursor": True,
                "default_cursor_field": ["_strata_position"],
                "source_defined_primary_key": [["_strata_key"]],
            }
            for ks in keyspaces
        ]
        return {"type": "CATALOG", "catalog": {"streams": streams}}

    def read(
        self,
        config: dict[str, Any],
        catalog: dict[str, Any],
        state: list[dict[str, Any]] | dict[str, Any] | None = None,
    ) -> Iterator[dict[str, Any]]:
        token = str(config.get("bearer_token") or "")
        default_ns = str(config.get("namespace") or "default")
        stream_states = _parse_airbyte_state(state, default_ns)
        configured_streams = catalog.get("streams") if isinstance(catalog, dict) else []

        try:
            for entry in configured_streams or ():
                if not isinstance(entry, dict):
                    continue
                stream_def = entry.get("stream") if isinstance(entry.get("stream"), dict) else {}
                stream_name = str(stream_def.get("name") or "")
                if not stream_name:
                    continue
                stream_ns = str(stream_def.get("namespace") or default_ns)
                sync_mode = str(entry.get("sync_mode") or "incremental").lower()

                cfg = self._source_config(config, namespace=stream_ns, keyspace=stream_name)
                reader = StrataIncrementalReader(cfg)

                with cfg.new_client() as client:
                    if sync_mode == "full_refresh":
                        for rec in reader.read_full_refresh(client):
                            yield _record_msg(stream_name, stream_ns, rec)
                    else:
                        prior = stream_states.get((stream_ns, stream_name))
                        for kind, payload in reader.read_incremental_events(
                            client,
                            prior if prior is not None else {},
                        ):
                            if kind == "record":
                                yield _record_msg(stream_name, stream_ns, payload)
                            elif kind == "state":
                                yield _state_msg(stream_name, stream_ns, payload)
        except Exception as exc:  # noqa: BLE001
            if token and token in str(exc):
                raise RuntimeError(_redact_secret(str(exc), token)) from None
            raise

    def _source_config(
        self,
        config: dict[str, Any],
        *,
        namespace: str | None = None,
        keyspace: str = "default",
    ) -> StrataSourceConfig:
        ns = namespace or str(config.get("namespace") or "default")
        raw_add = config.get("additional_endpoints")
        add_eps = [str(e) for e in raw_add if str(e).strip()] if isinstance(raw_add, list) else []
        token = config.get("bearer_token")
        return StrataSourceConfig(
            endpoint=str(config.get("endpoint") or "http://127.0.0.1:8080"),
            namespace=ns,
            keyspace=keyspace,
            additional_endpoints=add_eps,
            bearer_token=str(token) if token else None,
            consumer_group=str(config.get("consumer_group") or "airbyte_source"),
            principal=str(config.get("principal") or "airbyte_source"),
            batch_size=int(config["batch_size"]) if config.get("batch_size") is not None else 250,
            max_batches_per_run=(
                int(config["max_batches_per_run"])
                if config.get("max_batches_per_run") is not None
                else None
            ),
            timeout_seconds=(
                float(config["timeout_seconds"])
                if config.get("timeout_seconds") is not None
                else 30.0
            ),
            max_retries=int(config["max_retries"]) if config.get("max_retries") is not None else 10,
            include_deletes=bool(config.get("include_deletes", True)),
            emit_envelope=bool(config.get("emit_envelope", False)),
            commit_checkpoints=bool(config.get("commit_checkpoints", False)),
        )


def _redact_secret(message: str, secret: str) -> str:
    return message.replace(secret, "[REDACTED]") if secret else message


def _connection_status(status: str, message: str | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"status": status}
    if message:
        body["message"] = message
    return {"type": "CONNECTION_STATUS", "connectionStatus": body}


def _record_msg(stream: str, namespace: str, data: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "RECORD",
        "record": {
            "stream": stream,
            "namespace": namespace,
            "emitted_at": int(time.time() * 1000),
            "data": data,
        },
    }


def _state_msg(stream: str, namespace: str, stream_state: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "STATE",
        "state": {
            "type": "STREAM",
            "stream": {
                "stream_descriptor": {"name": stream, "namespace": namespace},
                "stream_state": stream_state,
            },
        },
    }


def _extract_keyspace_names(val: dict[str, Any] | None) -> list[str]:
    names: list[str] = []
    for raw in (val or {}).get("keyspaces") or ():
        if isinstance(raw, dict):
            name = str(raw.get("name") or raw.get("keyspace") or "")
        elif isinstance(raw, str):
            name = raw
        else:
            name = ""
        if name and not name.startswith("_") and name not in names:
            names.append(name)
    return sorted(names) if names else ["default"]


def _parse_airbyte_state(
    raw_state: list[dict[str, Any]] | dict[str, Any] | None,
    default_ns: str,
) -> dict[tuple[str, str], dict[str, Any]]:
    out: dict[tuple[str, str], dict[str, Any]] = {}
    if isinstance(raw_state, list):
        for entry in raw_state:
            if not isinstance(entry, dict):
                continue
            st = entry.get("stream") if isinstance(entry.get("stream"), dict) else None
            if not st:
                continue
            desc = st.get("stream_descriptor") if isinstance(st.get("stream_descriptor"), dict) else {}
            name = str(desc.get("name") or "")
            ns = str(desc.get("namespace") or default_ns)
            sdata = st.get("stream_state")
            if name and isinstance(sdata, dict):
                out[(ns, name)] = sdata
    elif isinstance(raw_state, dict):
        # Legacy flat state map: {stream_name: {partitions: ...}}
        for name, sdata in raw_state.items():
            if isinstance(sdata, dict):
                out[(default_ns, str(name))] = sdata
    return out
