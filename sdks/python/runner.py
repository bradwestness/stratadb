"""Thin Python stdio JSON-lines conformance runner (`specs/conformance.md` §1.3)."""

from __future__ import annotations

import json
import sys
import time
from typing import Any

from stratadb import (
    AccessToken,
    FieldEncryptor,
    StrataClient,
    StrataError,
    encode_key_tuple,
    parse_key_pattern,
    translate_field_name,
)


def ok_resp(value: Any, attempts: int = 1) -> str:
    return json.dumps({"ok": True, "value": value, "error": None, "attempts": attempts})


def err_resp(exc: Exception) -> str:
    if isinstance(exc, StrataError):
        return json.dumps(
            {
                "ok": False,
                "value": None,
                "error": {
                    "kind": exc.kind,
                    "reason": exc.reason,
                    "message": exc.message,
                    "outcome_unknown": exc.outcome_unknown,
                },
                "attempts": exc.attempts,
            }
        )
    return json.dumps(
        {
            "ok": False,
            "value": None,
            "error": {
                "kind": "Internal",
                "reason": "INTERNAL",
                "message": str(exc),
                "outcome_unknown": False,
            },
            "attempts": 1,
        }
    )


def _build_token_provider(raw: Any) -> Any:
    if not isinstance(raw, list) or not raw:
        return None
    tokens = [str(t) for t in raw]
    state = {"idx": 0}

    def provider(force_refresh: bool) -> AccessToken:
        if force_refresh and state["idx"] + 1 < len(tokens):
            state["idx"] += 1
        return AccessToken(tokens[state["idx"]], expires_at=time.time() + 3600.0)

    return provider


def main() -> None:
    client: StrataClient | None = None

    def require_client() -> StrataClient:
        if client is None:
            raise StrataError("InvalidArgument", "runner not configured")
        return client

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        is_close = False
        try:
            req = json.loads(line)
            op = str(req.get("op", ""))
            args = req.get("args") or {}
            if op == "configure":
                if client is not None:
                    client.close()
                provider = _build_token_provider(args.get("refresh_tokens"))
                bearer = (
                    str(args["bearer_token"])
                    if provider is None and isinstance(args.get("bearer_token"), str)
                    else None
                )
                client = StrataClient(
                    str(args.get("base_url", "")),
                    namespace=str(args.get("namespace", "default")),
                    keyspace=str(args.get("keyspace", "default")),
                    max_retries=int(args.get("max_retries", 3)),
                    bearer_token=bearer,
                    token_provider=provider,
                )
                out = ok_resp({"configured": True})
            elif op == "encode_key":
                out = ok_resp({"hex": encode_key_tuple(args.get("elements", [])).hex()})
            elif op == "field_name":
                out = ok_resp(
                    {
                        "translated": translate_field_name(
                            str(args.get("name", "")), str(args.get("policy", "exact"))
                        )
                    }
                )
            elif op == "parse_pattern":
                out = ok_resp({"elements": parse_key_pattern(str(args.get("pattern", "")))})
            elif op == "encrypt_field":
                try:
                    raw_key = bytes.fromhex(str(args.get("key_hex", "")))
                except ValueError as exc:
                    raise StrataError("InvalidArgument", f"invalid key_hex: {exc}") from exc
                enc = FieldEncryptor(str(args.get("key_id", "")), raw_key)
                out = ok_resp(
                    {"envelope": enc.encrypt_value(args.get("value"), str(args.get("aad", "")))}
                )
            elif op == "decrypt_field":
                try:
                    raw_key = bytes.fromhex(str(args.get("key_hex", "")))
                except ValueError as exc:
                    raise StrataError("InvalidArgument", f"invalid key_hex: {exc}") from exc
                enc = FieldEncryptor(str(args.get("key_id", "")), raw_key)
                out = ok_resp(
                    {"value": enc.decrypt_value(args.get("envelope") or {}, str(args.get("aad", "")))}
                )
            elif op == "health":
                res = require_client().health()
                out = ok_resp(res.value, res.attempts)
            elif op == "get_routing":
                res = require_client().get_routing()
                out = ok_resp(res.value, res.attempts)
            elif op == "describe_keyspace":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().describe_keyspace(
                    namespace=ks.get("namespace"), keyspace=ks.get("keyspace")
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "create_keyspace":
                res = require_client().create_keyspace(
                    args.get("spec") or {},
                    if_not_exists=bool(args.get("if_not_exists", True)),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "list_keyspaces":
                res = require_client().list_keyspaces(namespace=args.get("namespace"))
                out = ok_resp(res.value, res.attempts)
            elif op == "drop_keyspace":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().drop_keyspace(
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                    grace_period_seconds=args.get("grace_period_seconds"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "undrop_keyspace":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().undrop_keyspace(
                    namespace=ks.get("namespace"), keyspace=ks.get("keyspace")
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "list_consumers":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().list_consumers(
                    namespace=ks.get("namespace"), keyspace=ks.get("keyspace")
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "drop_consumer":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().drop_consumer(
                    str(args.get("consumer_group", "")),
                    force=bool(args.get("force", False)),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "get_index_advice":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().get_index_advice(
                    namespace=ks.get("namespace"), keyspace=ks.get("keyspace")
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "get_as_of":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().query.get_as_of(
                    args.get("key") or [],
                    int(args.get("as_of_micros", 0)),
                    consistency=args.get("consistency"),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "history":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().query.history(
                    args.get("key") or [],
                    as_of_micros=args.get("as_of_micros"),
                    since_micros=args.get("since_micros"),
                    limit=int(args.get("limit", 100)),
                    reverse=bool(args.get("reverse", False)),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "aggregate":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().query.aggregate(
                    args.get("pattern") or [],
                    args.get("metrics") or [],
                    group_by=args.get("group_by"),
                    filter_cel=args.get("filter_cel"),
                    consistency=args.get("consistency"),
                    include_metrics=bool(args.get("include_metrics", False)),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "watch":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().query.watch_batch(
                    args.get("pattern") or [],
                    filter_cel=args.get("filter_cel"),
                    include_initial=bool(args.get("include_initial", False)),
                    partition_id=args.get("partition_id"),
                    max_items=int(args.get("max_items", 100)),
                    wait_ms=int(args.get("wait_ms", 200)),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "put":
                res = require_client().put(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "get":
                res = require_client().get(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "get_many":
                res = require_client().get_many(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "patch":
                res = require_client().patch(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "delete":
                res = require_client().delete(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "batch":
                res = require_client().batch(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "scan":
                res = require_client().scan(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "explain":
                res = require_client().explain(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "snapshot":
                res = require_client().snapshot(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "ensure_consumer":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().ensure_consumer(
                    str(args.get("consumer_group", "")),
                    principal=str(args.get("principal", "python-runner")),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "subscribe":
                res = require_client().subscribe_batch(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "checkpoint":
                res = require_client().checkpoint(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "get_checkpoints":
                ks = args.get("keyspace") if isinstance(args.get("keyspace"), dict) else {}
                res = require_client().get_checkpoints(
                    str(args.get("consumer_group", "")),
                    namespace=ks.get("namespace"),
                    keyspace=ks.get("keyspace"),
                )
                out = ok_resp(res.value, res.attempts)
            elif op == "close":
                if client is not None:
                    client.close()
                is_close = True
                out = ok_resp({"closed": True})
            else:
                raise StrataError("InvalidArgument", f"unsupported op '{op}'")
        except Exception as exc:
            out = err_resp(exc)
        sys.stdout.write(out + "\n")
        sys.stdout.flush()
        if is_close:
            break


if __name__ == "__main__":
    main()
