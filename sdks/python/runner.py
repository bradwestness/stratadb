"""Thin Python stdio JSON-lines conformance runner (`specs/conformance.md` §1.3)."""

from __future__ import annotations

import json
import sys
from typing import Any

from stratadb import (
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
                client = StrataClient(
                    str(args.get("base_url", "")),
                    namespace=str(args.get("namespace", "default")),
                    keyspace=str(args.get("keyspace", "default")),
                    max_retries=int(args.get("max_retries", 3)),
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
            elif op == "health":
                res = require_client().health()
                out = ok_resp(res.value, res.attempts)
            elif op == "get_routing":
                res = require_client().get_routing()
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
            elif op == "scan":
                res = require_client().scan(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "explain":
                res = require_client().explain(args)
                out = ok_resp(res.value, res.attempts)
            elif op == "close":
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
