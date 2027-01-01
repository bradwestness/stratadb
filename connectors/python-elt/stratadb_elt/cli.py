"""Airbyte Protocol stdio CLI entrypoint (`stratadb-airbyte`)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .airbyte import AirbyteSource


def _load_json(path: str) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _emit(msg: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(msg, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="stratadb-airbyte",
        description="StrataDB Airbyte Protocol JSON-lines source connector.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("spec")

    p_check = sub.add_parser("check")
    p_check.add_argument("--config", required=True)

    p_disc = sub.add_parser("discover")
    p_disc.add_argument("--config", required=True)

    p_read = sub.add_parser("read")
    p_read.add_argument("--config", required=True)
    p_read.add_argument("--catalog", required=True)
    p_read.add_argument("--state", required=False)

    args = parser.parse_args(argv)
    source = AirbyteSource()

    if args.command == "spec":
        _emit(source.spec())
        return 0
    if args.command == "check":
        _emit(source.check(_load_json(args.config)))
        return 0
    if args.command == "discover":
        _emit(source.discover(_load_json(args.config)))
        return 0
    if args.command == "read":
        cfg = _load_json(args.config)
        catalog = _load_json(args.catalog)
        state = _load_json(args.state) if args.state else None
        for msg in source.read(cfg, catalog, state):
            _emit(msg)
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
