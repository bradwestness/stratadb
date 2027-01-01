"""StrataDB Python ELT connectors: dlt incremental source and Airbyte Protocol source."""

from __future__ import annotations

from typing import Sequence

from .airbyte import AirbyteSource
from .dlt_source import stratadb_resource, stratadb_source
from .reader import StrataIncrementalReader, StrataSourceConfig


def run_airbyte_cli(argv: Sequence[str] | None = None) -> int:
    from .cli import main

    return main(argv)


__all__ = [
    "AirbyteSource",
    "StrataIncrementalReader",
    "StrataSourceConfig",
    "run_airbyte_cli",
    "stratadb_resource",
    "stratadb_source",
]
