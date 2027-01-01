"""Example: incrementally sync StrataDB keyspaces into DuckDB via dlt."""

from __future__ import annotations

import os

import dlt
from stratadb_elt import stratadb_source


def main() -> None:
    endpoint = os.environ.get("STRATA_ENDPOINT", "http://127.0.0.1:8080")
    pipeline = dlt.pipeline(
        pipeline_name="stratadb_storefront",
        destination="duckdb",
        dataset_name="storefront",
    )
    source = stratadb_source(
        endpoint=endpoint,
        namespace="storefront",
        keyspaces=["orders"],
        consumer_group="dlt_storefront",
    )
    info = pipeline.run(source)
    print(info)


if __name__ == "__main__":
    main()
