"""Full specs/client-behavior.md parity tests for the StrataDB Python SDK."""

from __future__ import annotations

import concurrent.futures
import datetime
import http.server
import json
import threading
import time
import unittest
from typing import Any

from stratadb import (
    AccessToken,
    LiveChangeFeedProcessor,
    StrataClient,
    StrataError,
    analyze_query,
    deadletter_idempotency_key,
    normalize_key_components,
    validate_bearer_token,
    validate_ttl_seconds,
)


class StrataPythonParityTest(unittest.TestCase):
    def test_defaults_validation_naive_datetime_and_advisor(self) -> None:
        client = StrataClient("http://127.0.0.1:8080")
        self.assertEqual(client.operation_timeout_seconds, 30.0)
        self.assertEqual(client.attempt_timeout_seconds, 5.0)
        self.assertEqual(client.write_retry_window_seconds, 240.0)
        self.assertEqual(client.max_retries, 49)

        # TT-05: reject 0, negative, float, and sub-second timedelta TTL
        for bad in (0, -1, 0.5, datetime.timedelta(milliseconds=500), True):
            with self.assertRaises(StrataError) as ctx:
                validate_ttl_seconds(bad)  # type: ignore[arg-type]
            self.assertEqual(ctx.exception.kind, "InvalidArgument")
        self.assertEqual(validate_ttl_seconds(datetime.timedelta(seconds=5)), 5)

        # §3: reject naive datetime, accept timezone-aware UTC datetime
        with self.assertRaises(StrataError) as ctx:
            normalize_key_components([datetime.datetime(2026, 1, 1, 0, 0, 0)])
        self.assertEqual(ctx.exception.reason, "NAIVE_DATETIME")

        utc_dt = datetime.datetime(1970, 1, 1, 0, 0, 42, tzinfo=datetime.timezone.utc)
        self.assertEqual(normalize_key_components([utc_dt]), [{"$ts": 42_000_000}])

        # Visible ASCII bearer validation
        with self.assertRaises(StrataError) as ctx:
            validate_bearer_token("bad token\r\n")
        self.assertEqual(ctx.exception.kind, "Unauthenticated")

        # Canonical DLQ key & advisor
        self.assertEqual(deadletter_idempotency_key("p0", 7), "dl:p0:7:0")
        recs = analyze_query(500, 2, 20, True)
        self.assertEqual(len(recs), 2)

    def test_coalesced_401_short_ttl_batch_scan_index_and_live_feed(self) -> None:
        state: dict[str, Any] = {"checkpoints": 0, "dead_letters": []}
        lock = threading.Lock()

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                if self.headers.get("Authorization") != "Bearer jwt-v2":
                    raw = b"non-json expired"
                    self.send_response(401)
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return

                if self.path.endswith("/Health"):
                    self._send(200, {"node_id": "n1", "ready": True})
                elif self.path.endswith("/DescribeKeyspace"):
                    self._send(
                        200,
                        {
                            "spec": {
                                "indexes": [
                                    {"name": "by_cat", "state": 2},
                                    {"name": "building_idx", "state": 1},
                                ]
                            }
                        },
                    )
                elif self.path.endswith("/Batch"):
                    self._send(200, {"results": [{"version": {"epoch": 1, "position": 10}}]})
                elif self.path.endswith("/Scan"):
                    ks = (body.get("keyspace") or {}).get("keyspace")
                    if ks == "products.by_cat":
                        self._send(
                            200,
                            {
                                "documents": [
                                    {
                                        "key": ["cat", "a"],
                                        "json": {"sourceKey": ["a"], "sourceVersion": 10},
                                        "version": {"epoch": 1, "position": 1},
                                    },
                                    {
                                        "key": ["cat", "stale"],
                                        "json": {"sourceKey": ["stale"], "sourceVersion": 9},
                                        "version": {"epoch": 1, "position": 2},
                                    },
                                ]
                            },
                        )
                    elif body.get("page_token") == "p2":
                        self._send(
                            200,
                            {
                                "documents": [
                                    {"key": ["b"], "json": {"name": "B"}, "version": {"epoch": 1, "position": 11}}
                                ]
                            },
                        )
                    else:
                        self._send(
                            200,
                            {
                                "documents": [
                                    {"key": ["a"], "json": {"name": "A"}, "version": {"epoch": 1, "position": 10}}
                                ],
                                "next_page_token": "p2",
                                "metrics": {"keys_examined": 200, "docs_returned": 1, "seeks": 2},
                            },
                        )
                elif self.path.endswith("/GetMany"):
                    self._send(
                        200,
                        {
                            "items": [
                                {
                                    "request_index": 0,
                                    "document": {
                                        "key": ["a"],
                                        "json": {"name": "A"},
                                        "version": {"epoch": 1, "position": 10},
                                    },
                                },
                                {
                                    "request_index": 1,
                                    "document": {
                                        "key": ["stale"],
                                        "json": {"name": "Stale"},
                                        "version": {"epoch": 1, "position": 12},
                                    },
                                },
                            ]
                        },
                    )
                elif self.path.endswith("/EnsureConsumer"):
                    self._send(200, {"deadletter_keyspace": "products.deadletter.cg_py"})
                elif self.path.endswith("/Subscribe"):
                    self._send(
                        200,
                        {
                            "items": [
                                {
                                    "type": "change",
                                    "cursor": {"partition_id": "p0", "epoch": 1, "position": 1},
                                    "key": ["ok"],
                                    "payload": {},
                                },
                                {
                                    "type": "change",
                                    "cursor": {"partition_id": "p0", "epoch": 1, "position": 2},
                                    "key": ["poison"],
                                    "payload": {},
                                },
                            ]
                        },
                    )
                elif self.path.endswith("/Put"):
                    with lock:
                        state["dead_letters"].append(body)
                    self._send(200, {"version": {"epoch": 1, "position": 99}})
                elif self.path.endswith("/Checkpoint"):
                    with lock:
                        state["checkpoints"] += 1
                    self._send(200, {"ok": True})
                else:
                    self._send(404, {"code": "NotFound", "message": "unknown"})

            def _send(self, code: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{server.server_port}"
            calls_lock = threading.Lock()
            token_calls = 0

            def provider(force_refresh: bool) -> AccessToken:
                nonlocal token_calls
                with calls_lock:
                    token_calls += 1
                    n = token_calls
                tok = "jwt-v1-stale" if (n == 1 and not force_refresh) else "jwt-v2"
                return AccessToken(tok, expires_at=time.time() + 3600.0)

            with StrataClient(
                base_url,
                validate_on_start=True,
                pre_registered_keyspaces=["products"],
                token_provider=provider,
            ) as client:
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(client.health)
                    f2 = pool.submit(client.describe_keyspace, keyspace="products")
                    f1.result()
                    f2.result()
                self.assertEqual(token_calls, 2)

                # Short-TTL (< 5 min refreshAhead) direct reuse on 401 retry
                short_calls = 0

                def short_provider(force_refresh: bool) -> AccessToken:
                    nonlocal short_calls
                    short_calls += 1
                    return AccessToken("jwt-v2" if force_refresh else "jwt-v1-stale", time.time() + 30.0)

                with StrataClient(base_url, token_provider=short_provider) as sc:
                    sc.health()
                self.assertEqual(short_calls, 2)

                client.start()
                ks: Any = client.keyspace("products")
                ks.batch([{"op": "put", "key": ["a"], "json": {"name": "A"}}])

                all_docs = list(ks.scan_all("*", filter_cel="true", include_metrics=True))
                self.assertEqual([d.value["name"] for d in all_docs], ["A", "B"])

                idx_docs = ks.index_scan("by_cat", "cat:*")
                self.assertEqual(len(idx_docs), 1)
                self.assertEqual(idx_docs[0].value["name"], "A")

                with self.assertRaises(StrataError) as ctx:
                    ks.index_scan("building_idx", "*")
                self.assertEqual(ctx.exception.kind, "IndexNotQueryable")

                proc = LiveChangeFeedProcessor(client, "cg_py", keyspace="products", max_attempts=2)
                proc.start()

                def on_record(rec: Any) -> None:
                    if rec.position == 2:
                        raise RuntimeError("boom")

                out = proc.poll_and_process(on_record)
                self.assertEqual(out.processed, 1)
                self.assertEqual(len(out.dead_lettered), 1)
                self.assertEqual(len(state["dead_letters"]), 1)
                self.assertEqual(state["checkpoints"], 1)

            # Closed client fails fast
            with self.assertRaises(StrataError) as ctx:
                client.health()
            self.assertEqual(ctx.exception.reason, "CLIENT_CLOSED")
        finally:
            server.shutdown()
            server.server_close()

    def test_zone_preferred_eventual_routing_and_owner_fallback(self) -> None:
        from stratadb.routing import RoutingState

        routing = RoutingState("http://127.0.0.1:9000", zone="az-b")
        routing.update_routes(
            "default/catalog",
            {
                "partitions": [
                    {
                        "partition_id": "p1",
                        "owner_addr": "http://127.0.0.1:9001",
                        "owner_zone": "az-a",
                        "replica_addrs": ["http://127.0.0.1:9001", "http://127.0.0.1:9002"],
                        "replica_zones": ["az-a", "az-b"],
                    }
                ]
            },
        )
        self.assertEqual(
            routing.select_endpoint("default/catalog", eventual=True),
            "http://127.0.0.1:9002",
        )
        self.assertEqual(
            routing.select_endpoint("default/catalog", eventual=False),
            "http://127.0.0.1:9001",
        )
        self.assertEqual(
            routing.select_fallback_endpoint("default/catalog", None, "http://127.0.0.1:9002"),
            "http://127.0.0.1:9001",
        )


if __name__ == "__main__":
    unittest.main()
