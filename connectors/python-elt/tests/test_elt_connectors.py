"""Offline mock-HTTP and live strata-node tests for StrataDB Python ELT (dlt + Airbyte)."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

# Ensure local sdks/python and connectors/python-elt are importable without pip install.
REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT / "sdks" / "python"))
sys.path.insert(0, str(REPO_ROOT / "connectors" / "python-elt"))

from stratadb import StrataClient  # noqa: E402
from stratadb_elt import (  # noqa: E402
    AirbyteSource,
    StrataIncrementalReader,
    StrataSourceConfig,
    run_airbyte_cli,
    stratadb_resource,
    stratadb_source,
)


def _start_mock_server(handler_fn: Callable[[str, dict[str, Any]], tuple[int, dict[str, Any]]]) -> ThreadingHTTPServer:
    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or "0")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            body = json.loads(raw.decode("utf-8")) if raw.strip() else {}
            status, resp = handler_fn(self.path, body)
            encoded = json.dumps(resp).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


class TestPythonEltConnectors(unittest.TestCase):
    def test_config_validation_rejects_bad_consumer_group_and_batch_size(self) -> None:
        with self.assertRaises(ValueError):
            StrataSourceConfig(consumer_group="bad-hyphen")
        with self.assertRaises(ValueError):
            StrataSourceConfig(batch_size=1001)
        with self.assertRaises(ValueError):
            StrataSourceConfig(endpoint="   ")

    def test_multi_page_snapshot_commits_page1_cut_and_resumes_mid_snapshot(self) -> None:
        checkpoints: list[dict[str, Any]] = []
        sub_reqs: list[dict[str, Any]] = []
        sub_calls = 0

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal sub_calls
            if path == "/strata.v1.StrataAdmin/EnsureConsumer":
                return 200, {"created": True}
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {
                    "routing_version": 1,
                    "partitions": [
                        {"partition_id": "p0", "sealed": False},
                        {"partition_id": "p_old", "sealed": True},
                    ],
                }
            if path == "/strata.v1.StrataFeed/GetCheckpoints":
                return 200, {"cursors": []}
            if path == "/strata.v1.StrataData/Snapshot":
                resume = body.get("resume_after") or ""
                if not resume:
                    return 200, {
                        "documents": [
                            {
                                "key": ["acme", "o1"],
                                "json": {"amount": 10},
                                "version": {"epoch": 1, "position": 2},
                                "updated_at_micros": 1000,
                            }
                        ],
                        "snapshot_position": {"epoch": 1, "position": 2},
                        "resume_after": "aabb",
                        "done": False,
                    }
                return 200, {
                    "documents": [
                        {
                            "key": ["acme", "o2"],
                            "json": {"amount": 20},
                            "version": {"epoch": 1, "position": 5},
                            "updated_at_micros": 2000,
                        }
                    ],
                    "snapshot_position": {"epoch": 1, "position": 5},
                    "done": True,
                }
            if path == "/strata.v1.StrataFeed/Subscribe":
                sub_reqs.append(body)
                sub_calls += 1
                if sub_calls == 1:
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0", "epoch": 1, "position": 3},
                                "key": ["acme", "o1"],
                                "committed_at_micros": 3000,
                                "kind": "delete",
                                "payload": {"old_json": {"amount": 10}, "reason": 2},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p0", "epoch": 1, "position": 3}],
                    }
                return 200, {"items": []}
            if path == "/strata.v1.StrataFeed/Checkpoint":
                checkpoints.append(body)
                return 200, {"updated": True}
            return 404, {"code": "NotFound", "message": path}

        srv = _start_mock_server(handle)
        try:
            url = f"http://127.0.0.1:{srv.server_port}"
            # Run 1 stops after page 1 (max_batches_per_run=1), persisting resume_after + snapshot_cut=2.
            state: dict[str, Any] = {}
            res1 = stratadb_resource(
                endpoint=url,
                namespace="storefront",
                keyspace="orders",
                consumer_group="elt_multi_page",
                batch_size=10,
                max_batches_per_run=1,
                state=state,
            )
            recs1 = list(res1())
            self.assertEqual(len(recs1), 1)
            self.assertEqual(recs1[0]["_strata_key"], '["acme","o1"]')
            self.assertEqual(len(checkpoints), 0)
            self.assertEqual(state["partitions"]["p0"]["resume_after"], "aabb")
            self.assertEqual(state["partitions"]["p0"]["snapshot_cut"], {"epoch": 1, "position": 2})

            # Run 2 resumes page 2 -> establishes page-1 cut (pos=2), then subscribes from pos=2 and gets delete(reason=2 -> expired).
            res2 = stratadb_resource(
                endpoint=url,
                namespace="storefront",
                keyspace="orders",
                consumer_group="elt_multi_page",
                batch_size=10,
                state=state,
                commit_checkpoints=True,
            )
            recs2 = list(res2())
            self.assertEqual(len(recs2), 2)
            self.assertEqual(recs2[0]["_strata_key"], '["acme","o2"]')
            self.assertEqual(recs2[1]["_strata_op"], "delete")
            self.assertTrue(recs2[1]["_strata_deleted"])
            self.assertEqual(recs2[1]["_strata_delete_reason"], "expired")

            # Checkpoints are NOT committed eagerly during extraction before downstream load commits.
            self.assertEqual(len(checkpoints), 0)
            self.assertEqual(sub_reqs[0]["cursor"]["position"], 2)
            self.assertEqual(state["partitions"]["p0"]["cursor"], {"epoch": 1, "position": 3})

            # Run 3 passes the durable state from Run 2 -> commits confirmed pos=3 checkpoint on StrataDB.
            res3 = stratadb_resource(
                endpoint=url,
                namespace="storefront",
                keyspace="orders",
                consumer_group="elt_multi_page",
                batch_size=10,
                state=state,
                commit_checkpoints=True,
            )
            self.assertEqual(list(res3()), [])
            self.assertEqual(len(checkpoints), 1)
            self.assertEqual(checkpoints[0]["cursors"][0]["position"], 3)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_explicit_empty_safe_cursors_does_not_advance_state_or_checkpoint(self) -> None:
        checkpoints: list[dict[str, Any]] = []

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            if path == "/strata.v1.StrataAdmin/EnsureConsumer":
                return 200, {"created": True}
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {"partitions": [{"partition_id": "p0", "sealed": False}]}
            if path == "/strata.v1.StrataFeed/GetCheckpoints":
                return 200, {"cursors": [{"partition_id": "p0", "epoch": 1, "position": 1}]}
            if path == "/strata.v1.StrataFeed/Subscribe":
                return 200, {
                    "items": [
                        {
                            "type": "change",
                            "cursor": {"partition_id": "p0", "epoch": 1, "position": 5},
                            "key": ["k1"],
                            "kind": "upsert",
                            "payload": {"new_json": {"v": 1}},
                        }
                    ],
                    "safe_cursors": [],
                }
            if path == "/strata.v1.StrataFeed/Checkpoint":
                checkpoints.append(body)
                return 200, {"updated": True}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            cfg = StrataSourceConfig(
                endpoint=f"http://127.0.0.1:{srv.server_port}",
                consumer_group="elt_safe_empty",
            )
            reader = StrataIncrementalReader(cfg)
            states: list[dict[str, Any]] = []
            prior_state = {"partitions": {"p0": {"snapshot_done": True, "cursor": {"epoch": 1, "position": 1}}}}
            with cfg.new_client() as client:
                recs = list(reader.read_incremental(client, prior_state, on_state_update=states.append))
            self.assertEqual(len(recs), 1)
            self.assertEqual(len(checkpoints), 0)
            self.assertEqual(len(states), 0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_airbyte_protocol_spec_check_discover_read_and_redaction(self) -> None:
        sub_calls = 0

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal sub_calls
            if path == "/strata.v1.StrataAdmin/Health":
                return 200, {"ready": True, "node_id": "n1"}
            if path == "/strata.v1.StrataAdmin/ListKeyspaces":
                return 200, {"keyspaces": [{"name": "orders"}, {"name": "_internal"}, {"name": "users"}]}
            if path == "/strata.v1.StrataAdmin/EnsureConsumer":
                return 200, {"created": True}
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {"partitions": [{"partition_id": "p0", "sealed": False}]}
            if path == "/strata.v1.StrataFeed/GetCheckpoints":
                return 200, {"cursors": []}
            if path == "/strata.v1.StrataData/Snapshot":
                return 200, {
                    "documents": [
                        {
                            "key": ["t1", "1"],
                            "json": {"total": 50},
                            "version": {"epoch": 1, "position": 2},
                            "updated_at_micros": 1000,
                        }
                    ],
                    "snapshot_position": {"epoch": 1, "position": 2},
                    "done": True,
                }
            if path == "/strata.v1.StrataFeed/Subscribe":
                sub_calls += 1
                if sub_calls == 2:
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0", "epoch": 1, "position": 4},
                                "key": ["t1", "2"],
                                "kind": "upsert",
                                "payload": {"new_json": {"total": 99}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p0", "epoch": 1, "position": 4}],
                    }
                return 200, {"items": []}
            if path == "/strata.v1.StrataFeed/Checkpoint":
                return 200, {"updated": True}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            url = f"http://127.0.0.1:{srv.server_port}"
            ab = AirbyteSource()

            spec = ab.spec()
            self.assertEqual(spec["type"], "SPEC")
            self.assertTrue(spec["spec"]["connectionSpecification"]["properties"]["bearer_token"]["airbyte_secret"])

            chk = ab.check({"endpoint": url})
            self.assertEqual(chk["connectionStatus"]["status"], "SUCCEEDED")

            # Verify token redaction on failed check.
            secret = "super-secret-jwt-token-xyz"
            bad = ab.check({"endpoint": f"http://127.0.0.1:1/{secret}", "bearer_token": secret, "max_retries": 0, "timeout_seconds": 0.5})
            self.assertEqual(bad["connectionStatus"]["status"], "FAILED")
            self.assertNotIn(secret, bad["connectionStatus"]["message"])

            # Discover filters out internal `_` keyspaces.
            disc = ab.discover({"endpoint": url, "namespace": "storefront"})
            names = [s["name"] for s in disc["catalog"]["streams"]]
            self.assertEqual(names, ["orders", "users"])

            # Test dlt source auto-discovery too.
            dlt_resources = stratadb_source(endpoint=url, namespace="storefront")
            self.assertEqual([r.__name__ for r in dlt_resources], ["orders", "users"])

            # Airbyte CLI read (incremental run 1 -> save STATE -> incremental run 2).
            cfg_obj = {"endpoint": url, "namespace": "storefront", "consumer_group": "ab_test", "commit_checkpoints": False}
            cat_obj = {
                "streams": [
                    {
                        "stream": {"name": "orders", "namespace": "storefront", "json_schema": {}},
                        "sync_mode": "incremental",
                        "destination_sync_mode": "append",
                    }
                ]
            }
            with tempfile.TemporaryDirectory() as td:
                cfg_p = Path(td) / "cfg.json"
                cat_p = Path(td) / "cat.json"
                st_p = Path(td) / "state.json"
                cfg_p.write_text(json.dumps(cfg_obj), encoding="utf-8")
                cat_p.write_text(json.dumps(cat_obj), encoding="utf-8")

                buf1 = io.StringIO()
                with redirect_stdout(buf1):
                    rc1 = run_airbyte_cli(["read", "--config", str(cfg_p), "--catalog", str(cat_p)])
                self.assertEqual(rc1, 0)
                msgs1 = [json.loads(line) for line in buf1.getvalue().splitlines() if line.strip()]
                recs1 = [m["record"]["data"] for m in msgs1 if m["type"] == "RECORD"]
                states1 = [m["state"] for m in msgs1 if m["type"] == "STATE"]
                self.assertEqual(len(recs1), 1)
                self.assertEqual(recs1[0]["total"], 50)
                self.assertTrue(len(states1) >= 1)

                st_p.write_text(json.dumps([states1[-1]]), encoding="utf-8")
                buf2 = io.StringIO()
                with redirect_stdout(buf2):
                    rc2 = run_airbyte_cli(["read", "--config", str(cfg_p), "--catalog", str(cat_p), "--state", str(st_p)])
                self.assertEqual(rc2, 0)
                msgs2 = [json.loads(line) for line in buf2.getvalue().splitlines() if line.strip()]
                recs2 = [m["record"]["data"] for m in msgs2 if m["type"] == "RECORD"]
                self.assertEqual(len(recs2), 1)
                self.assertEqual(recs2[0]["total"], 99)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_live_strata_node_dlt_and_airbyte_incremental_roundtrip(self) -> None:
        url = os.environ.get("STRATA_LIVE_TEST_URL", "").strip()
        if not url:
            self.skipTest("set STRATA_LIVE_TEST_URL to run live strata-node Python ELT test")

        with StrataClient(url, namespace="default", keyspace="default") as client:
            client.put({"key": ["elt", "doc-1"], "json": {"id": "doc-1", "v": 100}})

            ab = AirbyteSource()
            self.assertEqual(ab.check({"endpoint": url})["connectionStatus"]["status"], "SUCCEEDED")
            disc = ab.discover({"endpoint": url, "namespace": "default"})
            self.assertIn("default", [s["name"] for s in disc["catalog"]["streams"]])

            cfg = {"endpoint": url, "namespace": "default", "consumer_group": "ab_live_test"}
            catalog = {
                "streams": [
                    {
                        "stream": {"name": "default", "namespace": "default", "json_schema": {}},
                        "sync_mode": "incremental",
                    }
                ]
            }
            msgs1 = list(ab.read(cfg, catalog))
            recs1 = [m["record"]["data"] for m in msgs1 if m["type"] == "RECORD"]
            states1 = [m["state"] for m in msgs1 if m["type"] == "STATE"]
            self.assertTrue(any(r["_strata_key"] == '["elt","doc-1"]' and r["v"] == 100 for r in recs1))
            self.assertTrue(len(states1) >= 1)

            # Mutate + delete, then run incremental pass 2 with saved STATE.
            client.put({"key": ["elt", "doc-2"], "json": {"id": "doc-2", "v": 200}})
            client.delete({"key": ["elt", "doc-1"]})

            msgs2 = list(ab.read(cfg, catalog, [states1[-1]]))
            recs2 = [m["record"]["data"] for m in msgs2 if m["type"] == "RECORD"]
            self.assertTrue(any(r["_strata_key"] == '["elt","doc-2"]' and r["v"] == 200 for r in recs2))
            self.assertTrue(
                any(r["_strata_key"] == '["elt","doc-1"]' and r["_strata_deleted"] is True for r in recs2)
            )

            # Also verify dlt incremental resource round-trip.
            dlt_state: dict[str, Any] = {}
            res = stratadb_resource(
                endpoint=url,
                namespace="default",
                keyspace="default",
                consumer_group="dlt_live_test",
                state=dlt_state,
            )
            run1 = list(res())
            self.assertTrue(any(r["_strata_key"] == '["elt","doc-2"]' for r in run1))
            client.put({"key": ["elt", "doc-3"], "json": {"id": "doc-3", "v": 300}})
            run2 = list(res())
            self.assertEqual([r["_strata_key"] for r in run2], ['["elt","doc-3"]'])


if __name__ == "__main__":
    unittest.main()
