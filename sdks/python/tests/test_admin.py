from __future__ import annotations

import http.server
import json
import threading
import unittest

from stratadb import StrataClient, StrataError


class AdminRpcTests(unittest.TestCase):
    def test_all_schema_consumer_and_advice_admin_rpcs(self) -> None:
        seen: list[tuple[str, dict[str, object]]] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                seen.append((self.path, body))
                raw = json.dumps({"ok": True}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            client = StrataClient(
                f"http://127.0.0.1:{port}",
                namespace="retail",
                keyspace="products",
                max_retries=0,
            )
            client.create_keyspace({"keyspace": "products", "key_levels": [{"name": "sku", "level_type": "string"}]})
            client.apply_schema({"keyspaces": []})
            client.list_keyspaces()
            client.drop_keyspace(grace_period_seconds=60)
            client.undrop_keyspace()
            client.list_consumers()
            client.drop_consumer("cg-1", force=True)
            client.get_index_advice()

            self.assertEqual(
                [p for p, _ in seen],
                [
                    "/strata.v1.StrataAdmin/CreateKeyspace",
                    "/strata.v1.StrataAdmin/ApplySchema",
                    "/strata.v1.StrataAdmin/ListKeyspaces",
                    "/strata.v1.StrataAdmin/DropKeyspace",
                    "/strata.v1.StrataAdmin/UndropKeyspace",
                    "/strata.v1.StrataAdmin/ListConsumers",
                    "/strata.v1.StrataAdmin/DropConsumer",
                    "/strata.v1.StrataAdmin/GetIndexAdvice",
                ],
            )
            self.assertEqual(seen[0][1]["if_not_exists"], True)
            self.assertEqual(seen[1][1]["namespace"], "retail")
            self.assertEqual(seen[3][1]["grace_period_seconds"], 60)
            self.assertEqual(seen[6][1]["consumer_group"], "cg-1")
            self.assertEqual(seen[6][1]["force"], True)

            client.set_upgrade_gate(True, "rollout", target_version="1.0.0-rc.1")
            client.get_upgrade_gate()
            client.keyspace("products").delete_range(start_key=["a"], end_key=["z"], max_deletes=50)
            self.assertEqual(
                [p for p, _ in seen[-3:]],
                [
                    "/strata.v1.StrataAdmin/SetUpgradeGate",
                    "/strata.v1.StrataAdmin/GetUpgradeGate",
                    "/strata.v1.StrataData/DeleteRange",
                ],
            )
        finally:
            server.shutdown()
            server.server_close()

    def test_archived_durability_and_global_local_index_scan(self) -> None:
        seen_scans: list[dict[str, object]] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if self.path.endswith("/Put"):
                    ok = body.get("idempotency_key") == "confirmed"
                    resp: dict[str, object] = {"version": {"epoch": 1, "position": 1}, "achieved_durability": 2 if ok else 1}
                elif self.path.endswith("/DescribeKeyspace"):
                    resp = {
                        "routing_version": 1,
                        "schema_version": 2,
                        "spec": {"indexes": [{"name": "g_idx", "scope": 2, "state": 2}, {"name": "l_idx", "scope": 1, "state": 2}]},
                    }
                elif self.path.endswith("/Scan"):
                    seen_scans.append(body)
                    if body.get("keyspace", {}).get("keyspace") == "products.index.g_idx":
                        resp = {
                            "documents": [
                                {"key": ["cp"], "encoded_key": "00000001fe1000", "json": {"sourceKey": ["skip"]}, "version": {"epoch": 1, "position": 1}},
                                {"key": ["x", "1"], "encoded_key": "010201", "json": {"sourceKey": ["dead"], "dead": True, "sourceEpoch": 1, "sourcePosition": 5}, "version": {"epoch": 1, "position": 2}},
                                {"key": ["x", "2"], "encoded_key": "010202", "json": {"source_key_hex": "0262616400", "sourceEpoch": 9, "sourcePosition": 5}, "version": {"epoch": 1, "position": 3}},
                                {"key": ["x", "3"], "encoded_key": "010203", "json": {"source_key_hex": "02676f6f6400", "sourceEpoch": 2, "sourcePosition": 7}, "version": {"epoch": 1, "position": 4}},
                            ]
                        }
                    else:
                        resp = {"documents": [{"key": ["loc"], "json": {"name": "Local"}, "version": {"epoch": 1, "position": 1}}]}
                elif self.path.endswith("/GetMany"):
                    resp = {
                        "items": [
                            {"request_index": 0, "document": {"key": ["bad_ep"], "json": {"name": "Bad"}, "version": {"epoch": 2, "position": 5}}},
                            {"request_index": 1, "document": {"key": ["good"], "json": {"name": "Good"}, "version": {"epoch": 2, "position": 7}}},
                        ]
                    }
                else:
                    resp = {"ok": True}
                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = StrataClient(f"http://127.0.0.1:{server.server_address[1]}", namespace="retail", keyspace="products", max_retries=0)
            ks = client.keyspace("products")
            with self.assertRaises(StrataError) as ctx:
                ks.put(["k"], {"name": "x"}, durability="archived", idempotency_key="legacy")
            self.assertEqual(ctx.exception.reason, "ARCHIVE_DURABILITY_UNCONFIRMED")
            self.assertTrue(ctx.exception.outcome_unknown)

            ks.put(["k"], {"name": "x"}, durability="archived", idempotency_key="confirmed")
            g_docs = ks.index_scan("g_idx", "*")
            self.assertEqual(len(g_docs), 1)
            self.assertEqual(g_docs[0].value["name"], "Good")

            l_docs = ks.index_scan("l_idx", "*")
            self.assertEqual(len(l_docs), 1)
            self.assertEqual(seen_scans[1].get("index_hint"), "l_idx")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
