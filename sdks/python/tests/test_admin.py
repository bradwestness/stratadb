from __future__ import annotations

import http.server
import json
import threading
import unittest

from stratadb import StrataClient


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
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
