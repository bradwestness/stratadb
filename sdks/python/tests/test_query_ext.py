from __future__ import annotations

import http.server
import json
import threading
import unittest

from stratadb import StrataClient


class QueryExtTests(unittest.TestCase):
    def test_get_as_of_history_aggregate_and_watch_batch(self) -> None:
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
            client.query.get_as_of(["electronics", "sku-1"], 123456)
            client.query.history(
                ["electronics", "sku-1"],
                since_micros=10,
                as_of_micros=200,
                limit=25,
                reverse=True,
            )
            client.query.aggregate(
                ["electronics", "*"],
                [{"alias": "n", "op": "COUNT"}],
                group_by=["doc.brand"],
                filter_cel="doc.stock > 0",
                include_metrics=True,
            )
            client.query.watch_batch(
                ["electronics", "*"],
                filter_cel="doc.stock <= 5",
                include_initial=True,
                partition_id="p0",
                max_items=20,
                wait_ms=50,
            )

            self.assertEqual(
                [p for p, _ in seen],
                [
                    "/strata.v1.StrataData/Get",
                    "/strata.v1.StrataData/History",
                    "/strata.v1.StrataData/Aggregate",
                    "/strata.v1.StrataFeed/Watch",
                ],
            )
            self.assertEqual(seen[0][1]["as_of_micros"], 123456)
            self.assertEqual(seen[1][1]["reverse"], True)
            self.assertEqual(seen[2][1]["filter_cel"], "doc.stock > 0")
            self.assertEqual(seen[3][1]["include_initial"], True)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
