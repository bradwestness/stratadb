"""Unit tests for Python CompetingFeedConsumer."""

from __future__ import annotations

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from stratadb import CompetingFeedConsumer, StrataClient


class _MockConsumeHandler(BaseHTTPRequestHandler):
    seen: list[str] = []
    pulls: int = 0

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        _MockConsumeHandler.seen.append(f"{self.path}:{body.get('partition_id', '')}")
        if self.path == "/strata.v1.StrataAdmin/GetRouting":
            resp = {"routing_version": 1, "partitions": [{"partition_id": "p0"}]}
        elif self.path == "/strata.v1.StrataFeed/ConsumePull":
            _MockConsumeHandler.pulls += 1
            if body.get("partition_id") == "p0":
                resp = {
                    "records": [
                        {"delivery_id": 1, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": {"key": ["ok"]}},
                        {"delivery_id": 2, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": {"key": ["bad"]}},
                    ],
                    "sealed": {"partition_id": "p0", "split_at_position": 2, "child_partition_ids": ["p1"]},
                    "acked_floor": 0,
                    "lag_entries": 2,
                    "in_flight": 2,
                }
            else:
                resp = {
                    "records": [
                        {"delivery_id": 3, "op_index": 0, "attempt": 1, "lease_expires_at_ms": 9000, "change": {"key": ["child"]}},
                    ],
                    "sealed": None,
                    "acked_floor": 0,
                    "lag_entries": 1,
                    "in_flight": 1,
                }
        elif self.path == "/strata.v1.StrataFeed/ConsumeAck":
            resp = {"acked_count": len(body.get("delivery_ids", [])), "acked_floor": 1, "lag_entries": 0}
        elif self.path == "/strata.v1.StrataFeed/ConsumeNack":
            resp = {"outcome": "requeued", "attempts": 1}
        elif self.path == "/strata.v1.StrataFeed/ConsumeExtendLease":
            resp = {"extended_count": len(body.get("delivery_ids", []))}
        elif self.path == "/strata.v1.StrataFeed/ConsumeRelease":
            resp = {"released_count": 1 if body.get("partition_id") == "p1" else 0}
        else:
            self.send_response(404)
            self.end_headers()
            return
        raw = json.dumps(resp).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class CompetingFeedConsumerTest(unittest.TestCase):
    def test_pull_split_ack_nack_extend_and_drain(self) -> None:
        _MockConsumeHandler.seen = []
        _MockConsumeHandler.pulls = 0
        srv = HTTPServer(("127.0.0.1", 0), _MockConsumeHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            client = StrataClient(f"http://127.0.0.1:{srv.server_port}")
            consumer = CompetingFeedConsumer(client, "orders", "pod-1", mode="KEY_STICKY")

            def handle(rec: object) -> None:
                if getattr(rec, "delivery_id") == 2:
                    raise RuntimeError("boom")

            out = consumer.poll_and_process(handle)
            self.assertEqual(out.processed, 1)
            self.assertEqual(out.nacked, 1)

            recs = consumer.pull(4)
            self.assertEqual(len(recs), 1)
            self.assertEqual(recs[0].partition_id, "p1")
            self.assertEqual(consumer.extend_lease("p1", [3]), 1)
            self.assertEqual(consumer.drain(graceful=True), 1)
            self.assertIn("/strata.v1.StrataFeed/ConsumePull:p1", _MockConsumeHandler.seen)
            self.assertIn("/strata.v1.StrataFeed/ConsumeRelease:p1", _MockConsumeHandler.seen)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
