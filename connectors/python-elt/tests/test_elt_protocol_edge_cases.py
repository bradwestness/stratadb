"""Protocol correctness & edge-case regression tests for StrataDB Python ELT connectors."""

from __future__ import annotations

import json
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT / "sdks" / "python"))
sys.path.insert(0, str(REPO_ROOT / "connectors" / "python-elt"))

from stratadb_elt import (  # noqa: E402
    AirbyteSource,
    StrataIncrementalReader,
    StrataSourceConfig,
    stratadb_resource,
)


def _start_mock_server(
    handler_fn: Callable[[str, dict[str, Any]], tuple[int, dict[str, Any]]],
) -> ThreadingHTTPServer:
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


class TestEltProtocolEdgeCases(unittest.TestCase):
    def test_checkpoints_default_disabled_and_never_fast_forward_reset_or_mid_snapshot(self) -> None:
        # ELT-PROTO-01: Default commit_checkpoints is False; even when enabled, extraction never
        # commits unconfirmed checkpoints and remote GetCheckpoints never overrides reset or mid-snapshot state.
        self.assertFalse(StrataSourceConfig().commit_checkpoints)
        ab = AirbyteSource()
        self.assertFalse(
            ab.spec()["spec"]["connectionSpecification"]["properties"]["commit_checkpoints"]["default"]
        )

        checkpoints: list[dict[str, Any]] = []
        get_cp_calls = 0
        snapshot_calls: list[dict[str, Any]] = []

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal get_cp_calls
            if path == "/strata.v1.StrataAdmin/EnsureConsumer":
                return 200, {"created": True}
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {"partitions": [{"partition_id": "p0", "sealed": False}]}
            if path == "/strata.v1.StrataFeed/GetCheckpoints":
                get_cp_calls += 1
                # Remote server claims pos=100 from an earlier run.
                return 200, {"cursors": [{"partition_id": "p0", "epoch": 1, "position": 100}]}
            if path == "/strata.v1.StrataFeed/Checkpoint":
                checkpoints.append(body)
                return 200, {"updated": True}
            if path == "/strata.v1.StrataData/Snapshot":
                snapshot_calls.append(body)
                if not body.get("resume_after"):
                    return 200, {
                        "documents": [
                            {"key": ["k1"], "json": {"v": 1}, "version": {"epoch": 1, "position": 10}}
                        ],
                        "snapshot_position": {"epoch": 1, "position": 10},
                        "resume_after": "aa",
                        "done": False,
                    }
                return 200, {
                    "documents": [
                        {"key": ["k2"], "json": {"v": 2}, "version": {"epoch": 1, "position": 11}}
                    ],
                    "snapshot_position": {"epoch": 1, "position": 11},
                    "done": True,
                }
            if path == "/strata.v1.StrataFeed/Subscribe":
                return 200, {"items": []}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            url = f"http://127.0.0.1:{srv.server_port}"
            # 1. Stream reset (empty state `{}`) with commit_checkpoints=True MUST still snapshot all data.
            reset_state: dict[str, Any] = {}
            res = stratadb_resource(
                endpoint=url,
                consumer_group="elt_reset_test",
                commit_checkpoints=True,
                state=reset_state,
            )
            recs = list(res())
            self.assertEqual([r["_strata_key"] for r in recs], ['["k1"]', '["k2"]'])
            self.assertEqual(get_cp_calls, 0)
            self.assertEqual(len(checkpoints), 0)

            # 2. Mid-snapshot state MUST NOT be clobbered by remote checkpoints.
            mid_state: dict[str, Any] = {
                "partitions": {
                    "p0": {
                        "snapshot_done": False,
                        "resume_after": "aa",
                        "snapshot_cut": {"epoch": 1, "position": 10},
                    }
                }
            }
            res_mid = stratadb_resource(
                endpoint=url,
                consumer_group="elt_reset_test",
                commit_checkpoints=True,
                state=mid_state,
            )
            mid_recs = list(res_mid())
            self.assertEqual([r["_strata_key"] for r in mid_recs], ['["k2"]'])
            self.assertEqual(mid_state["partitions"]["p0"]["cursor"], {"epoch": 1, "position": 10})
            self.assertEqual(len(checkpoints), 0)

            # 3. Airbyte read with no prior state (first sync or Airbyte stream reset) MUST NOT fast-forward.
            cfg = {"endpoint": url, "consumer_group": "elt_reset_test", "commit_checkpoints": True}
            catalog = {
                "streams": [
                    {"stream": {"name": "default", "namespace": "default"}, "sync_mode": "incremental"}
                ]
            }
            ab_msgs = list(ab.read(cfg, catalog, state=None))
            ab_keys = [m["record"]["data"]["_strata_key"] for m in ab_msgs if m["type"] == "RECORD"]
            self.assertEqual(ab_keys, ['["k1"]', '["k2"]'])
            self.assertEqual(get_cp_calls, 0)

            # 4. Explicit commit_durable_state skips mid-snapshot partitions and commits durable ones.
            reader = StrataIncrementalReader(
                StrataSourceConfig(endpoint=url, consumer_group="elt_reset_test")
            )
            with reader.cfg.new_client() as client:
                committed = reader.commit_durable_state(
                    client,
                    {
                        "partitions": {
                            "p0": {"snapshot_done": True, "cursor": {"epoch": 1, "position": 10}},
                            "p1": {"snapshot_done": False, "resume_after": "bb"},
                        }
                    },
                )
            self.assertEqual(committed, {"p0": {"epoch": 1, "position": 10}})
            self.assertEqual(len(checkpoints), 1)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_sealed_partition_drains_pre_split_deletes_and_hands_off_to_children(self) -> None:
        # ELT-PROTO-02: Partition splits must drain pre-split deletes/CDC events from sealed parents
        # (including chained splits) before streaming children from_beginning without redundant Snapshot.
        snapshot_pids: list[str] = []
        sub_calls_by_pid: dict[str, int] = {}

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {
                    "partitions": [
                        {
                            "partition_id": "p0",
                            "sealed": True,
                            "child_partition_ids": ["p0_left", "p0_right"],
                        },
                        {
                            "partition_id": "p0_left",
                            "sealed": True,
                            "child_partition_ids": ["p0_ll", "p0_lr"],
                        },
                        {"partition_id": "p0_ll", "sealed": False},
                        {"partition_id": "p0_lr", "sealed": False},
                        {"partition_id": "p0_right", "sealed": False},
                    ]
                }
            if path == "/strata.v1.StrataData/Snapshot":
                snapshot_pids.append(str(body.get("partition_id")))
                return 200, {"documents": [], "done": True}
            if path == "/strata.v1.StrataFeed/Subscribe":
                pid = str(body.get("partition_id"))
                n = sub_calls_by_pid.get(pid, 0) + 1
                sub_calls_by_pid[pid] = n
                if pid == "p0" and n == 1:
                    self.assertEqual(body.get("cursor"), {"partition_id": "p0", "epoch": 1, "position": 10})
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0", "epoch": 1, "position": 11},
                                "key": ["acme", "o1"],
                                "kind": "delete",
                                "payload": {"old_json": {"amount": 10}, "reason": 1},
                            },
                            {
                                "type": "sealed",
                                "partition_id": "p0",
                                "split_at_position": 12,
                                "child_partition_ids": ["p0_left", "p0_right"],
                            },
                        ],
                        "safe_cursors": [{"partition_id": "p0", "epoch": 1, "position": 11}],
                    }
                if pid == "p0_left" and n == 1:
                    # Sealed-only response with no changes (chained split handoff).
                    self.assertTrue(body.get("from_beginning"))
                    return 200, {
                        "items": [
                            {
                                "type": "sealed",
                                "partition_id": "p0_left",
                                "split_at_position": 1,
                                "child_partition_ids": ["p0_ll", "p0_lr"],
                            }
                        ],
                        "safe_cursors": [],
                    }
                if pid == "p0_ll" and n == 1:
                    self.assertTrue(body.get("from_beginning"))
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0_ll", "epoch": 2, "position": 1},
                                "key": ["acme", "o2"],
                                "kind": "upsert",
                                "payload": {"new_json": {"amount": 99}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p0_ll", "epoch": 2, "position": 1}],
                    }
                return 200, {"items": []}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            state: dict[str, Any] = {
                "partitions": {"p0": {"snapshot_done": True, "cursor": {"epoch": 1, "position": 10}}}
            }
            res = stratadb_resource(
                endpoint=f"http://127.0.0.1:{srv.server_port}",
                consumer_group="elt_split_test",
                state=state,
            )
            recs = list(res())
            self.assertEqual(snapshot_pids, [])
            self.assertEqual(len(recs), 2)
            self.assertEqual(recs[0]["_strata_key"], '["acme","o1"]')
            self.assertTrue(recs[0]["_strata_deleted"])
            self.assertEqual(recs[0]["_strata_partition_id"], "p0")
            self.assertEqual(recs[1]["_strata_key"], '["acme","o2"]')
            self.assertEqual(recs[1]["_strata_partition_id"], "p0_ll")

            # Parent partitions pruned; active children tracked with snapshot_done=True.
            self.assertNotIn("p0", state["partitions"])
            self.assertNotIn("p0_left", state["partitions"])
            self.assertEqual(state["partitions"]["p0_ll"]["cursor"], {"epoch": 2, "position": 1})
            self.assertTrue(state["partitions"]["p0_lr"]["snapshot_done"])
            self.assertTrue(state["partitions"]["p0_right"]["snapshot_done"])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_airbyte_emits_state_strictly_before_next_batch_and_before_midstream_error(self) -> None:
        # ELT-PROTO-03: Airbyte STATE messages must be emitted right after the records they cover
        # (never after the next batch's first RECORD) and before a failing subsequent RPC.
        snap_calls = 0

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal snap_calls
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {"partitions": [{"partition_id": "p0", "sealed": False}]}
            if path == "/strata.v1.StrataData/Snapshot":
                snap_calls += 1
                if snap_calls == 1:
                    return 200, {
                        "documents": [
                            {"key": ["k1"], "json": {"n": 1}, "version": {"epoch": 1, "position": 2}},
                            {"key": ["k2"], "json": {"n": 2}, "version": {"epoch": 1, "position": 2}},
                        ],
                        "snapshot_position": {"epoch": 1, "position": 2},
                        "resume_after": "p1",
                        "done": False,
                    }
                if snap_calls == 2:
                    return 200, {
                        "documents": [
                            {"key": ["k3"], "json": {"n": 3}, "version": {"epoch": 1, "position": 2}},
                        ],
                        "snapshot_position": {"epoch": 1, "position": 2},
                        "done": True,
                    }
            if path == "/strata.v1.StrataFeed/Subscribe":
                return 500, {"code": "Internal", "message": "simulated subscribe outage"}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            ab = AirbyteSource()
            cfg = {"endpoint": f"http://127.0.0.1:{srv.server_port}", "max_retries": 0}
            cat = {
                "streams": [
                    {"stream": {"name": "orders", "namespace": "default"}, "sync_mode": "incremental"}
                ]
            }
            emitted: list[dict[str, Any]] = []
            with self.assertRaises(Exception):
                for msg in ab.read(cfg, cat):
                    emitted.append(msg)

            types = [m["type"] for m in emitted]
            # Strictly: REC(k1), REC(k2), STATE(page1), REC(k3), STATE(page2) BEFORE Subscribe fails.
            self.assertEqual(types, ["RECORD", "RECORD", "STATE", "RECORD", "STATE"])
            self.assertEqual(emitted[2]["state"]["stream"]["stream_state"]["partitions"]["p0"]["resume_after"], "p1")
            self.assertTrue(emitted[4]["state"]["stream"]["stream_state"]["partitions"]["p0"]["snapshot_done"])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_subscribe_paginates_across_short_atomic_batches_and_stops_when_pid_not_advanced(self) -> None:
        # ELT-PROTO-04: Subscribe must continue draining even when atomic batch alignment returns
        # fewer than batch_size items, and stop cleanly if safe_cursors only advances another pid.
        sub_calls = 0

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal sub_calls
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {"partitions": [{"partition_id": "p0", "sealed": False}]}
            if path == "/strata.v1.StrataFeed/Subscribe":
                sub_calls += 1
                if sub_calls <= 3:
                    pos = sub_calls + 1
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0", "epoch": 1, "position": pos},
                                "key": [f"k{pos}"],
                                "kind": "upsert",
                                "payload": {"new_json": {"pos": pos}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p0", "epoch": 1, "position": pos}],
                    }
                if sub_calls == 4:
                    # Only advances an unrelated partition -> must not spin infinitely on p0.
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p0", "epoch": 1, "position": 5},
                                "key": ["k5"],
                                "kind": "upsert",
                                "payload": {"new_json": {"pos": 5}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "other_p", "epoch": 1, "position": 9}],
                    }
                return 200, {"items": []}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            state: dict[str, Any] = {
                "partitions": {"p0": {"snapshot_done": True, "cursor": {"epoch": 1, "position": 1}}}
            }
            res = stratadb_resource(
                endpoint=f"http://127.0.0.1:{srv.server_port}",
                batch_size=250,
                state=state,
            )
            recs = list(res())
            self.assertEqual(sub_calls, 4)
            self.assertEqual([r["pos"] for r in recs], [2, 3, 4, 5])
            self.assertEqual(state["partitions"]["p0"]["cursor"], {"epoch": 1, "position": 4})
        finally:
            srv.shutdown()
            srv.server_close()

    def test_max_batches_per_run_rotates_partitions_without_starvation(self) -> None:
        # ELT-PROTO-05: With max_batches_per_run=1 across 3 partitions, round-robin next_partition_id
        # ensures later partitions are snapshotted and subscribed even when p0 is idle or busy.
        p0_seq = 1

        def handle(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            nonlocal p0_seq
            if path == "/strata.v1.StrataAdmin/GetRouting":
                return 200, {
                    "partitions": [
                        {"partition_id": "p0", "sealed": False},
                        {"partition_id": "p1", "sealed": False},
                        {"partition_id": "p2", "sealed": False},
                    ]
                }
            if path == "/strata.v1.StrataData/Snapshot":
                pid = str(body.get("partition_id"))
                return 200, {
                    "documents": [
                        {"key": [pid, "init"], "json": {"pid": pid}, "version": {"epoch": 1, "position": 1}}
                    ],
                    "snapshot_position": {"epoch": 1, "position": 1},
                    "done": True,
                }
            if path == "/strata.v1.StrataFeed/Subscribe":
                pid = str(body.get("partition_id"))
                if pid == "p0":
                    # Idle p0 returning empty items previously burned the 1-batch budget forever.
                    return 200, {"items": []}
                if pid == "p1":
                    # Busy p1 always yielding changes must also rotate rather than starving p2.
                    pos = p0_seq + 1
                    p0_seq += 1
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p1", "epoch": 1, "position": pos},
                                "key": ["p1", f"busy-{pos}"],
                                "kind": "upsert",
                                "payload": {"new_json": {"pid": "p1", "seq": pos}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p1", "epoch": 1, "position": pos}],
                    }
                if pid == "p2":
                    return 200, {
                        "items": [
                            {
                                "type": "change",
                                "cursor": {"partition_id": "p2", "epoch": 1, "position": 2},
                                "key": ["p2", "delta"],
                                "kind": "upsert",
                                "payload": {"new_json": {"pid": "p2", "delta": True}},
                            }
                        ],
                        "safe_cursors": [{"partition_id": "p2", "epoch": 1, "position": 2}],
                    }
                return 200, {"items": []}
            return 404, {}

        srv = _start_mock_server(handle)
        try:
            state: dict[str, Any] = {}
            seen_keys: list[str] = []
            for _ in range(6):
                res = stratadb_resource(
                    endpoint=f"http://127.0.0.1:{srv.server_port}",
                    max_batches_per_run=1,
                    state=state,
                )
                seen_keys.extend(r["_strata_key"] for r in res())

            self.assertIn('["p0","init"]', seen_keys)
            self.assertIn('["p1","init"]', seen_keys)
            self.assertIn('["p2","init"]', seen_keys)
            self.assertIn('["p2","delta"]', seen_keys)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
