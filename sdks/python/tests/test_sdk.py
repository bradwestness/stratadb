"""Unit tests for the zero-dependency StrataDB Python SDK."""

from __future__ import annotations

import http.server
import json
import threading
import time
import unittest
from dataclasses import dataclass
from typing import Any

from stratadb import (
    AccessToken,
    ChangeFeedProcessor,
    FeedRecord,
    FieldEncryptor,
    PatchOp,
    StrataClient,
    StrataError,
    encode_key_tuple,
    generate_uuidv7,
    parse_key_pattern,
    translate_field_name,
)


@dataclass
class _Product:
    title: str
    price: int


class StrataPythonSdkTest(unittest.TestCase):
    def test_key_tuple_encoding_vectors(self) -> None:
        self.assertEqual(
            encode_key_tuple(
                [{"type": "string", "value": "audio"}, {"type": "int64", "value": 42}]
            ).hex(),
            "02617564696f00152a",
        )
        self.assertEqual(
            encode_key_tuple(
                [
                    {"type": "null"},
                    {"type": "bool", "value": False},
                    {"type": "bool", "value": True},
                ]
            ).hex(),
            "002627",
        )
        self.assertEqual(
            encode_key_tuple([{"type": "bytes", "value": "010002"}]).hex(),
            "010100ff0200",
        )
        self.assertEqual(
            encode_key_tuple(
                [
                    {"type": "int64", "value": -1},
                    {"type": "int64", "value": 0},
                    {"type": "uint64", "value": "18446744073709551615"},
                ]
            ).hex(),
            "13fe141dffffffffffffffff",
        )
        self.assertEqual(
            encode_key_tuple([{"type": "float64", "value": -0.0}]).hex(),
            "218000000000000000",
        )
        with self.assertRaises(StrataError) as ctx:
            encode_key_tuple([{"type": "float64", "value": "NaN"}])
        self.assertEqual(ctx.exception.kind, "InvalidArgument")

    def test_field_naming_pattern_and_uuidv7(self) -> None:
        self.assertEqual(translate_field_name("display_name", "camel_case"), "displayName")
        self.assertEqual(translate_field_name("displayName", "snake_case"), "display_name")
        self.assertEqual(
            translate_field_name("unit_price_cents", "pascal_case"), "UnitPriceCents"
        )
        self.assertEqual(translate_field_name("Raw_Key-1", "exact"), "Raw_Key-1")

        pat = parse_key_pattern("*:audio:my\\:brand:0x0102")
        self.assertEqual(len(pat), 4)
        self.assertEqual(pat[0]["kind"], "any")

        u1 = generate_uuidv7(1735387200000)
        u2 = generate_uuidv7(1735387200500)
        self.assertLess(u1, u2)

    def test_field_encryptor_and_dlq_processor(self) -> None:
        from stratadb._aes_gcm import _pure_aes256_gcm_encrypt_for_test

        # NIST SP 800-38D Test Case 14 (AES-256-GCM, 256-bit key=0, 96-bit iv=0, pt=16 zero bytes)
        nist_ct = _pure_aes256_gcm_encrypt_for_test(
            bytes(32), bytes(12), bytes(16), b""
        )
        self.assertEqual(
            nist_ct.hex(),
            "cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919",
        )

        enc = FieldEncryptor("kms-1", bytes([9]) * 32)
        env = enc.encrypt_value({"card": "4111"}, aad="acct-1")
        self.assertEqual(env["$strata_enc"]["alg"], "AES-256-GCM")
        self.assertNotIn("tag_hex", env["$strata_enc"])
        self.assertEqual(enc.decrypt_value(env, aad="acct-1"), {"card": "4111"})
        with self.assertRaises(StrataError):
            enc.decrypt_value(env, aad="wrong-aad")

        proc = ChangeFeedProcessor("billing", policy="DeadLetter", max_attempts=2)
        fail_second = True

        def handler(rec: FeedRecord) -> None:
            if rec.position == 2 and fail_second:
                raise RuntimeError("transient")

        out = proc.process_batch(
            [
                FeedRecord("p0", 1, ["a"], {"ok": True}),
                FeedRecord("p0", 2, ["b"], {"ok": False}),
            ],
            handler,
        )
        self.assertEqual(out.processed, 1)
        self.assertEqual(len(out.dead_lettered), 1)

        fail_second = False
        replayed = proc.replay_dead_letters(handler)
        self.assertEqual(replayed, 1)
        self.assertEqual(len(proc.pending_dead_letters()), 0)

    def test_typed_dataclass_keyspace_and_token_provider_refresh(self) -> None:
        stored: dict[str, Any] = {}

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                if self.headers.get("Authorization") != "Bearer fresh-py":
                    self._send(401, {"code": "Unauthenticated", "reason": "EXPIRED", "message": "expired"})
                    return
                if self.path == "/strata.v1.StrataData/Put":
                    stored["doc"] = body["json"]
                    self._send(200, {"version": {"epoch": 1, "position": 5}, "deduplicated": False})
                elif self.path == "/strata.v1.StrataData/Get":
                    self._send(
                        200,
                        {
                            "document": {
                                "key": ["audio", "sku-1"],
                                "json": stored["doc"],
                                "version": {"epoch": 1, "position": 5},
                            }
                        },
                    )
                elif self.path == "/strata.v1.StrataData/Patch":
                    stored["doc"] = {"title": "Synth", "price": 349}
                    self._send(
                        200,
                        {
                            "version": {"epoch": 1, "position": 6},
                            "document": {
                                "key": ["audio", "sku-1"],
                                "json": stored["doc"],
                                "version": {"epoch": 1, "position": 6},
                            },
                            "deduplicated": False,
                        },
                    )
                elif self.path == "/strata.v1.StrataData/Scan":
                    self._send(
                        200,
                        {
                            "documents": [
                                {
                                    "key": ["audio", "sku-1"],
                                    "json": stored["doc"],
                                    "version": {"epoch": 1, "position": 6},
                                }
                            ],
                            "filter_errors": 0,
                        },
                    )
                else:
                    self._send(200, {})

            def _send(self, code: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            calls = 0

            def provider(force_refresh: bool) -> AccessToken:
                nonlocal calls
                calls += 1
                tok = "fresh-py" if force_refresh else "stale-py"
                return AccessToken(tok, expires_at=time.time() + 3600)

            with StrataClient(
                f"http://127.0.0.1:{server.server_port}",
                token_provider=provider,
            ) as client:
                products = client.keyspace("products", model=_Product)
                put_res = products.put(["audio", "sku-1"], _Product("Synth", 299), if_not_exists=True)
                self.assertEqual(put_res.attempts, 2)
                self.assertEqual(calls, 2)

                fetched = products.get(["audio", "sku-1"])
                self.assertIsNotNone(fetched)
                assert fetched is not None
                self.assertIsInstance(fetched.value, _Product)
                self.assertEqual(fetched.value.title, "Synth")
                self.assertEqual(calls, 2)

                patched = products.patch(["audio", "sku-1"], [PatchOp.increment("/price", 50)])
                assert patched.document is not None
                self.assertEqual(patched.document.value.price, 349)

                scanned = list(products.scan("audio:*"))
                self.assertEqual(len(scanned), 1)
                self.assertEqual(scanned[0].value.price, 349)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
