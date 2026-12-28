"""Unit tests for the zero-dependency StrataDB Python SDK."""

from __future__ import annotations

import unittest

from stratadb import (
    ChangeFeedProcessor,
    FeedRecord,
    FieldEncryptor,
    StrataError,
    encode_key_tuple,
    generate_uuidv7,
    parse_key_pattern,
    translate_field_name,
)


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
        enc = FieldEncryptor("kms-1", bytes([9]) * 32)
        env = enc.encrypt_value({"card": "4111"}, aad="acct-1")
        self.assertEqual(enc.decrypt_value(env, aad="acct-1"), {"card": "4111"})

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


if __name__ == "__main__":
    unittest.main()
