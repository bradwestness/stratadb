"""Security hardening regression tests for StrataDB Python ELT connectors."""

from __future__ import annotations

import unittest

from stratadb_elt import AirbyteSource, StrataSourceConfig


class PythonEltSecurityTests(unittest.TestCase):
    def test_source_config_redacts_bearer_token_in_repr(self) -> None:
        secret = "eyJhbGciOiJSUzI1NiJ9.super-secret-payload.signature"
        cfg = StrataSourceConfig(endpoint="https://db.internal:8080", bearer_token=secret)
        self.assertNotIn(secret, repr(cfg))

    def test_source_config_rejects_non_http_and_userinfo_endpoints(self) -> None:
        for bad in (
            "file:///etc/passwd",
            "ftp://db.internal:21",
            "http://user:pass@127.0.0.1:8080",
            "https://db.internal:8080/api",
            "https://db.internal:8080?x=1",
        ):
            with self.assertRaises(ValueError, msg=f"expected rejection for {bad}"):
                StrataSourceConfig(endpoint=bad)
        with self.assertRaises(ValueError):
            StrataSourceConfig(
                endpoint="https://db.internal:8080",
                additional_endpoints=["file:///etc/shadow"],
            )

    def test_airbyte_check_rejects_bad_endpoint_and_redacts_token(self) -> None:
        secret = "my-top-secret-bearer-token-999"
        source = AirbyteSource()
        res = source.check(
            {
                "endpoint": f"http://{secret}@127.0.0.1:8080",
                "bearer_token": secret,
            }
        )
        self.assertEqual(res["type"], "CONNECTION_STATUS")
        self.assertEqual(res["connectionStatus"]["status"], "FAILED")
        self.assertNotIn(secret, res["connectionStatus"]["message"])


if __name__ == "__main__":
    unittest.main()
