"""Security regression tests for Python SDK redirect, scheme, and TLS downgrade guards."""

from __future__ import annotations

import http.server
import threading
import unittest

from stratadb import AccessToken, FieldEncryptor, StrataClient, StrataError
from stratadb.routing import RoutingState


class _RedirectHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        if length > 0:
            self.rfile.read(length)
        self.send_response(307)
        self.send_header("Location", "http://127.0.0.1:9/stolen")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass


class SecurityRedirectPolicyTests(unittest.TestCase):
    def test_rejects_file_and_userinfo_seed_urls(self) -> None:
        for bad in ("file:///etc/passwd", "ftp://db.local:8080", "http://user:pass@127.0.0.1:8080", "http://127.0.0.1:8080/?q=1"):
            with self.assertRaises(StrataError):
                StrataClient(bad)

    def test_routing_blocks_cross_host_and_tls_downgrade_redirects(self) -> None:
        rs = RoutingState("https://db.internal:8080")
        self.assertEqual(rs.validate_route_endpoint("https://db.internal:8081"), "https://db.internal:8081")
        self.assertIsNone(rs.validate_route_endpoint("http://db.internal:8081"))
        self.assertIsNone(rs.validate_route_endpoint("https://evil.example:8080"))
        self.assertIsNone(rs.validate_route_endpoint("https://169.254.169.254"))
        self.assertIsNone(rs.validate_route_endpoint("https://user@db.internal:8080"))

    def test_does_not_follow_http_3xx_redirects(self) -> None:
        srv = http.server.HTTPServer(("127.0.0.1", 0), _RedirectHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with StrataClient(f"http://127.0.0.1:{port}", bearer_token="secret-tok", max_retries=0) as cli:
                with self.assertRaises(StrataError):
                    cli.health()
        finally:
            srv.shutdown()
            srv.server_close()

    def test_access_token_and_field_encryptor_redact_secrets_in_repr(self) -> None:
        tok = AccessToken("secret-jwt-value-xyz", 9999999999.0)
        self.assertNotIn("secret-jwt-value-xyz", repr(tok))
        enc = FieldEncryptor("k1", b"K" * 32)
        self.assertNotIn("KKKK", repr(enc))
        env = enc.encrypt_value({"ssn": "123-45-6789"}, "tenant-1")
        self.assertEqual(enc.decrypt_value(env, "tenant-1"), {"ssn": "123-45-6789"})


if __name__ == "__main__":
    unittest.main()
