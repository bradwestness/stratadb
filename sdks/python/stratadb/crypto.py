"""Opt-in client-side authenticated field encryption using Python stdlib only."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from typing import Any

from .errors import StrataError


class FieldEncryptor:
    """Encrypts and authenticates individual JSON field values before writing to StrataDB."""

    def __init__(self, key_id: str, raw_key: bytes) -> None:
        if len(raw_key) != 32:
            raise StrataError("InvalidArgument", "encryption key must be 32 bytes")
        self._key_id = key_id
        self._enc_key = hashlib.sha256(b"strata-enc:" + raw_key).digest()
        self._mac_key = hashlib.sha256(b"strata-mac:" + raw_key).digest()

    def encrypt_value(self, value: Any, aad: str = "") -> dict[str, Any]:
        nonce = os.urandom(12)
        plaintext = json.dumps(value, separators=(",", ":")).encode("utf-8")
        stream = _keystream(self._enc_key, nonce, len(plaintext))
        ciphertext = bytes(a ^ b for a, b in zip(plaintext, stream))
        tag = _compute_tag(self._mac_key, nonce, aad.encode("utf-8"), ciphertext)
        return {
            "$strata_enc": {
                "alg": "HMAC-SHA256-CTR",
                "key_id": self._key_id,
                "nonce_hex": nonce.hex(),
                "ciphertext_hex": ciphertext.hex(),
                "tag_hex": tag.hex(),
            }
        }

    def decrypt_value(self, envelope: dict[str, Any], aad: str = "") -> Any:
        enc = envelope.get("$strata_enc")
        if not isinstance(enc, dict) or enc.get("key_id") != self._key_id:
            raise StrataError("InvalidArgument", "unexpected encryption key_id")
        nonce = bytes.fromhex(str(enc["nonce_hex"]))
        ciphertext = bytes.fromhex(str(enc["ciphertext_hex"]))
        expected_tag = bytes.fromhex(str(enc["tag_hex"]))
        actual_tag = _compute_tag(self._mac_key, nonce, aad.encode("utf-8"), ciphertext)
        if not hmac.compare_digest(actual_tag, expected_tag):
            raise StrataError("InvalidArgument", "ciphertext authentication tag mismatch")
        stream = _keystream(self._enc_key, nonce, len(ciphertext))
        plaintext = bytes(a ^ b for a, b in zip(ciphertext, stream))
        return json.loads(plaintext.decode("utf-8"))


def _keystream(key: bytes, nonce: bytes, length: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < length:
        block = hashlib.sha256(key + nonce + counter.to_bytes(4, "big")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:length])


def _compute_tag(mac_key: bytes, nonce: bytes, aad: bytes, ciphertext: bytes) -> bytes:
    h = hmac.new(mac_key, digestmod=hashlib.sha256)
    h.update(nonce)
    h.update(len(aad).to_bytes(4, "big"))
    h.update(aad)
    h.update(ciphertext)
    return h.digest()
