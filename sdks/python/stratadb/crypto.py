"""Opt-in client-side AES-256-GCM field encryption (`specs/client-behavior.md`)."""

from __future__ import annotations

import json
import os
import re
from typing import Any

from ._aes_gcm import aes256_gcm_decrypt as _pure_decrypt
from ._aes_gcm import aes256_gcm_encrypt as _pure_encrypt
from .errors import StrataError

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM as _NativeAesGcm
except ImportError:  # pragma: no cover - optional C-accelerated backend
    _NativeAesGcm = None

_CANONICAL_ALG = "AES-256-GCM"
_HEX_RE = re.compile(r"^[0-9a-fA-F]+$")
_MAX_FIELD_PLAINTEXT_BYTES = 2 * 1024 * 1024


def _aes256_gcm_encrypt(key: bytes, nonce: bytes, plaintext: bytes, aad: bytes) -> bytes:
    if len(plaintext) > _MAX_FIELD_PLAINTEXT_BYTES:
        raise ValueError(f"encrypted field payload exceeds {_MAX_FIELD_PLAINTEXT_BYTES} bytes")
    if _NativeAesGcm is not None:
        return _NativeAesGcm(key).encrypt(nonce, plaintext, aad)
    return _pure_encrypt(key, nonce, plaintext, aad)


def _aes256_gcm_decrypt(key: bytes, nonce: bytes, ct_and_tag: bytes, aad: bytes) -> bytes:
    if len(ct_and_tag) > _MAX_FIELD_PLAINTEXT_BYTES + 16:
        raise ValueError(f"encrypted field ciphertext exceeds {_MAX_FIELD_PLAINTEXT_BYTES + 16} bytes")
    if _NativeAesGcm is not None:
        try:
            return _NativeAesGcm(key).decrypt(nonce, ct_and_tag, aad)
        except Exception as exc:  # noqa: BLE001
            raise ValueError("AES-256-GCM authentication failed") from exc
    return _pure_decrypt(key, nonce, ct_and_tag, aad)


class FieldEncryptor:
    """Encrypts and authenticates JSON field values using canonical cross-SDK AES-256-GCM.

    Prefers C-accelerated constant-time `cryptography.hazmat.primitives.ciphers.aead.AESGCM`
    when installed, falling back to the pure-Python stdlib implementation only when unavailable.
    """

    def __init__(self, key_id: str, raw_key: bytes) -> None:
        if len(raw_key) != 32:
            raise StrataError("InvalidArgument", "AES-256-GCM key must be 32 bytes")
        if not key_id:
            raise StrataError("InvalidArgument", "encryption key_id must not be empty")
        self._key_id = key_id
        self._raw_key = bytes(raw_key)

    def __repr__(self) -> str:
        return f"FieldEncryptor(key_id={self._key_id!r}, key='<redacted>')"

    def encrypt_value(self, value: Any, aad: str = "") -> dict[str, Any]:
        nonce = os.urandom(12)
        plaintext = json.dumps(value, separators=(",", ":")).encode("utf-8")
        try:
            ct_and_tag = _aes256_gcm_encrypt(
                self._raw_key, nonce, plaintext, aad.encode("utf-8")
            )
        except ValueError as exc:
            raise StrataError("InvalidArgument", str(exc)) from exc
        return {
            "$strata_enc": {
                "alg": _CANONICAL_ALG,
                "key_id": self._key_id,
                "nonce_hex": nonce.hex(),
                "ciphertext_hex": ct_and_tag.hex(),
            }
        }

    def decrypt_value(self, envelope: dict[str, Any], aad: str = "") -> Any:
        enc = envelope.get("$strata_enc") if isinstance(envelope, dict) else None
        if not isinstance(enc, dict):
            raise StrataError("InvalidArgument", "missing $strata_enc envelope")
        if enc.get("alg") != _CANONICAL_ALG:
            raise StrataError(
                "InvalidArgument", f"unsupported encryption algorithm {enc.get('alg')!r}"
            )
        if enc.get("key_id") != self._key_id:
            raise StrataError("InvalidArgument", "unexpected encryption key_id")
        nonce_hex = enc.get("nonce_hex")
        ct_hex = enc.get("ciphertext_hex")
        if (
            not isinstance(nonce_hex, str)
            or not isinstance(ct_hex, str)
            or not _HEX_RE.fullmatch(nonce_hex)
            or not _HEX_RE.fullmatch(ct_hex)
        ):
            raise StrataError("InvalidArgument", "invalid hex in encrypted field envelope")
        try:
            nonce = bytes.fromhex(nonce_hex)
            ct_and_tag = bytes.fromhex(ct_hex)
            plaintext = _aes256_gcm_decrypt(
                self._raw_key, nonce, ct_and_tag, aad.encode("utf-8")
            )
        except ValueError as exc:
            raise StrataError("InvalidArgument", str(exc)) from exc
        try:
            return json.loads(plaintext.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise StrataError("Deserialization", f"invalid decrypted JSON: {exc}") from exc
