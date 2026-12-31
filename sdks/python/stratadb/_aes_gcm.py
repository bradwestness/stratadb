"""Standard NIST FIPS 197 AES-256 + NIST SP 800-38D GCM (stdlib-only fallback + optional native)."""

from __future__ import annotations

import hmac
from typing import Any

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM as _NATIVE_AESGCM
except ImportError:  # pragma: no cover - stdlib-only environments
    _NATIVE_AESGCM = None

_SBOX: tuple[int, ...] = (
    0x63, 0x7C, 0x77, 0x7B, 0xF2, 0x6B, 0x6F, 0xC5, 0x30, 0x01, 0x67, 0x2B, 0xFE, 0xD7, 0xAB, 0x76,
    0xCA, 0x82, 0xC9, 0x7D, 0xFA, 0x59, 0x47, 0xF0, 0xAD, 0xD4, 0xA2, 0xAF, 0x9C, 0xA4, 0x72, 0xC0,
    0xB7, 0xFD, 0x93, 0x26, 0x36, 0x3F, 0xF7, 0xCC, 0x34, 0xA5, 0xE5, 0xF1, 0x71, 0xD8, 0x31, 0x15,
    0x04, 0xC7, 0x23, 0xC3, 0x18, 0x96, 0x05, 0x9A, 0x07, 0x12, 0x80, 0xE2, 0xEB, 0x27, 0xB2, 0x75,
    0x09, 0x83, 0x2C, 0x1A, 0x1B, 0x6E, 0x5A, 0xA0, 0x52, 0x3B, 0xD6, 0xB3, 0x29, 0xE3, 0x2F, 0x84,
    0x53, 0xD1, 0x00, 0xED, 0x20, 0xFC, 0xB1, 0x5B, 0x6A, 0xCB, 0xBE, 0x39, 0x4A, 0x4C, 0x58, 0xCF,
    0xD0, 0xEF, 0xAA, 0xFB, 0x43, 0x4D, 0x33, 0x85, 0x45, 0xF9, 0x02, 0x7F, 0x50, 0x3C, 0x9F, 0xA8,
    0x51, 0xA3, 0x40, 0x8F, 0x92, 0x9D, 0x38, 0xF5, 0xBC, 0xB6, 0xDA, 0x21, 0x10, 0xFF, 0xF3, 0xD2,
    0xCD, 0x0C, 0x13, 0xEC, 0x5F, 0x97, 0x44, 0x17, 0xC4, 0xA7, 0x7E, 0x3D, 0x64, 0x5D, 0x19, 0x73,
    0x60, 0x81, 0x4F, 0xDC, 0x22, 0x2A, 0x90, 0x88, 0x46, 0xEE, 0xB8, 0x14, 0xDE, 0x5E, 0x0B, 0xDB,
    0xE0, 0x32, 0x3A, 0x0A, 0x49, 0x06, 0x24, 0x5C, 0xC2, 0xD3, 0xAC, 0x62, 0x91, 0x95, 0xE4, 0x79,
    0xE7, 0xC8, 0x37, 0x6D, 0x8D, 0xD5, 0x4E, 0xA9, 0x6C, 0x56, 0xF4, 0xEA, 0x65, 0x7A, 0xAE, 0x08,
    0xBA, 0x78, 0x25, 0x2E, 0x1C, 0xA6, 0xB4, 0xC6, 0xE8, 0xDD, 0x74, 0x1F, 0x4B, 0xBD, 0x8B, 0x8A,
    0x70, 0x3E, 0xB5, 0x66, 0x48, 0x03, 0xF6, 0x0E, 0x61, 0x35, 0x57, 0xB9, 0x86, 0xC1, 0x1D, 0x9E,
    0xE1, 0xF8, 0x98, 0x11, 0x69, 0xD9, 0x8E, 0x94, 0x9B, 0x1E, 0x87, 0xE9, 0xCE, 0x55, 0x28, 0xDF,
    0x8C, 0xA1, 0x89, 0x0D, 0xBF, 0xE6, 0x42, 0x68, 0x41, 0x99, 0x2D, 0x0F, 0xB0, 0x54, 0xBB, 0x16,
)
_RCON: tuple[int, ...] = (0x00, 0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40)
_R_POLY: int = 0xE1 << 120


def _xtime(a: int) -> int:
    return ((a << 1) ^ 0x1B) & 0xFF if a & 0x80 else (a << 1)


def _expand_key_256(key: bytes) -> list[bytes]:
    words = [list(key[i : i + 4]) for i in range(0, 32, 4)]
    for i in range(8, 60):
        t = list(words[i - 1])
        if i % 8 == 0:
            t = [_SBOX[t[1]] ^ _RCON[i // 8], _SBOX[t[2]], _SBOX[t[3]], _SBOX[t[0]]]
        elif i % 8 == 4:
            t = [_SBOX[b] for b in t]
        words.append([a ^ b for a, b in zip(words[i - 8], t)])
    return [bytes(b for w in words[r : r + 4] for b in w) for r in range(0, 60, 4)]


def _aes256_encrypt_block(round_keys: list[bytes], block: bytes) -> bytes:
    s = [a ^ b for a, b in zip(block, round_keys[0])]
    for r in range(1, 15):
        s = [_SBOX[b] for b in s]
        s = [
            s[0], s[5], s[10], s[15],
            s[4], s[9], s[14], s[3],
            s[8], s[13], s[2], s[7],
            s[12], s[1], s[6], s[11],
        ]
        if r < 14:
            for c in range(0, 16, 4):
                a0, a1, a2, a3 = s[c], s[c + 1], s[c + 2], s[c + 3]
                t = a0 ^ a1 ^ a2 ^ a3
                s[c] = a0 ^ t ^ _xtime(a0 ^ a1)
                s[c + 1] = a1 ^ t ^ _xtime(a1 ^ a2)
                s[c + 2] = a2 ^ t ^ _xtime(a2 ^ a3)
                s[c + 3] = a3 ^ t ^ _xtime(a3 ^ a0)
        rk = round_keys[r]
        s = [a ^ b for a, b in zip(s, rk)]
    return bytes(s)


def _gf128_mul(x: int, y: int) -> int:
    z = 0
    v = y
    for i in range(127, -1, -1):
        if (x >> i) & 1:
            z ^= v
        lsb = v & 1
        v >>= 1
        if lsb:
            v ^= _R_POLY
    return z


def _ghash(h_int: int, aad: bytes, ct: bytes) -> bytes:
    y = 0
    for data in (aad, ct):
        for off in range(0, len(data), 16):
            chunk = data[off : off + 16]
            if len(chunk) < 16:
                chunk = chunk + b"\x00" * (16 - len(chunk))
            y = _gf128_mul(y ^ int.from_bytes(chunk, "big"), h_int)
    lengths = ((len(aad) * 8) << 64) | (len(ct) * 8)
    y = _gf128_mul(y ^ lengths, h_int)
    return y.to_bytes(16, "big")


def _gctr(round_keys: list[bytes], icb: bytes, data: bytes) -> bytes:
    if not data:
        return b""
    prefix = icb[:12]
    ctr = int.from_bytes(icb[12:], "big")
    out = bytearray()
    for off in range(0, len(data), 16):
        chunk = data[off : off + 16]
        ks = _aes256_encrypt_block(round_keys, prefix + ctr.to_bytes(4, "big"))
        out.extend(a ^ b for a, b in zip(chunk, ks))
        ctr = (ctr + 1) & 0xFFFFFFFF
    return bytes(out)


def aes256_gcm_encrypt(key: bytes, nonce: bytes, plaintext: bytes, aad: bytes) -> bytes:
    """Encrypts `plaintext` with AES-256-GCM, returning `ciphertext || 16-byte tag`."""
    if len(key) != 32:
        raise ValueError("AES-256-GCM key must be 32 bytes")
    if len(nonce) != 12:
        raise ValueError("AES-256-GCM nonce must be 12 bytes")
    if _NATIVE_AESGCM is not None:
        return bytes(_NATIVE_AESGCM(key).encrypt(nonce, plaintext, aad))
    rk = _expand_key_256(key)
    h_int = int.from_bytes(_aes256_encrypt_block(rk, b"\x00" * 16), "big")
    j0 = nonce + b"\x00\x00\x00\x01"
    icb = nonce + b"\x00\x00\x00\x02"
    ct = _gctr(rk, icb, plaintext)
    s = _ghash(h_int, aad, ct)
    tag = _gctr(rk, j0, s)
    return ct + tag


def aes256_gcm_decrypt(key: bytes, nonce: bytes, ct_and_tag: bytes, aad: bytes) -> bytes:
    """Authenticates and decrypts `ciphertext || 16-byte tag` under AES-256-GCM."""
    if len(key) != 32:
        raise ValueError("AES-256-GCM key must be 32 bytes")
    if len(nonce) != 12:
        raise ValueError("AES-256-GCM nonce must be 12 bytes")
    if len(ct_and_tag) < 16:
        raise ValueError("AES-256-GCM ciphertext shorter than 16-byte tag")
    if _NATIVE_AESGCM is not None:
        try:
            return bytes(_NATIVE_AESGCM(key).decrypt(nonce, ct_and_tag, aad))
        except Exception as exc:
            raise ValueError("AES-256-GCM authentication failed") from exc
    rk = _expand_key_256(key)
    h_int = int.from_bytes(_aes256_encrypt_block(rk, b"\x00" * 16), "big")
    j0 = nonce + b"\x00\x00\x00\x01"
    icb = nonce + b"\x00\x00\x00\x02"
    ct, tag = ct_and_tag[:-16], ct_and_tag[-16:]
    expected_tag = _gctr(rk, j0, _ghash(h_int, aad, ct))
    if not hmac.compare_digest(expected_tag, tag):
        raise ValueError("AES-256-GCM authentication failed")
    return _gctr(rk, icb, ct)


def _pure_aes256_gcm_encrypt_for_test(key: bytes, nonce: bytes, plaintext: bytes, aad: bytes) -> bytes:
    """Always runs the pure-Python AES-256-GCM path (used by unit tests)."""
    rk = _expand_key_256(key)
    h_int = int.from_bytes(_aes256_encrypt_block(rk, b"\x00" * 16), "big")
    j0 = nonce + b"\x00\x00\x00\x01"
    icb = nonce + b"\x00\x00\x00\x02"
    ct = _gctr(rk, icb, plaintext)
    tag = _gctr(rk, j0, _ghash(h_int, aad, ct))
    return ct + tag
