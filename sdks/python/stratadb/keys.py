"""Order-preserving binary key tuple encoder (`specs/formats.md` §2.2, `KY-01`..`KY-06`)."""

from __future__ import annotations

import math
import os
import struct
import time
import uuid
from typing import Any, Sequence

from .errors import StrataError

TAG_NULL = 0x00
TAG_BYTES = 0x01
TAG_STRING = 0x02
TAG_INT_ZERO = 0x14
TAG_UINT64 = 0x1D
TAG_FLOAT64 = 0x21
TAG_FALSE = 0x26
TAG_TRUE = 0x27
TAG_UUID = 0x30
MAX_ENCODED_KEY_BYTES = 1024

MAX_I64 = (1 << 63) - 1
MIN_I64 = -(1 << 63)
MAX_U64 = (1 << 64) - 1


def encode_key_tuple(elements: Sequence[dict[str, Any]]) -> bytes:
    out = bytearray()
    for elem in elements:
        _encode_element(out, elem)
        if len(out) > MAX_ENCODED_KEY_BYTES:
            raise StrataError(
                "LimitExceeded",
                f"encoded key length {len(out)} exceeds {MAX_ENCODED_KEY_BYTES}",
            )
    return bytes(out)


def exclusive_prefix_end(prefix: Sequence[dict[str, Any]]) -> bytes:
    return encode_key_tuple(prefix) + b"\xff"


def _encode_element(out: bytearray, elem: dict[str, Any]) -> None:
    ty = str(elem.get("type", ""))
    if ty == "null":
        out.append(TAG_NULL)
    elif ty == "bool":
        out.append(TAG_TRUE if bool(elem.get("value")) else TAG_FALSE)
    elif ty == "string":
        _encode_escaped(out, TAG_STRING, str(elem["value"]).encode("utf-8"))
    elif ty == "bytes":
        raw = elem["value"]
        data = bytes.fromhex(raw) if isinstance(raw, str) else bytes(raw)
        _encode_escaped(out, TAG_BYTES, data)
    elif ty in ("int64", "timestamp"):
        _encode_fdb_i64(out, int(elem["value"]))
    elif ty == "uint64":
        v = int(elem["value"])
        if v < 0 or v > MAX_U64:
            raise StrataError("InvalidArgument", f"uint64 out of range: {v}")
        if v <= MAX_I64:
            _encode_fdb_i64(out, v)
        else:
            out.append(TAG_UINT64)
            out.extend(v.to_bytes(8, "big"))
    elif ty == "float64":
        raw_f = elem["value"]
        fval = float("nan") if raw_f == "NaN" else float(raw_f)
        _encode_ordered_f64(out, fval)
    elif ty == "uuid":
        parsed = uuid.UUID(str(elem["value"]))
        out.append(TAG_UUID)
        out.extend(parsed.bytes)
    else:
        raise StrataError("InvalidArgument", f"unknown key element type '{ty}'")


def _encode_escaped(out: bytearray, tag: int, raw: bytes) -> None:
    out.append(tag)
    for b in raw:
        if b == 0x00:
            out.extend((0x00, 0xFF))
        else:
            out.append(b)
    out.append(0x00)


def _encode_fdb_i64(out: bytearray, v: int) -> None:
    if v < MIN_I64 or v > MAX_I64:
        raise StrataError("InvalidArgument", f"int64 out of range: {v}")
    if v == 0:
        out.append(TAG_INT_ZERO)
        return
    mag = v if v > 0 else -v
    be = mag.to_bytes(8, "big")
    start = 0
    while start < 7 and be[start] == 0:
        start += 1
    byte_len = 8 - start
    if v > 0:
        out.append(TAG_INT_ZERO + byte_len)
        out.extend(be[start:])
    else:
        out.append(TAG_INT_ZERO - byte_len)
        out.extend((~b) & 0xFF for b in be[start:])


def _encode_ordered_f64(out: bytearray, v: float) -> None:
    if math.isnan(v):
        raise StrataError("InvalidArgument", "NaN is not allowed in key tuples")
    normalized = 0.0 if v == 0.0 else v
    (bits,) = struct.unpack(">Q", struct.pack(">d", normalized))
    sign_bit = 1 << 63
    ordered = (~bits) & MAX_U64 if (bits & sign_bit) != 0 else (bits ^ sign_bit)
    out.append(TAG_FLOAT64)
    out.extend(struct.pack(">Q", ordered))


def generate_uuidv7(now_ms: int | None = None) -> str:
    """Generates a chronological RFC 9562 UUIDv7 string for automatic write idempotency."""
    ts_ms = int(time.time() * 1000) if now_ms is None else max(0, int(now_ms))
    buf = bytearray(os.urandom(16))
    buf[0:6] = ts_ms.to_bytes(6, "big")
    buf[6] = 0x70 | (buf[6] & 0x0F)
    buf[8] = 0x80 | (buf[8] & 0x3F)
    return str(uuid.UUID(bytes=bytes(buf)))
