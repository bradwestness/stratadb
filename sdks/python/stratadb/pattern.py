"""KeyPattern colon parser and canonical FieldNamingPolicy translator (`FN`, `QY-02`)."""

from __future__ import annotations

import uuid
from typing import Any

from .errors import StrataError


def translate_field_name(name: str, policy: str) -> str:
    if policy == "exact":
        return name
    words = _split_identifier_words(name)
    if policy in ("snake_case", "snakeCase"):
        return "_".join(w.lower() for w in words)
    if policy in ("pascal_case", "PascalCase"):
        return "".join(_capitalize(w) for w in words)
    return "".join(
        w.lower() if idx == 0 else _capitalize(w) for idx, w in enumerate(words)
    )


def _split_identifier_words(name: str) -> list[str]:
    words: list[str] = []
    cur: list[str] = []
    for ch in name:
        if ch in ("_", "-"):
            if cur:
                words.append("".join(cur))
                cur.clear()
            continue
        if "A" <= ch <= "Z" and cur:
            words.append("".join(cur))
            cur.clear()
        cur.append(ch)
    if cur:
        words.append("".join(cur))
    return words


def _capitalize(word: str) -> str:
    return "" if not word else word[0].upper() + word[1:].lower()


def parse_key_pattern(raw: str) -> list[dict[str, Any]]:
    if not raw:
        return []
    segments: list[str] = []
    cur: list[str] = []
    idx = 0
    while idx < len(raw):
        ch = raw[idx]
        if ch == "\\":
            if idx + 1 >= len(raw):
                raise StrataError("InvalidArgument", "trailing backslash in key pattern")
            idx += 1
            cur.append(raw[idx])
        elif ch == ":":
            segments.append("".join(cur))
            cur.clear()
        else:
            cur.append(ch)
        idx += 1
    segments.append("".join(cur))

    result: list[dict[str, Any]] = []
    for seg in segments:
        if seg == "*":
            result.append({"kind": "any"})
        elif seg.startswith("0x"):
            try:
                data = bytes.fromhex(seg[2:])
            except ValueError as exc:
                raise StrataError("InvalidArgument", f"invalid hex literal {seg}") from exc
            result.append({"kind": "eq", "type": "bytes", "value": data.hex()})
        else:
            try:
                parsed_uuid = str(uuid.UUID(seg))
                result.append({"kind": "eq", "type": "uuid", "value": parsed_uuid})
            except ValueError:
                result.append({"kind": "eq", "type": "string", "value": seg})
    return result
