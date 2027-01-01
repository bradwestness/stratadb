"""Pure cursor, state normalization, and record-formatting helpers for StrataDB Python ELT."""

from __future__ import annotations

import copy
import json
from typing import Any

MAX_SNAPSHOT_BATCH_SIZE = 1000
_DELETE_REASON_MAP = {
    0: "",
    1: "explicit",
    2: "expired",
    3: "evicted",
    "DELETE_REASON_UNSPECIFIED": "",
    "DELETE_REASON_EXPLICIT": "explicit",
    "DELETE_REASON_EXPIRED": "expired",
    "DELETE_REASON_EVICTED": "evicted",
}


def to_int(val: Any) -> int:
    if isinstance(val, bool) or val is None:
        return 0
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val)
    if isinstance(val, str) and val.strip():
        try:
            return int(val.strip())
        except ValueError:
            return 0
    return 0


def cursor_is_after(a: dict[str, int] | None, b: dict[str, int] | None) -> bool:
    """Lexicographical (epoch, position) comparison."""
    if not a or to_int(a.get("position")) <= 0:
        return False
    if not b or to_int(b.get("position")) <= 0:
        return True
    ae, ap = to_int(a.get("epoch")), to_int(a.get("position"))
    be, bp = to_int(b.get("epoch")), to_int(b.get("position"))
    return (ae, ap) > (be, bp)


def normalize_cursor(epoch: Any, position: Any) -> dict[str, int] | None:
    pos = to_int(position)
    if pos <= 0:
        return None
    ep = to_int(epoch)
    return {"epoch": 1 if ep <= 0 else ep, "position": pos}


def decode_delete_reason(raw: Any) -> str:
    if raw is None or isinstance(raw, bool):
        return ""
    if isinstance(raw, int):
        return _DELETE_REASON_MAP.get(raw, str(raw) if raw > 0 else "")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return ""
        if stripped.isdigit():
            return decode_delete_reason(int(stripped))
        mapped = _DELETE_REASON_MAP.get(stripped.upper())
        return mapped if mapped is not None else stripped
    return ""


def parse_checkpoints(val: dict[str, Any] | None) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    if not isinstance(val, dict):
        return out
    for raw in val.get("cursors") or ():
        if not isinstance(raw, dict):
            continue
        pid = str(raw.get("partition_id") or "")
        cur = normalize_cursor(raw.get("epoch"), raw.get("position"))
        if pid and cur and cursor_is_after(cur, out.get(pid)):
            out[pid] = cur
    return out


def parse_safe_cursors(val: dict[str, Any] | None) -> tuple[dict[str, dict[str, int]], bool]:
    """Returns (cursors_by_partition, explicit_present). Honors explicit empty `safe_cursors: []`."""
    if not isinstance(val, dict) or "safe_cursors" not in val or val["safe_cursors"] is None:
        return {}, False
    out: dict[str, dict[str, int]] = {}
    raw_list = val.get("safe_cursors")
    if isinstance(raw_list, list):
        for raw in raw_list:
            if not isinstance(raw, dict):
                continue
            pid = str(raw.get("partition_id") or "")
            cur = normalize_cursor(raw.get("epoch"), raw.get("position"))
            if pid and cur and cursor_is_after(cur, out.get(pid)):
                out[pid] = cur
    return out, True


def parse_snapshot_pos(val: dict[str, Any]) -> dict[str, int] | None:
    sp = val.get("snapshot_position")
    if not isinstance(sp, dict):
        return None
    return normalize_cursor(sp.get("epoch"), sp.get("position"))


def normalize_state(state: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(state, dict):
        return {"partitions": {}}
    out = copy.deepcopy(state)
    raw_parts = out.get("partitions")
    if not isinstance(raw_parts, dict):
        out["partitions"] = {}
    else:
        out["partitions"] = {
            str(pid): ps for pid, ps in raw_parts.items() if str(pid) and isinstance(ps, dict)
        }
    return out


def durable_state_cursors(state: dict[str, Any] | None) -> dict[str, dict[str, int]]:
    """Extracts confirmed durable partition cursors (`snapshot_done=True` with valid cursor)."""
    normalized = normalize_state(state)
    out: dict[str, dict[str, int]] = {}
    for pid, pstate in normalized["partitions"].items():
        if pstate.get("snapshot_done") is not True:
            continue
        cur = pstate.get("cursor")
        if not isinstance(cur, dict):
            continue
        norm = normalize_cursor(cur.get("epoch"), cur.get("position"))
        if norm is not None:
            out[pid] = norm
    return out


def format_snapshot_doc(
    *,
    namespace: str,
    keyspace: str,
    emit_envelope: bool,
    pid: str,
    doc: dict[str, Any],
) -> dict[str, Any]:
    key_arr = doc.get("key") if isinstance(doc.get("key"), list) else []
    ver = doc.get("version") if isinstance(doc.get("version"), dict) else {}
    pos = to_int(ver.get("position"))
    ep = (normalize_cursor(ver.get("epoch"), pos) or {"epoch": 0})["epoch"]
    updated_at = to_int(doc.get("updated_at_micros"))
    return build_output_record(
        namespace=namespace,
        keyspace=keyspace,
        emit_envelope=emit_envelope,
        op="snapshot",
        pid=pid,
        key_arr=key_arr,
        after=doc.get("json"),
        before=None,
        epoch=ep,
        position=pos,
        committed_at_micros=updated_at,
        delete_reason="",
    )


def format_change_item(
    *,
    namespace: str,
    keyspace: str,
    emit_envelope: bool,
    include_deletes: bool,
    pid: str,
    item: dict[str, Any],
) -> dict[str, Any] | None:
    kind = str(item.get("kind") or "upsert")
    if kind == "delete" and not include_deletes:
        return None
    key_arr = item.get("key") if isinstance(item.get("key"), list) else []
    cur = item.get("cursor") if isinstance(item.get("cursor"), dict) else {}
    pos = to_int(cur.get("position"))
    ep = (normalize_cursor(cur.get("epoch"), pos) or {"epoch": 0})["epoch"]
    payload = item.get("payload") if isinstance(item.get("payload"), dict) else {}
    committed_at = to_int(item.get("committed_at_micros"))
    reason = decode_delete_reason(payload.get("reason"))
    return build_output_record(
        namespace=namespace,
        keyspace=keyspace,
        emit_envelope=emit_envelope,
        op=kind,
        pid=pid,
        key_arr=key_arr,
        after=payload.get("new_json"),
        before=payload.get("old_json"),
        epoch=ep,
        position=pos,
        committed_at_micros=committed_at,
        delete_reason=reason,
    )


def build_output_record(
    *,
    namespace: str,
    keyspace: str,
    emit_envelope: bool,
    op: str,
    pid: str,
    key_arr: list[Any],
    after: Any,
    before: Any,
    epoch: int,
    position: int,
    committed_at_micros: int,
    delete_reason: str,
) -> dict[str, Any]:
    key_str = json.dumps(key_arr, separators=(",", ":"))
    if emit_envelope:
        return {
            "_strata_key": key_str,
            "op": op,
            "namespace": namespace,
            "keyspace": keyspace,
            "partition_id": pid,
            "key": key_arr,
            "after": after,
            "before": before,
            "epoch": epoch,
            "position": position,
            "committed_at_micros": committed_at_micros,
            "delete_reason": delete_reason,
        }
    rec: dict[str, Any] = (
        dict(after) if isinstance(after, dict) else ({"value": after} if after is not None else {})
    )
    rec["_strata_key"] = key_str
    rec["_strata_key_tuple"] = key_arr
    rec["_strata_op"] = op
    rec["_strata_deleted"] = op == "delete"
    rec["_strata_partition_id"] = pid
    rec["_strata_epoch"] = epoch
    rec["_strata_position"] = position
    rec["_strata_committed_at_micros"] = committed_at_micros
    if delete_reason:
        rec["_strata_delete_reason"] = delete_reason
    return rec


def rotate_partitions(partitions: list[str], resume_pid: Any) -> list[str]:
    if isinstance(resume_pid, str) and resume_pid in partitions:
        idx = partitions.index(resume_pid)
        return partitions[idx:] + partitions[:idx]
    return list(partitions)


def apply_sealed_items(
    current_pid: str,
    sealed_items: list[dict[str, Any]],
    sealed_routing: dict[str, list[str]],
    working_state: dict[str, Any],
    discovered_children: list[str],
) -> tuple[bool, bool]:
    if not sealed_items:
        return False, False
    part_states: dict[str, dict[str, Any]] = working_state["partitions"]
    sealed_self = False
    changed = False
    for item in sealed_items:
        spid = str(item.get("partition_id") or current_pid)
        if spid == current_pid:
            sealed_self = True
        raw_children = [str(c) for c in (item.get("child_partition_ids") or ()) if str(c)]
        for rc in sealed_routing.get(spid, ()):
            if rc not in raw_children:
                raw_children.append(rc)
        for child_id in raw_children:
            if child_id not in part_states:
                part_states[child_id] = {"snapshot_done": True}
                changed = True
            if child_id not in discovered_children:
                discovered_children.append(child_id)
        if part_states.pop(spid, None) is not None:
            changed = True
        if working_state.get("next_partition_id") == spid:
            working_state.pop("next_partition_id", None)
            changed = True
    return sealed_self, changed
