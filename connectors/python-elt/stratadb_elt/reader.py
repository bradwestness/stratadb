"""Shared gap-free Snapshot -> Subscribe incremental reader for StrataDB Python ELT."""

from __future__ import annotations

import copy
from typing import Any, Callable, Iterator

from stratadb import StrataClient

from .codec import (
    MAX_SNAPSHOT_BATCH_SIZE,
    apply_sealed_items,
    cursor_is_after,
    decode_delete_reason,
    durable_state_cursors,
    format_change_item,
    format_snapshot_doc,
    normalize_cursor,
    normalize_state,
    parse_checkpoints,
    parse_safe_cursors,
    parse_snapshot_pos,
    rotate_partitions,
)
from .config import StrataSourceConfig

__all__ = [
    "MAX_SNAPSHOT_BATCH_SIZE",
    "StrataIncrementalReader",
    "StrataSourceConfig",
    "cursor_is_after",
    "decode_delete_reason",
    "normalize_cursor",
    "parse_checkpoints",
    "parse_safe_cursors",
]


class StrataIncrementalReader:
    """Executes finite full-refresh or gap-free incremental Snapshot -> Subscribe runs."""

    def __init__(self, config: StrataSourceConfig) -> None:
        self.cfg = config

    def _ks_ref(self) -> dict[str, str]:
        return {"namespace": self.cfg.namespace, "keyspace": self.cfg.keyspace}

    def _budget_exhausted(self, batches_ref: list[int]) -> bool:
        return self.cfg.max_batches_per_run is not None and batches_ref[0] >= self.cfg.max_batches_per_run

    def _discover_routing(self, client: StrataClient) -> tuple[list[str], dict[str, list[str]]]:
        res = client.get_routing(namespace=self.cfg.namespace, keyspace=self.cfg.keyspace)
        active: list[str] = []
        seen_active: set[str] = set()
        sealed_children: dict[str, list[str]] = {}
        for raw in (res.value or {}).get("partitions") or ():
            if not isinstance(raw, dict):
                continue
            pid = str(raw.get("partition_id") or "")
            if not pid:
                continue
            if raw.get("sealed") is True:
                children = [str(c) for c in (raw.get("child_partition_ids") or ()) if str(c)]
                sealed_children[pid] = children
                continue
            if pid not in seen_active:
                seen_active.add(pid)
                active.append(pid)
        if not active and not sealed_children:
            return ["p0"], sealed_children
        active.sort()
        return active, sealed_children

    def discover_partitions(self, client: StrataClient) -> list[str]:
        active, _ = self._discover_routing(client)
        return active

    def commit_durable_state(
        self, client: StrataClient, state: dict[str, Any]
    ) -> dict[str, dict[str, int]]:
        """Commits only confirmed durable (`snapshot_done=True`) partition cursors to StrataDB."""
        cursors = durable_state_cursors(state)
        if not cursors:
            return {}
        client.ensure_consumer(
            self.cfg.consumer_group,
            principal=self.cfg.principal,
            namespace=self.cfg.namespace,
            keyspace=self.cfg.keyspace,
        )
        self._commit_checkpoint(client, cursors)
        return cursors

    def read_full_refresh(self, client: StrataClient) -> Iterator[dict[str, Any]]:
        """Streams a complete multi-page Snapshot across all active partitions."""
        partitions = self.discover_partitions(client)
        batches = 0
        for pid in partitions:
            resume_after = ""
            while True:
                if self.cfg.max_batches_per_run is not None and batches >= self.cfg.max_batches_per_run:
                    return
                req: dict[str, Any] = {
                    "keyspace": self._ks_ref(),
                    "partition_id": pid,
                    "batch_size": self.cfg.batch_size,
                    "max_batches": 1,
                }
                if resume_after:
                    req["resume_after"] = resume_after
                val = client.snapshot(req).value or {}
                batches += 1
                for doc in val.get("documents") or ():
                    if isinstance(doc, dict):
                        yield format_snapshot_doc(
                            namespace=self.cfg.namespace,
                            keyspace=self.cfg.keyspace,
                            emit_envelope=self.cfg.emit_envelope,
                            pid=pid,
                            doc=doc,
                        )
                done = val.get("done") is True
                next_resume = str(val.get("resume_after") or "")
                if done:
                    break
                if not next_resume or next_resume == resume_after:
                    raise RuntimeError(
                        f"StrataDB snapshot stalled on partition {pid}: done=false without advancing resume_after"
                    )
                resume_after = next_resume

    def read_incremental(
        self,
        client: StrataClient,
        state: dict[str, Any] | None = None,
        *,
        on_state_update: Callable[[dict[str, Any]], None] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """
        Runs a finite gap-free Snapshot -> Subscribe incremental extraction.

        Preserves page-1 `snapshot_position` across multi-page snapshots so concurrent writes
        are never skipped, drains tracked sealed partitions before handoff to children, honors
        explicit `safe_cursors: []`, and invokes `on_state_update` strictly at safe cursor
        boundaries before issuing subsequent RPCs.
        """
        for kind, payload in self.read_incremental_events(client, state):
            if kind == "record":
                yield payload
            elif kind == "state" and on_state_update is not None:
                on_state_update(payload)

    def read_incremental_events(
        self,
        client: StrataClient,
        state: dict[str, Any] | None = None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        """
        Streams `("record", doc)` and `("state", state_copy)` events in strict causal order.

        Every `("state", ...)` event is yielded immediately after the records it covers and
        strictly before the next Snapshot/Subscribe RPC is issued.
        """
        working_state = normalize_state(state)
        part_states: dict[str, dict[str, Any]] = working_state["partitions"]

        if self.cfg.commit_checkpoints:
            self._sync_remote_checkpoints(client, state, working_state)

        active_partitions, sealed_routing = self._discover_routing(client)
        active_set = set(active_partitions)
        batches_ref = [0]

        # Drop abandoned mid-snapshot parents that were already sealed before completing.
        for pid in list(part_states):
            if pid in sealed_routing and not part_states[pid].get("snapshot_done"):
                part_states.pop(pid, None)

        # Phase 1: Drain tracked sealed partitions (including chained splits) before active children.
        yield from self._drain_sealed_partitions(
            client, active_set, sealed_routing, working_state, batches_ref
        )
        if self._budget_exhausted(batches_ref):
            return

        # Phase 2: Process active partitions with round-robin resumption when budget-limited.
        ordered = rotate_partitions(active_partitions, working_state.get("next_partition_id"))
        queued = set(ordered)
        idx = 0
        while idx < len(ordered):
            pid = ordered[idx]
            next_pid_after = ordered[(idx + 1) % len(ordered)] if len(ordered) > 1 else None
            pstate = part_states.setdefault(pid, {})

            if not pstate.get("snapshot_done"):
                yield from self._run_partition_snapshot(
                    client, pid, pstate, working_state, batches_ref, next_pid_after
                )
                if not pstate.get("snapshot_done") or self._budget_exhausted(batches_ref):
                    return

            discovered_children: list[str] = []
            yield from self._run_partition_subscribe(
                client,
                pid,
                pstate,
                working_state,
                batches_ref,
                sealed_routing,
                next_pid_after,
                discovered_children,
            )
            for child_id in discovered_children:
                if child_id not in queued:
                    ordered.append(child_id)
                    queued.add(child_id)
            if self._budget_exhausted(batches_ref):
                return
            idx += 1

        if "next_partition_id" in working_state:
            working_state.pop("next_partition_id", None)
            yield ("state", copy.deepcopy(working_state))

    def _sync_remote_checkpoints(
        self,
        client: StrataClient,
        incoming_state: dict[str, Any] | None,
        working_state: dict[str, Any],
    ) -> None:
        client.ensure_consumer(
            self.cfg.consumer_group,
            principal=self.cfg.principal,
            namespace=self.cfg.namespace,
            keyspace=self.cfg.keyspace,
        )
        if incoming_state is not None:
            # Orchestrator state is the source of truth: commit only already-durable cursors.
            durable = durable_state_cursors(working_state)
            if durable:
                self._commit_checkpoint(client, durable)
            return

        # Caller explicitly passed state=None (no local state): seed from server checkpoints.
        part_states: dict[str, dict[str, Any]] = working_state["partitions"]
        remote_cps = parse_checkpoints(
            client.get_checkpoints(
                self.cfg.consumer_group,
                namespace=self.cfg.namespace,
                keyspace=self.cfg.keyspace,
            ).value
        )
        for pid, remote_cur in remote_cps.items():
            part_states[pid] = {"snapshot_done": True, "cursor": remote_cur}

    def _drain_sealed_partitions(
        self,
        client: StrataClient,
        active_set: set[str],
        sealed_routing: dict[str, list[str]],
        working_state: dict[str, Any],
        batches_ref: list[int],
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        part_states: dict[str, dict[str, Any]] = working_state["partitions"]
        drained_this_run: set[str] = set()
        while True:
            pending_sealed = sorted(
                pid
                for pid, ps in part_states.items()
                if pid not in active_set and pid not in drained_this_run and ps.get("snapshot_done")
            )
            if not pending_sealed:
                return
            for pid in pending_sealed:
                drained_this_run.add(pid)
                pstate = part_states.get(pid)
                if pstate is None:
                    continue
                yield from self._run_partition_subscribe(
                    client, pid, pstate, working_state, batches_ref, sealed_routing, None, []
                )
                if self._budget_exhausted(batches_ref):
                    return

    def _run_partition_snapshot(
        self,
        client: StrataClient,
        pid: str,
        pstate: dict[str, Any],
        working_state: dict[str, Any],
        batches_ref: list[int],
        next_pid_after: str | None,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        while True:
            if self._budget_exhausted(batches_ref):
                return
            req: dict[str, Any] = {
                "keyspace": self._ks_ref(),
                "partition_id": pid,
                "batch_size": self.cfg.batch_size,
                "max_batches": 1,
            }
            resume_after = str(pstate.get("resume_after") or "")
            if resume_after:
                req["resume_after"] = resume_after

            val = client.snapshot(req).value or {}
            batches_ref[0] += 1
            page_pos = parse_snapshot_pos(val)
            # Preserve page-1 snapshot cut position across multi-page snapshots.
            if pstate.get("snapshot_cut") is None and page_pos is not None:
                pstate["snapshot_cut"] = page_pos

            for doc in val.get("documents") or ():
                if isinstance(doc, dict):
                    yield (
                        "record",
                        format_snapshot_doc(
                            namespace=self.cfg.namespace,
                            keyspace=self.cfg.keyspace,
                            emit_envelope=self.cfg.emit_envelope,
                            pid=pid,
                            doc=doc,
                        ),
                    )

            done = val.get("done") is True
            next_resume = str(val.get("resume_after") or "")
            if done:
                cut = pstate.pop("snapshot_cut", None) or page_pos
                pstate.pop("resume_after", None)
                pstate["snapshot_done"] = True
                if cut and cursor_is_after(cut, pstate.get("cursor")):
                    pstate["cursor"] = cut
                if self._budget_exhausted(batches_ref) and next_pid_after is not None:
                    working_state["next_partition_id"] = next_pid_after
                yield ("state", copy.deepcopy(working_state))
                return
            if not next_resume or next_resume == resume_after:
                raise RuntimeError(
                    f"StrataDB snapshot stalled on partition {pid}: done=false without advancing resume_after"
                )

            pstate["resume_after"] = next_resume
            if self._budget_exhausted(batches_ref) and next_pid_after is not None:
                working_state["next_partition_id"] = pid
            yield ("state", copy.deepcopy(working_state))

    def _run_partition_subscribe(
        self,
        client: StrataClient,
        pid: str,
        pstate: dict[str, Any],
        working_state: dict[str, Any],
        batches_ref: list[int],
        sealed_routing: dict[str, list[str]],
        next_pid_after: str | None,
        discovered_children: list[str],
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        while True:
            if self._budget_exhausted(batches_ref):
                return
            req: dict[str, Any] = {
                "keyspace": self._ks_ref(),
                "consumer_group": self.cfg.consumer_group,
                "partition_id": pid,
                "max_items": self.cfg.batch_size,
            }
            cur = pstate.get("cursor")
            norm_cur = normalize_cursor(cur.get("epoch"), cur.get("position")) if isinstance(cur, dict) else None
            if norm_cur is not None:
                req["cursor"] = {
                    "partition_id": pid,
                    "epoch": norm_cur["epoch"],
                    "position": norm_cur["position"],
                }
            else:
                req["from_beginning"] = True

            val = client.subscribe_batch(req).value or {}
            batches_ref[0] += 1
            items = [m for m in (val.get("items") or ()) if isinstance(m, dict)]
            changes = [m for m in items if m.get("type") == "change"]
            sealed_items = [m for m in items if m.get("type") == "sealed"]
            if not changes and not sealed_items:
                if (
                    self._budget_exhausted(batches_ref)
                    and next_pid_after is not None
                    and working_state.get("next_partition_id") != next_pid_after
                ):
                    working_state["next_partition_id"] = next_pid_after
                    yield ("state", copy.deepcopy(working_state))
                return

            inferred: dict[str, dict[str, int]] = {}
            for m in changes:
                c_obj = m.get("cursor") if isinstance(m.get("cursor"), dict) else {}
                item_pid = str(c_obj.get("partition_id") or pid)
                item_cur = normalize_cursor(c_obj.get("epoch"), c_obj.get("position"))
                if item_cur and cursor_is_after(item_cur, inferred.get(item_pid)):
                    inferred[item_pid] = item_cur
                rec = format_change_item(
                    namespace=self.cfg.namespace,
                    keyspace=self.cfg.keyspace,
                    emit_envelope=self.cfg.emit_envelope,
                    include_deletes=self.cfg.include_deletes,
                    pid=item_pid,
                    item=m,
                )
                if rec is not None:
                    yield ("record", rec)

            safe_cursors, explicit_present = parse_safe_cursors(val)
            commitable = safe_cursors if explicit_present else inferred
            advanced: dict[str, dict[str, int]] = {}
            for cpid, cpos in commitable.items():
                target_state = working_state["partitions"].setdefault(cpid, {"snapshot_done": True})
                if cursor_is_after(cpos, target_state.get("cursor")):
                    target_state["cursor"] = cpos
                    advanced[cpid] = cpos

            sealed_self, state_changed_by_seal = apply_sealed_items(
                pid, sealed_items, sealed_routing, working_state, discovered_children
            )

            if advanced or state_changed_by_seal:
                if self._budget_exhausted(batches_ref) and next_pid_after is not None:
                    working_state["next_partition_id"] = next_pid_after
                yield ("state", copy.deepcopy(working_state))
            elif (
                self._budget_exhausted(batches_ref)
                and next_pid_after is not None
                and working_state.get("next_partition_id") != next_pid_after
            ):
                working_state["next_partition_id"] = next_pid_after
                yield ("state", copy.deepcopy(working_state))

            if sealed_self or pid not in advanced:
                return

    def _commit_checkpoint(self, client: StrataClient, cursors: dict[str, dict[str, int]]) -> None:
        arr = [
            {"partition_id": pid, "epoch": cur["epoch"], "position": cur["position"]}
            for pid, cur in sorted(cursors.items())
        ]
        client.checkpoint(
            {
                "keyspace": self._ks_ref(),
                "consumer_group": self.cfg.consumer_group,
                "cursors": arr,
            }
        )
