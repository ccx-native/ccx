"""Resolve a stopped Claude delivery from its original evidence, never resend."""
from __future__ import annotations

import fcntl
import json
from contextlib import nullcontext

from ccx.claude import delivery
from ccx.claude.managed_turns import new_turn_ref
from ccx.store.liveness import owned_process
from ccx.store.paths import events_ndjson_path, respawn_lock_path


def host_gone(lifecycle: dict) -> bool:
    """A missing PID is sufficient only for a recorded stopped lifetime."""
    pid = lifecycle.get("hostPid")
    if pid:
        return owned_process(pid, lifecycle.get("hostStart")) == "dead"
    return lifecycle.get("state") in {"dead", "crashed", "idle-killed", "budget-stopped"}


def recorded_turn_ref(handle: str, delivery_id: str | None, event: dict) -> str | None:
    """Find the original managed start enclosing this exact native user row.

    ``delivery_id=None`` accepts a turn opened by any delivery.
    """
    boundary = event["boundary"]
    best = None
    try:
        with events_ndjson_path(handle).open("rb") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(row, dict):
                    continue
                offset = row.get("report_start_offset")
                if (row.get("type") == "turn_start"
                        and row.get("epoch") == boundary.get("hostEpoch")
                        and (delivery_id is None
                             or row.get("delivery_id") in (None, delivery_id))
                        and isinstance(row.get("turn_ref"), str)
                        and row["turn_ref"] != boundary.get("targetTurnRef")
                        and type(offset) is int
                        and boundary["offset"] <= offset <= event["start_offset"]
                        and (best is None or offset >= best[0])):
                    best = (offset, row["turn_ref"])
    except OSError:
        pass
    return best[1] if best else None


def _turn_end_offset(handle: str, turn_ref) -> int | None:
    """The transcript size the host recorded when this turn ended, if any."""
    end = None
    try:
        with events_ndjson_path(handle).open("rb") as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if (isinstance(row, dict) and row.get("turn_ref") == turn_ref
                        and row.get("type") in {"turn_complete", "turn_settled"}
                        and type(row.get("transcript_offset")) is int):
                    end = row["transcript_offset"]
    except OSError:
        pass
    return end


def _taken_by_later_turn(handle: str, transcript: str, target_ref, event: dict) -> bool:
    """Whether a later turn opened after the target ended and took this input.

    The same check the live host makes, from the transcript size the host
    recorded when the target turn ended.
    """
    from ccx.claude.transcript import foreign_prompt_since
    stop_at = _turn_end_offset(handle, target_ref)
    return (stop_at is not None and event["offset"] >= stop_at
            and foreign_prompt_since(transcript, after_offset=stop_at,
                                     before_offset=event["offset"]))


def _enclosing_turn_ref(handle: str, delivery_id: str | None, event: dict) -> str | None:
    """The recorded turn holding this input, unless it ended before the input."""
    ref = recorded_turn_ref(handle, delivery_id, event)
    end = _turn_end_offset(handle, ref) if ref else None
    return None if end is not None and end <= event["start_offset"] else ref


def recover_stopped(store, handle: str, delivery_id: str | None = None, *,
                    killed: bool = False, lock_held: bool = False) -> dict | None:
    """Observe old placement; close expired/obsolete/explicitly killed inputs.

    This is also the read-only compatibility reconciliation path. No provider
    launch, paste or Enter is performed. Serialize with host replacement, and
    never terminalize an owned operation in a live host's PTY write window.
    """
    owner = store.resolve(handle)
    if owner.engine != "claude":
        return None
    original = delivery.read_receipt(owner.worker, delivery_id) if delivery_id else None
    if delivery_id and (original is None or original["state"] in delivery.TERMINAL_STATES):
        return original
    lc = store.record(owner.worker).get("lifecycle") or {}
    if not host_gone(lc):
        if (original and original["state"] == "prepared"
                and delivery.now_ms() >= original.get("deadlineAtMs", float("inf"))):
            return delivery.mark_failed(owner.worker, delivery_id,
                                        reason="delivery admission deadline elapsed",
                                        code="delivery-not-submitted", prepared_only=True)
        return original
    path = respawn_lock_path(owner.worker)
    with (nullcontext(None) if lock_held else path.open("a")) as lock:
        if lock is not None:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return original
        with store.lease():
            store.revalidate()
            record = store.record(owner.worker)
            if not host_gone(record.get("lifecycle") or {}):
                return original
            rows = list(delivery.iter_receipts(owner.worker))
            claimed = set().union(*(delivery.receipt_claims(row) for row in rows))
            transcript = record.get("transcript")
            sid = (record.get("native") or {}).get("sessionId")
            for row in rows:
                token = row["deliveryId"]
                if ((delivery_id is not None and token != delivery_id)
                        or row["state"] in delivery.TERMINAL_STATES):
                    continue
                old = row.get("schemaVersion") != delivery.SCHEMA_VERSION
                event = None
                if not old and row.get("attemptFences") and isinstance(transcript, str) and sid:
                    event, _ = delivery.scan_placement(row, transcript, sid, claimed)
                if event is not None:
                    boundary = event["boundary"]
                    placement = "current_turn" if event["kind"] == "consumed" else "new_turn"
                    ref = boundary.get("targetTurnRef")
                    if placement == "current_turn" and _taken_by_later_turn(
                            owner.worker, transcript, ref, event):
                        # It joined the later turn: take that turn's ref when
                        # recorded, so its reply stays reachable.
                        ref = _enclosing_turn_ref(owner.worker, None, event)
                        placement = "current_turn" if ref else "new_turn"
                    if placement == "new_turn":
                        ref = _enclosing_turn_ref(owner.worker, token, event) or new_turn_ref()
                    claim = {k: boundary[k] for k in ("sessionId", "device", "inode", "hostEpoch")}
                    claim["promptId"] = event.get("prompt_id")
                    result = delivery.mark_accepted(
                        owner.worker, token, placement=placement, turn_ref=ref,
                        managed_turn_ordinal=row.get("managedTurnOrdinal"),
                        evidence="queued-command" if event["kind"] == "consumed" else "user-event",
                        evidence_uuid=event["uuid"], evidence_offset=event["offset"],
                        evidence_boundary=claim,
                    )
                    claimed.update(delivery.receipt_claims(result))
                elif (killed or old
                      or delivery.now_ms() >= row.get("deadlineAtMs", 0)):
                    reason = ("worker explicitly killed" if killed else
                              "delivery was pending during runtime upgrade" if old else
                              "delivery confirmation deadline elapsed while host stopped")
                    delivery.mark_failed(owner.worker, token, reason=reason,
                                         code="cancelled" if killed else "delivery-not-submitted",
                                         may_have_run=old)
            return delivery.read_receipt(owner.worker, delivery_id) if delivery_id else None
