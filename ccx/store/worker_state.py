"""Read-only worker lifecycle projection shared by normalized public surfaces."""

from __future__ import annotations

from typing import Any

from ccx.store.liveness import recorded_host_loaded

RUNTIME_SERVED = "served"
RUNTIME_ABSENT = "absent"
RUNTIME_INCONCLUSIVE = "inconclusive"

_ABSENT_NATIVE = {
    "booting": "crashed",
    "resuming": "crashed",
    "busy": "crashed",
    "waiting": "crashed",
    "idle": "dead",
}

_STATE = {
    "booting": "starting",
    "resuming": "starting",
    "idle": "idle",
    "busy": "busy",
    "waiting": "waiting",
    "dead": "stopped",
    "idle-killed": "stopped",
    "budget-stopped": "stopped",
    "crashed": "failed",
}


def normalize_native_state(native: Any) -> str:
    return _STATE.get(native, "unavailable")


def public_worker_state(engine: str, lifecycle: dict | None) -> dict[str, Any]:
    """Project a fresh host observation without changing the recorded lifecycle.

    A missing identity or inconclusive probe leaves the record authoritative.
    Only a live Claude lifetime has a per-worker host to check.
    """
    native = lifecycle.get("state") if isinstance(lifecycle, dict) else None
    loaded = None
    if engine == "claude" and native in _ABSENT_NATIVE:
        loaded = recorded_host_loaded(engine, lifecycle)
    return project_runtime_state(native, loaded)


def project_runtime_state(native: str | None, loaded: bool | None) -> dict[str, Any]:
    """Reuse an existing host observation for the same record."""
    if loaded is False:
        native = _ABSENT_NATIVE.get(native, native)
    return {
        "state": normalize_native_state(native),
        "native_state": native,
        "state_source": "derived" if loaded is False else "recorded",
        "loaded": loaded,
    }


def claude_recorded_delivery_busy(record: dict, receipts) -> bool:
    """Overlay an owned unsettled new turn on a lagging recorded IDLE state."""
    if (record.get("lifecycle") or {}).get("state") != "idle":
        return False
    last = record.get("lastSettledTurn") or {}
    floor = max(record.get("lastSettledAt") or 0, last.get("settledAtMs") or 0)
    return any(
        receipt.get("requestedMode") == "new_turn_only"
        and receipt.get("state") in {"owned", "accepted"}
        and not isinstance(receipt.get("settlement"), dict)
        and (receipt.get("ownedAtMs") or receipt.get("acceptedAtMs")
             or receipt.get("createdAtMs") or 0) > floor
        for receipt in receipts
    )
