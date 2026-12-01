"""Read-only projection of historical Claude steering journals.

The live delivery operation is stored in ccx.claude.delivery. No new
operation writes or reconciles this retired sidecar.
"""
from __future__ import annotations

import json
from typing import Any

from ccx.constants import EXIT_REJECTED
from ccx.errors import CcxError
from ccx.store.paths import steer_deliveries_path

JOURNAL_VERSION = 1

# Historical status names, not an active state machine.
PENDING_STATUSES = frozenset({"accepted", "pasted", "enqueued"})
#: Resolved: ``consumed`` (current turn), ``started`` (next turn),
#: ``unknown`` (accepted but unprovable), ``failed`` (proven never written).
TERMINAL_STATUSES = frozenset({"consumed", "started", "unknown", "failed",
                               "delivered", "abandoned"})
ALL_STATUSES = PENDING_STATUSES | TERMINAL_STATUSES

PUBLIC_ACCEPTED_PENDING = "accepted-pending"
PUBLIC_CONSUMED = "consumed-current-turn"
PUBLIC_STARTED = "started-next-turn"
PUBLIC_UNKNOWN = "unknown"

PUBLIC_STATUS = {
    "accepted": PUBLIC_ACCEPTED_PENDING,
    "pasted": PUBLIC_ACCEPTED_PENDING,
    "enqueued": PUBLIC_ACCEPTED_PENDING,
    "consumed": PUBLIC_CONSUMED,
    "started": PUBLIC_STARTED,
    "unknown": PUBLIC_UNKNOWN,
    # No code path produces `failed` any more: once a prompt may have reached
    # Ink, "proven undelivered" is not a claim CCX can make. Kept mapped so an
    # old journal never leaks a non-vocabulary status.
    "failed": PUBLIC_UNKNOWN,
    "delivered": PUBLIC_UNKNOWN,  # placement from exact evidence below
    "abandoned": PUBLIC_UNKNOWN,
}
PUBLIC_TERMINAL_STATUSES = frozenset({PUBLIC_CONSUMED, PUBLIC_STARTED, PUBLIC_UNKNOWN})


def public_status(status: str | None) -> str | None:
    """Map an internal status onto the approved placement vocabulary."""
    if status is None:
        return None
    return PUBLIC_STATUS.get(status, PUBLIC_UNKNOWN)


class SteerJournalError(RuntimeError):
    """The durable steering journal exists but cannot be trusted."""


class SteerJournalBusy(CcxError, SteerJournalError):
    """Legacy public exception retained for source compatibility."""

    exit_code = EXIT_REJECTED


def empty_journal() -> dict[str, Any]:
    return {"version": JOURNAL_VERSION, "deliveries": []}


def read_journal(short: str) -> dict[str, Any]:
    path = steer_deliveries_path(short)
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        return empty_journal()
    except OSError as exc:
        raise SteerJournalError(f"cannot read steering journal: {exc}") from exc
    except ValueError as exc:
        raise SteerJournalError("steering journal is not valid JSON") from exc
    if not isinstance(value, dict) or not isinstance(value.get("deliveries"), list):
        raise SteerJournalError("steering journal has an invalid shape")
    return value


def get_delivery(short: str, delivery_id: str | None) -> dict | None:
    if not delivery_id:
        return None
    for entry in reversed(read_journal(short).get("deliveries") or []):
        if entry.get("delivery_id") == delivery_id:
            return dict(entry)
    return None


def public_delivery(entry: dict | None) -> dict | None:
    """Bounded RPC/CLI-safe projection.

    Identity, placement, and evidence only — never the full prompt, and never
    an internal status name: ``status`` is always one of the four approved
    placement values (see :data:`PUBLIC_STATUS`).
    """
    if entry is None:
        return None
    return {
        "delivery_id": entry.get("delivery_id"),
        "status": (PUBLIC_CONSUMED if entry.get("status") == "delivered"
                   and entry.get("evidence") == "consumed" else
                   PUBLIC_STARTED if entry.get("status") == "delivered"
                   and entry.get("evidence") == "started" else
                   public_status(entry.get("status"))),
        "accepted_at": entry.get("accepted_at"),
        "updated_at": entry.get("updated_at"),
        "attempts": int(entry.get("attempts") or 0),
        "text_len": entry.get("text_len"),
        "preview": entry.get("preview"),
        "evidence": entry.get("evidence"),
        "evidence_uuid": entry.get("evidence_uuid"),
        "reason": entry.get("reason"),
        "pending": public_status(entry.get("status")) == PUBLIC_ACCEPTED_PENDING,
    }
