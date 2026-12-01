"""Historical receipts remain readable; old in-flight work closes on upgrade."""
from __future__ import annotations

import json

import pytest

from ccx.claude import delivery as cd
from ccx.claude.delivery_recovery import recover_stopped
from ccx.ops.wait import reconcile_turn
from ccx.ops import steer_ops
from ccx.store.paths import steer_deliveries_path
from test_generation_store import A
from test_notify_claude import owners  # noqa: F401


def _prepare_v2(handle, token, text, **kw):
    row, _ = cd.prepare(handle, token, text, **kw)
    row["schemaVersion"] = 2
    row.pop("attemptFences", None)
    row.pop("deadlineAtMs", None)
    cd._write(handle, token, row)
    return row


@pytest.mark.parametrize("route", ["new_turn", "steer"])
@pytest.mark.parametrize("hot_status", ["accepted", "pasted", "enqueued", "started",
                                        "consumed", "unknown"])
def test_upgrade_closes_old_owned_receipts_without_trusting_hot_evidence(
        owners, route, hot_status):
    _, store = owners
    handle, token = f"claude:{A}", "old-token"
    store.mutate_record(handle, patches={"lifecycle.state": "dead"})
    _prepare_v2(handle, token, "old prompt",
                mode="new_turn_only" if route == "new_turn" else "steer_only")
    cd.mark_owned(handle, token, route=route,
                  target_turn_ref="old-ref" if route == "steer" else None)
    # Historical hot journals must not be a second delivery authority.
    hot = steer_deliveries_path(A)
    hot.write_text(json.dumps({"version": 1, "deliveries": [
        {"delivery_id": token, "status": hot_status, "text": "old prompt",
         "evidence": "user-prompt-submit", "attempts": 1}]}))
    before = hot.read_bytes()
    result = recover_stopped(store, handle, token)
    assert result["state"] == "failed"
    assert result["maybeWritten"] and result["rejectionCode"] == "delivery-failed"
    view = reconcile_turn(handle, delivery_id=token)
    assert view["status"] == "rejected" and not view["pending"]
    assert view["delivery"]["may_have_run"]
    assert hot.read_bytes() == before
    assert recover_stopped(store, handle, token) == result
    assert steer_ops.get_delivery(A, token)["status"] == hot_status


@pytest.mark.parametrize("state,status", [
    ("accepted", "accepted"), ("rejected", "rejected"),
    ("delivered", "accepted"), ("abandoned", "rejected"),
])
def test_old_terminal_receipt_preserved(owners, state, status):
    _, store = owners
    handle, token = f"claude:{A}", "historical-terminal"
    store.mutate_record(handle, patches={"lifecycle.state": "dead"})
    row = _prepare_v2(handle, token, "old prompt", mode="steer_only")
    row.update(state=state, route="steer", targetTurnRef="old-ref",
               turnRef="old-ref" if state == "accepted" else None,
               placement="current_turn" if state == "accepted" else None,
               promptText=None, ownedAtMs=1)
    cd._write(handle, token, row)
    row = cd.read_receipt(handle, token)
    assert recover_stopped(store, handle, token) == row
    view = reconcile_turn(handle, delivery_id=token)
    assert view["status"] == status
    assert not view["pending"] or state == "accepted"
    assert view["recommended_action"] == "none"
    assert cd.read_receipt(handle, token) == row


@pytest.mark.parametrize("state,status", [
    ("consumed", "consumed-current-turn"), ("abandoned", "unknown"),
])
def test_hot_only_read_is_immutable_and_does_not_expose_prompt(owners, state, status):
    path = steer_deliveries_path(A)
    path.write_text(json.dumps({"version": 1, "deliveries": [
        {"delivery_id": "historical", "status": state, "text": "private fixture",
         "attempts": 1, "evidence_uuid": "native-row"}]}))
    before = path.read_bytes()
    public = steer_ops.public_delivery(steer_ops.get_delivery(A, "historical"))
    assert public["status"] == status and not public["pending"]
    assert "private fixture" not in repr(public)
    assert path.read_bytes() == before
