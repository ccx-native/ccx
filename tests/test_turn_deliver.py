"""One terminal placement operation; legacy projections use the same receipt."""
from __future__ import annotations

from ccx.claude import delivery as cd
from ccx.codex import delivery as xd
from ccx.rpc import local_rpc
from ccx.rpc.serve import READ_ONLY_OPS
from test_claude_auto_dead_host import _ready_worker, _settled
from test_claude_native_cli import _stop_disposable_original
from test_claude_simple_restart import eventually
from test_codex_delivery_recovery_reconcile import (
    bound, lost, journal, user_message, force_deadline, TURN_R,  # noqa: F401
)
from test_generation_store import A, B, short_root, add_worker  # noqa: F401


def rpc(store, op, *, timeout_ms=10000, **params):
    return local_rpc.dispatch_full_uuid({
        "protocol_version": 2, "request_id": "terminal-op", "op": op,
        "params": params, "timeout_ms": timeout_ms,
    }, store)


def result(store, op, **params):
    response = rpc(store, op, **params)
    assert response["ok"], response
    return response["result"]["delivery"]


def test_capability_is_opt_in_and_delivery_is_mutating():
    base = {"protocol_version": 2, "request_id": "info", "op": "system.info"}
    old = local_rpc.dispatch({**base, "params": {}})
    new = local_rpc.dispatch({**base, "params": {"include_features": True}})
    assert set(old["result"]) == {"protocol_version", "ccx_version"}
    assert new["result"] == {**old["result"], "features": ["turn.deliver"]}
    assert "turn.deliver" not in READ_ONLY_OPS


def test_claude_caller_deadline_and_reattach_before_stop(short_root, tmp_path, monkeypatch):
    gate = tmp_path / "placement-gate"
    gate.mkdir()
    log = tmp_path / "pty.log"
    text = "placement is not completion"
    monkeypatch.setenv("FAKE_LOG", str(log))
    monkeypatch.setenv("FAKE_DELIVERY_CRASH_GATE", str(gate))
    monkeypatch.setenv("FAKE_DELIVERY_CRASH_TEXT", text)
    store, _ = _ready_worker(short_root, tmp_path, monkeypatch)
    params = {"target": f"claude:{A}", "delivery_id": "terminal-placement",
              "mode": "auto", "text": text}
    try:
        timed = rpc(store, "turn.deliver", timeout_ms=600, **params)
        assert not timed["ok"], timed
        assert timed["error"]["code"] == "incomplete", timed
        assert timed["error"]["details"]["reason"] == "timeout", timed
        assert timed["error"]["details"]["delivery_id"] == params["delivery_id"]
        eventually(lambda: (gate / "enter-seen").exists())
        (gate / "allow-row").touch()
        placed = result(store, "turn.deliver", **params)
        assert placed["status"] == "delivered"
        assert placed["placement"] == "new_turn"
        assert isinstance(placed["turn_ref"], str)
        assert cd.read_receipt(A, params["delivery_id"]).get("settlement") is None
        old = result(store, "turn.reconcile", target=params["target"],
                     delivery_id=params["delivery_id"])
        assert old["status"] == "accepted"
        assert old["turn_ref"] == placed["turn_ref"]
        assert result(store, "turn.send", **params)["status"] == "accepted"
        (gate / "allow-stop").touch()
        assert _settled(store, params["delivery_id"])["status"] == "settled"
        assert result(store, "turn.deliver", **params) == placed
        assert log.read_bytes().count(text.encode()) == 1
        assert not rpc(store, "turn.deliver", **{**params, "text": "different text"})["ok"]
    finally:
        _stop_disposable_original(short_root)


def test_failed_claude_delivery_projects_to_legacy_rejected(short_root, monkeypatch):
    from ccx import constants
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    store = add_worker(short_root, A, "claude", confirmed=True)
    params = {"target": f"claude:{A}", "delivery_id": "failed", "mode": "auto",
              "text": "may have arrived"}
    cd.prepare(A, "failed", params["text"], mode="auto")
    cd.mark_owned(A, "failed", route="new_turn")
    cd.mark_attempt(A, "failed")
    cd.mark_failed(A, "failed", reason="confirmation deadline elapsed")
    terminal = result(store, "turn.deliver", **params)
    assert terminal == {"status": "failed", "delivery_id": "failed",
                        "reason": "confirmation deadline elapsed; the message may have run",
                        "code": "delivery-failed", "may_have_run": True}
    for old in (result(store, "turn.send", **params),
                result(store, "turn.reconcile", target=params["target"], delivery_id="failed")):
        assert old["status"] == "rejected" and old["pending"] is False
        assert old["owned_at_ms"] is not None
        assert old["owned"] is False
        assert old["rejection_code"] == "delivery-failed"
        assert old["may_have_run"] is True


def test_strict_idle_steer_is_a_stable_prewrite_failure(short_root, tmp_path, monkeypatch):
    log = tmp_path / "pty.log"
    monkeypatch.setenv("FAKE_LOG", str(log))
    store, _ = _ready_worker(short_root, tmp_path, monkeypatch)
    params = {"target": f"claude:{A}", "delivery_id": "idle-steer",
              "mode": "steer_only", "text": "must not paste"}
    try:
        first = result(store, "turn.deliver", **params)
        assert first["status"] == "failed" and first["may_have_run"] is False
        assert result(store, "turn.deliver", **params) == first
        row = cd.read_receipt(A, params["delivery_id"])
        assert row["attempts"] == 0 and not row["maybeWritten"]
        assert b"must not paste" not in log.read_bytes()
    finally:
        _stop_disposable_original(short_root)


def test_codex_terminal_operation_recovers_native_placement_without_provider(bound):
    store, thread, calls = bound
    token = "native-steer"
    receipt = lost(store, token, route="steer", target=TURN_R)
    journal(*user_message(thread, TURN_R, receipt["clientUserMessageId"]))
    params = {"target": f"codex:{B}", "delivery_id": token,
              "mode": "steer_only", "text": "lost ack"}
    placed = result(store, "turn.deliver", **params)
    assert placed == {"status": "delivered", "delivery_id": token,
                      "placement": "current_turn", "turn_ref": f"ccx-turn:codex:v1:{TURN_R}"}
    assert result(store, "turn.deliver", **params) == placed
    assert xd.read_receipt(B, token).get("settlement") is None
    assert result(store, "turn.reconcile", target=params["target"],
                  delivery_id=token)["status"] == "accepted"
    assert not calls


def test_codex_terminal_failure_closes_legacy_and_late_evidence(bound, monkeypatch):
    store, thread, calls = bound
    token = "expired-steer"
    receipt = lost(store, token, route="steer", target=TURN_R)
    force_deadline(monkeypatch, receipt)
    params = {"target": f"codex:{B}", "delivery_id": token,
              "mode": "steer_only", "text": "lost ack"}
    terminal = result(store, "turn.deliver", **params)
    assert terminal["status"] == "failed" and terminal["may_have_run"]
    assert terminal["code"] == "delivery-failed" and "may have run" in terminal["reason"]
    journal(*user_message(thread, TURN_R, receipt["clientUserMessageId"]))
    assert result(store, "turn.deliver", **params) == terminal
    old = result(store, "turn.reconcile", target=params["target"], delivery_id=token)
    assert old["status"] == "rejected" and old["pending"] is False
    assert old["owned_at_ms"] is not None and old["may_have_run"]
    assert not calls


def test_codex_pre_admission_deadline_legacy_projection(bound, monkeypatch):
    from ccx.store.store import _digest
    from ccx.store.root import NativeEffectIndeterminate
    import pytest
    store, _, calls = bound
    token = "legacy-pre-admission-deadline"
    row, _ = xd.prepare(B, token, "original prompt", mode="auto")
    intent = store.begin_native_intent(
        B, family="codex-send", action="send", operation_id=token,
        intent_sha256=_digest(xd.intent_spec(row)),
    )
    def lost_reply(_budget):
        raise TimeoutError("original IPC reply lost")
    with pytest.raises(NativeEffectIndeterminate):
        store.dispatch_native_intent_once(intent, bounded_submit=lost_reply)
    force_deadline(monkeypatch, row)
    legacy = result(store, "turn.reconcile", target=f"codex:{B}", delivery_id=token)
    assert legacy["status"] == "rejected" and not legacy["pending"]
    assert legacy["may_have_run"] and legacy["rejection_code"] == "delivery-failed"
    assert result(store, "turn.deliver", target=f"codex:{B}", delivery_id=token,
                  text="original prompt", mode="auto")["status"] == "failed"
    assert not calls
