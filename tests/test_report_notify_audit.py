"""Regressions from the 2026-12-03 audit of exact reports and notifications."""
from __future__ import annotations

import pytest

from ccx.claude import delivery as claude_delivery
from ccx.codex import evidence as codex_evidence
from ccx.codex import runtime as codex_runtime
from ccx.notify import registry, settle
from test_claude_auto_dead_host import _ready_worker
from test_claude_native_cli import _stop_disposable_original
from test_codex_delivery_recovery_reconcile import bound, lost  # noqa: F401
from test_generation_store import A, B, short_root  # noqa: F401
from test_notify_claude import _return_address, owners  # noqa: F401
from test_notify_receiptless import (
    _arm_claude, _claude_hook_events, _claude_line, _claude_sources,
)
from test_notify_registration import prepare
from test_turn_deliver import rpc
from test_worker_telemetry import _codex_turn, original_codex, original_sources  # noqa: F401

REF = "ccx-turn:codex:v1:native-turn-1"


def _journal_items(wid, tid, items):
    journal = codex_evidence.EvidenceJournal(wid)
    journal.record("turn/started", {"turn": {"id": "native-turn-1"}}, thread_id=tid)
    for item in items:
        journal.record("item/completed", {"turnId": "native-turn-1", "item": item},
                       thread_id=tid)
    journal.record("turn/completed",
                   {"turn": {"id": "native-turn-1", "status": "completed"}}, thread_id=tid)


def test_codex_turn_that_compacted_midway_keeps_its_exact_report(original_codex, monkeypatch):
    store, _cwd, wid, tid = original_codex
    thread = _codex_turn(tid, wid)
    items = thread["turns"][0]["items"]
    items.insert(1, {"type": "contextCompaction", "id": "auto-compact"})
    _journal_items(wid, tid, items)
    monkeypatch.setattr(codex_runtime, "read_thread", lambda *_a, **_k: thread)
    # Automatic compaction records the user turn as lastCompact, with no operation.
    store.mutate_record("codex:" + wid, patches={"lastCompact": {
        "operationId": None, "turnId": "native-turn-1", "status": "succeeded"}})
    target = {"target": "codex:" + wid}

    exact = rpc(store, "worker.report", turn_ref=REF, **target)
    assert exact["ok"], exact
    assert exact["result"]["text"] == "synthetic"
    assert exact["result"]["source"] == "original-native-exact-turn"
    assert rpc(store, "worker.report", **target)["result"]["turn_ref"] == REF

    # A turn that only compacted still has no reply to report.
    thread["turns"][0]["items"] = [{"type": "contextCompaction", "id": "auto-compact"}]
    pure = rpc(store, "worker.report", turn_ref=REF, **target)
    assert pure["error"]["details"]["reason"] == "compaction_turn"

    # The internal turn of a requested `ccx compact` is refused by the record alone.
    thread["turns"][0]["items"] = items
    store.mutate_record("codex:" + wid, patches={"lastCompact": {
        "operationId": "op-1", "turnId": "native-turn-1", "status": "succeeded"}})
    requested = rpc(store, "worker.report", turn_ref=REF, **target)
    assert requested["error"]["details"]["reason"] == "compaction_turn"


def test_client_diagnostic_event_is_not_a_replacement_host(owners, monkeypatch, tmp_path):
    _root, store = owners
    _claude_sources(store, monkeypatch, tmp_path)
    ref = "ccx-turn:claude:v1:active"
    _claude_hook_events(store, {"type": "turn_start", "turn_ref": ref, "turn": 1,
                                "report_start_offset": 0, "epoch": "4242-1"})
    _, reg = _arm_claude(store, monkeypatch, ref, state="busy")
    _claude_hook_events(store, {"type": "delivery_reply_unrecognized",
                                "epoch": "client-123-123456", "seq": 1})
    assert settle.settlement_for_registration(reg) is None
    _claude_hook_events(store, {"type": "turn_complete", "epoch": "4242-1",
                                "turn_ref": ref, "turn": 1})
    assert settle.settlement_for_registration(reg)["turnStatus"] == "completed"


def test_notify_closes_a_delivery_stranded_by_a_dead_host(owners, monkeypatch):
    _root, store = owners
    parent = _return_address(monkeypatch)
    token = "stranded"
    row, _ = claude_delivery.prepare(A, token, "notify", mode="new_turn_only")
    reg = registry.create_registration(
        parent=parent, worker_engine="claude", worker_id=A, worker_name=None,
        operation={"kind": "claude-turn", "deliveryId": token}, source="send")
    claude_delivery.mark_owned(A, token, route="new_turn")
    claude_delivery.mark_attempt(A, token)
    store.mutate_record(A, patches={"lifecycle.state": "crashed"})
    monkeypatch.setattr(claude_delivery, "now_ms", lambda: row["deadlineAtMs"] + 1000)
    settled = settle.settlement_for_registration(reg)
    assert settled["status"] == "rejected" and settled["turnStatus"] == "rejected"
    assert "may have run" in settled["error"]
    assert claude_delivery.read_receipt(A, token)["state"] in claude_delivery.TERMINAL_STATES


def test_claude_send_accepts_a_budget_longer_than_a_resume(short_root, tmp_path, monkeypatch):  # noqa: F811
    store, _ = _ready_worker(short_root, tmp_path, monkeypatch)
    try:
        sent = rpc(store, "turn.deliver", target="claude:" + A, text="long budget",
                   delivery_id="long-budget", mode="new_turn_only", timeout_ms=1_200_000)
        assert sent["ok"], sent
        assert sent["result"]["delivery"]["status"] == "delivered"
    finally:
        _stop_disposable_original(short_root)



def test_failed_claude_steer_does_not_hide_a_receiptless_reply(owners, monkeypatch, tmp_path):
    _root, store = owners
    target = "claude:" + A
    ref = "ccx-turn:claude:v1:receiptless"
    source = _claude_sources(store, monkeypatch, tmp_path)
    _claude_hook_events(store, {"type": "turn_start", "turn_ref": ref, "turn": 1,
                                "report_start_offset": 0})
    _claude_line(source, {"type": "user", "message": {"content": "notify-led input"}})
    claude_delivery.prepare(target, "steer", "queued input", mode="auto")
    claude_delivery.mark_owned(target, "steer", route="steer", target_turn_ref=ref)
    failed = claude_delivery.mark_failed(target, "steer", reason="cancelled before paste",
                                         code="cancelled")
    assert claude_delivery.public_receipt(failed)["may_have_run"] is False
    _claude_line(source, {"type": "assistant", "message": {
        "content": [{"type": "text", "text": "real reply"}]}})
    _claude_hook_events(store, {"type": "turn_complete", "turn_ref": ref, "turn": 1},
                        {"type": "turn_start", "turn_ref": ref + "-next", "turn": 2,
                         "report_start_offset": source.stat().st_size})
    report = rpc(store, "worker.report", target=target, turn_ref=ref)
    assert report["ok"] and report["result"]["text"] == "real reply", report


@pytest.mark.parametrize("journal", ["complete", "compaction-only", "missing"])
def test_codex_mixed_turn_report_survives_a_partial_journal(original_codex, monkeypatch, journal):
    store, _cwd, wid, tid = original_codex
    thread = _codex_turn(tid, wid)
    items = thread["turns"][0]["items"]
    compaction = {"type": "contextCompaction", "id": "cc1"}
    items.insert(1, compaction)
    if journal != "missing":
        _journal_items(wid, tid, items if journal == "complete" else [compaction])
    if journal == "compaction-only":
        store.mutate_record(wid, patches={"evidence": {
            "status": "degraded", "degradedReason": "missed native events"}})
    monkeypatch.setattr(codex_runtime, "read_thread", lambda *_a, **_k: thread)
    exact = rpc(store, "worker.report", target="codex:" + wid, turn_ref=REF)
    assert exact["ok"] and exact["result"]["text"] == "synthetic"


def test_codex_notification_settles_an_overdue_delivery_without_codexd(bound, monkeypatch):  # noqa: F811
    from ccx.codex import delivery as codex_delivery
    from ccx.notify import daemon
    store, _thread, _calls = bound                 # every codexd call fails here
    token = "offline-delivery"
    reg, _ = prepare(store, token=token, text="offline test")
    receipt = lost(store, token, text="offline test")
    assert receipt["state"] == "submitted"
    monkeypatch.setattr(codex_delivery, "now_ms",
                        lambda: codex_delivery.deadline_at_ms(receipt) + 1000)
    sent = []
    monkeypatch.setattr(daemon, "deliver_to_parent",
                        lambda _reg, payload: sent.append(payload["turnStatus"]) or {"captured": True})
    daemon.process_registration(reg)
    assert registry.read_registration(reg["eventId"])["state"] == "delivered"
    assert sent == ["rejected"]


def test_notify_rechecks_as_soon_as_a_delivery_record_changes(bound):  # noqa: F811
    from ccx.codex import delivery as codex_delivery
    from ccx.notify import daemon
    store, _thread, _calls = bound
    reg, _ = prepare(store, token="refused-before-send", text="waiting for refusal")
    seen = {}
    assert daemon._due_for_check(store, reg, seen, 100)
    assert not daemon._due_for_check(store, reg, seen, 100.5)
    codex_delivery.reject_preflight(B, "refused-before-send", code="worker-unavailable",
                                    message="workspace gone")
    assert daemon._due_for_check(store, reg, seen, 100.6)
