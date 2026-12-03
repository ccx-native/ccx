"""Regressions from the 2026-12-03 audit of exact reports and notifications."""
from __future__ import annotations

import pytest

from ccx.claude import delivery as claude_delivery
from ccx.codex import evidence as codex_evidence
from ccx.codex import runtime as codex_runtime
from ccx.notify import registry, settle
from test_claude_auto_dead_host import _ready_worker
from test_claude_native_cli import _stop_disposable_original
from test_generation_store import A, short_root  # noqa: F401
from test_notify_claude import _return_address, owners  # noqa: F401
from test_notify_receiptless import _arm_claude, _claude_hook_events, _claude_sources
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

