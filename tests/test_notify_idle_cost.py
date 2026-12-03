"""Notifyd: a turn lost with its host settles; idle ticks stay cheap."""
from __future__ import annotations

import json
import os
import pathlib
import signal

import pytest

import ccx.notify.daemon as notify_daemon
import ccx.notify.settle as notify_settle
import ccx.ops.send as ops_send
import ccx.ops.wait as ops_wait
from ccx.notify import registry as parent_notify
from ccx.store.paths import events_ndjson_path
from ccx.store.records import merge_lifecycle
from test_generation_store import A
from test_notify_claude import _fake_original_response, _return_address, owners  # noqa: F401

E1, E2 = "100-1796174700000", "200-1796175800000"


def _sent(owners, monkeypatch, token):
    _root, store = owners
    _return_address(monkeypatch)
    monkeypatch.setattr(notify_daemon, "ensure_notify_daemon", lambda **_kw: None)
    sent = ops_send.send_turn(
        "claude:" + A, "crash me", delivery_id=token, notify_parent=True,
        _native_submit=lambda *args: _fake_original_response(store, token, "crash me"))
    reg = parent_notify.read_registration(sent["notification"]["event_id"])
    # Never ask a host; a live gate is not what these tests are about.
    monkeypatch.setattr(ops_wait, "wait_worker", lambda *a, **k: {
        "worker": "claude:" + A, "state": "busy", "active_turn_ref": None})
    return reg, sent["delivery"]["turn_ref"]


def _events(rows):
    path = events_ndjson_path(A)
    with path.open("a", encoding="utf-8") as handle:
        for seq, row in enumerate(rows):
            handle.write(json.dumps({"v": 1, "seq": seq, "ts": 1796174800.0 + seq, **row}) + "\n")


def _start(ref, epoch=E1, turn=1):
    return {"type": "turn_start", "turn_ref": ref, "turn": turn, "epoch": epoch,
            "source": "user-prompt-submit"}


CRASH = [{"type": "state", "from": "busy", "to": "crashed", "epoch": E1},
         {"type": "api_error", "reason": "Claude API server error: SSL failed", "epoch": E1}]


@pytest.mark.parametrize("case", ["crashed", "respawned-idle", "later-turns"])
def test_turn_lost_with_its_host_settles_unknown(owners, monkeypatch, case):  # noqa: F811
    reg, ref = _sent(owners, monkeypatch, "lost-" + case)
    rows = [_start(ref)]
    if case in {"crashed", "later-turns"}:
        rows += CRASH
    rows.append({"type": "state", "from": "booting", "to": "idle", "epoch": E2})
    if case == "later-turns":
        later = "ccx-turn:claude:v1:later"
        rows += [_start(later, E2), {"type": "turn_complete", "turn_ref": later,
                                     "turn": 1, "epoch": E2}]
    _events(rows)
    outcome = notify_settle.settlement_for_registration(reg)
    assert outcome["status"] == outcome["turnStatus"] == "unknown"
    assert outcome["turnRef"] == ref and outcome["report"] is None
    assert outcome["error"].startswith("Claude stopped before this turn finished: ")
    if case == "respawned-idle":
        assert outcome["error"].endswith("the Claude host stopped")
    else:
        assert "SSL failed" in outcome["error"]


def test_host_record_ended_without_sidecar_settles_unknown(owners, monkeypatch):  # noqa: F811
    reg, ref = _sent(owners, monkeypatch, "lost-record")
    _events([_start(ref)])
    merge_lifecycle("claude:" + A, state="crashed", lastError="PTY write failed")
    outcome = notify_settle.settlement_for_registration(reg)
    assert outcome["status"] == "unknown"
    assert outcome["error"].endswith("PTY write failed")


@pytest.mark.parametrize("case", ["running", "settled", "other-turn-crashed",
                                  "still-tracked"])
def test_live_or_settled_turn_is_not_called_lost(owners, monkeypatch, case):  # noqa: F811
    reg, ref = _sent(owners, monkeypatch, "kept-" + case)
    if case == "running":
        rows = [_start(ref), {"type": "tool_started", "tool": "Bash", "epoch": E1}]
    elif case == "settled":
        rows = [_start(ref), {"type": "turn_complete", "turn_ref": ref, "turn": 1,
                              "epoch": E1}, *CRASH]
    elif case == "still-tracked":  # A later host still writes about this turn.
        rows = [_start(ref), *CRASH,
                {"type": "semantic_settled", "turn_ref": ref, "epoch": E2}]
    else:  # An earlier turn's crash says nothing about this one.
        rows = [_start("ccx-turn:claude:v1:older"), *CRASH,
                {"type": "state", "from": "booting", "to": "idle", "epoch": E2},
                _start(ref, E2)]
    _events(rows)
    assert notify_settle.settlement_for_registration(reg) is None


def _armed_row(store, reg):
    return parent_notify.read_registration(reg["eventId"])


def test_armed_row_is_rechecked_only_on_change_or_interval(owners, monkeypatch):  # noqa: F811
    _root, store = owners
    reg, ref = _sent(owners, monkeypatch, "gated")
    row = _armed_row(store, reg)
    seen: dict = {}
    assert notify_daemon._due_for_check(store, row, seen, 1000.0)
    assert not notify_daemon._due_for_check(store, row, seen, 1001.0)
    _events([_start(ref)])  # The worker's event log changed.
    assert notify_daemon._due_for_check(store, row, seen, 1001.5)
    assert not notify_daemon._due_for_check(store, row, seen, 1002.0)
    assert notify_daemon._due_for_check(store, row, seen, 1001.5 + notify_daemon.RECHECK_S)
    # A frozen payload, a controller or orchestration row is checked every tick.
    for changed in ({"payload": {}}, {"settlementMode": "orchestration"},
                    {"worker": {**row["worker"], "engine": "controller"}}):
        assert notify_daemon._due_for_check(store, {**row, **changed}, seen, 1002.0)
        assert notify_daemon._due_for_check(store, {**row, **changed}, seen, 1002.0)


def test_unchanged_rows_are_not_parsed_again(owners, monkeypatch):  # noqa: F811
    reg, _ref = _sent(owners, monkeypatch, "cached")
    first = parent_notify.iter_registrations(include_terminal=True)
    loads = []
    real_read = pathlib.Path.read_text

    def read_text(path, *args, **kwargs):
        if path.parent == parent_notify.registrations_dir().absolute():
            loads.append(path.name)
        return real_read(path, *args, **kwargs)

    monkeypatch.setattr(pathlib.Path, "read_text", read_text)
    again = parent_notify.iter_registrations(include_terminal=True)
    assert loads == [] and again == first
    parent_notify.cancel_registration(reg["eventId"], "test cancel")
    changed = parent_notify.iter_registrations(include_terminal=True)
    assert loads and changed[0]["state"] == "cancelled"
    assert parent_notify.iter_registrations() == []


def test_daemon_prunes_periodically_and_skips_unchanged_rows(owners, monkeypatch):  # noqa: F811
    _sent(owners, monkeypatch, "loop")
    prunes, processed, ticks = [], [], []
    monkeypatch.setattr(notify_daemon, "PRUNE_INTERVAL_S", 0.0)
    monkeypatch.setattr(notify_daemon, "prune_terminal_registrations",
                        lambda: prunes.append(1))
    monkeypatch.setattr(notify_daemon, "process_registration",
                        lambda reg, **_kw: processed.append(reg["eventId"]))

    def tick(_seconds):
        ticks.append(1)
        if len(ticks) == 5:
            os.kill(os.getpid(), signal.SIGTERM)

    monkeypatch.setattr(notify_daemon.time, "sleep", tick)
    previous = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    try:
        assert notify_daemon.run() == 0
    finally:
        signal.signal(signal.SIGTERM, previous[0])
        signal.signal(signal.SIGINT, previous[1])
    assert len(ticks) == 5
    assert len(prunes) == 1 + 5  # At start, then every tick with a zero interval.
    assert len(processed) == 1  # Nothing changed after the first check.
