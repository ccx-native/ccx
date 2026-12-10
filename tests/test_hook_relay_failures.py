"""A hook that never reaches the host leaves a reason behind for a boot stall."""
from __future__ import annotations

import io
import json
from types import SimpleNamespace

import pytest

from ccx import constants
import ccx.claude.host.hooks as H_hooks
from ccx.claude.host import session as H
from ccx.constants import SELF_ENGINE_ENV, SELF_WORKER_ID_ENV
from ccx.ops.creation_steps import prepare_worker
from ccx.store.root import require_ccx_active
from test_generation_store import A, fixture_root


@pytest.fixture
def store(tmp_path, monkeypatch):
    root = fixture_root(tmp_path)
    monkeypatch.setattr(constants, "CCX_ROOT", root)
    store = require_ccx_active(root)
    prepare_worker(store, engine="claude", cwd=str(tmp_path), worker_id=A)
    monkeypatch.setenv(SELF_WORKER_ID_ENV, A)
    monkeypatch.setenv(SELF_ENGINE_ENV, "claude")
    return store


def _relay(monkeypatch, capsys, event, session_id):
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({
        "hook_event_name": event, "session_id": session_id,
    })))
    H_hooks.cmd_hooks_relay(SimpleNamespace(short=A, event=event))
    # The relay never fails Claude, whatever happened to the hook.
    assert capsys.readouterr().out == "{}\n"


def _note(store):
    try:
        return store.read_worker_sidecar(A, "hook-relay.json")
    except FileNotFoundError:
        return None


def test_relay_notes_a_session_start_it_refuses(store, monkeypatch, capsys):
    sent = []
    monkeypatch.setattr(H_hooks, "_host_rpc", lambda *a, **k: sent.append(a))
    _relay(monkeypatch, capsys, "SessionStart", "someone-elses-session")
    note = _note(store)
    assert note["event"] == "SessionStart"
    assert note["reason"].startswith("relay refused the hook: hook session")
    assert note["sessionId"] == "someone-elses-session"
    assert not sent


def test_relay_notes_a_hook_from_a_process_without_the_worker_identity(
        store, monkeypatch, capsys):
    monkeypatch.setenv(SELF_WORKER_ID_ENV, "not-this-worker")
    monkeypatch.setattr(H_hooks, "_host_rpc", lambda *a, **k: {"ok": True})
    _relay(monkeypatch, capsys, "Stop", store.record(A)["native"]["sessionId"])
    assert "does not carry this worker's identity" in _note(store)["reason"]


def test_relay_notes_a_host_refusal(store, monkeypatch, capsys):
    monkeypatch.setattr(H_hooks, "_host_rpc", lambda *a, **k: {
        "ok": False, "error": "native hook owner/source attestation failed: x"})
    _relay(monkeypatch, capsys, "SessionStart", store.record(A)["native"]["sessionId"])
    assert _note(store)["reason"] == (
        "host refused the hook: native hook owner/source attestation failed: x")


def test_relay_notes_an_unreachable_host(store, monkeypatch, capsys):
    def unreachable(*a, **k):
        raise ConnectionRefusedError("no host")
    monkeypatch.setattr(H_hooks, "_host_rpc", unreachable)
    _relay(monkeypatch, capsys, "SessionStart", store.record(A)["native"]["sessionId"])
    assert _note(store)["reason"] == "host unreachable (ConnectionRefusedError: no host)"


@pytest.mark.parametrize("reply", [{"ok": True}, None])
def test_delivered_and_brief_hooks_leave_no_note(store, monkeypatch, capsys, reply):
    def rpc(*a, **k):
        if reply is None:
            raise TimeoutError("old host never answers Notification")
        return reply
    monkeypatch.setattr(H_hooks, "_host_rpc", rpc)
    event = "SessionStart" if reply else "Notification"
    _relay(monkeypatch, capsys, event, store.record(A)["native"]["sessionId"])
    assert _note(store) is None


def test_boot_stall_reason_quotes_the_dropped_hook_and_the_screen():
    base = H.should_fail_boot({"current": H.S.BOOTING, "since": 0.0}, 100.0, 90.0)
    assert base == "boot stalled: no SessionStart within 90s"
    reason = H.boot_stall_reason(
        base,
        hook_failure={"event": "SessionStart", "reason": "host unreachable (x)"},
        screen="Do you trust the files in this folder?",
    )
    assert reason == (
        "boot stalled: no SessionStart within 90s; "
        "SessionStart was dropped: host unreachable (x); "
        "screen: Do you trust the files in this folder?")
    assert H.boot_stall_reason(base, hook_failure=None, screen=None) == (
        base + "; no hook failure was recorded and Claude drew no text")


@pytest.mark.parametrize("event,data,timeout", [
    ("SessionStart", {}, constants.HOOK_RELAY_RETRY_S),
    ("Stop", {"agent_id": "a1"}, constants.BOUNDARY_SEND_ACK_S + 2.0),
    ("Notification", {}, 1.0),
])
def test_parent_hook_waits_out_a_booting_host(store, monkeypatch, capsys, event, data, timeout):
    # A booting host reads its socket only after startup; a relay that gave up
    # earlier has exited, and the host refuses a hook from a dead peer.
    seen = []
    monkeypatch.setattr(H_hooks, "_host_rpc", lambda *a, **k: seen.append(k) or {"ok": True})
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({
        "hook_event_name": event, "session_id": store.record(A)["native"]["sessionId"], **data,
    })))
    H_hooks.cmd_hooks_relay(SimpleNamespace(short=A, event=event))
    capsys.readouterr()
    assert seen and seen[-1]["timeout"] == timeout


def test_receipt_inventory_resolves_the_store_once(store, monkeypatch):
    # A long-lived worker keeps a month of receipts; resolving the store for
    # every row made its host start take seconds.
    import ccx.claude.delivery as D
    for n in range(5):
        D.prepare(A, f"d{n}", f"message {n}", mode="steer_only")
    calls = []
    real = D._store
    monkeypatch.setattr(D, "_store", lambda: calls.append(1) or real())
    assert sorted(r["deliveryId"] for r in D.iter_receipts(A)) == [f"d{n}" for n in range(5)]
    assert len(calls) == 1
