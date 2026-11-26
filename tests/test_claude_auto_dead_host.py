"""RPC `auto` send to an idle Claude worker whose host died without a final write.

A container restart SIGKILLs the host and its Claude child: the record still
says idle and the socket file stays behind. `auto` must revive it like
`new_turn_only` does, and must leave a live host alone.
"""
from __future__ import annotations
import os
import signal
import time
from pathlib import Path
from ccx import CcxClient
from ccx.store.liveness import owned_pid_alive
from ccx.store.root import require_ccx_active
from test_generation_store import A, short_root  # noqa: F401
from test_create_cross_surface import _deadline_fake_claude, _first_wait_original_claude_ready
from test_claude_native_cli import _stop_disposable_original


def _rpc(store, op, request_id, **params):
    from ccx.rpc.local_rpc import dispatch_full_uuid
    return dispatch_full_uuid({"protocol_version": 2, "request_id": request_id,
                               "op": op, "params": params, "timeout_ms": 30000}, store)


def _settled(store, delivery_id, seconds=20):
    deadline = time.monotonic() + seconds
    while True:
        reply = _rpc(store, "turn.reconcile", f"rec-{time.monotonic_ns()}",
                     target=f"claude:{A}", delivery_id=delivery_id)
        assert reply["ok"], reply
        delivery = reply["result"]["delivery"]
        if delivery["status"] == "settled" or time.monotonic() > deadline:
            return delivery
        time.sleep(.1)


def _ready_worker(short_root, tmp_path, monkeypatch):
    launches = _deadline_fake_claude(short_root, tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_HOOKS_VIA_SETTINGS", "1")
    store = require_ccx_active(short_root)
    assert _first_wait_original_claude_ready(tmp_path, A).worker_id == A
    sent = _rpc(store, "turn.send", "warm", target=f"claude:{A}",
                delivery_id="warm", mode="new_turn_only", text="first turn")
    assert sent["ok"], sent
    assert _settled(store, "warm")["status"] == "settled"
    return store, launches


def test_auto_send_revives_idle_worker_whose_host_was_killed(short_root, tmp_path, monkeypatch):
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    try:
        lc = store.record(A)["lifecycle"]
        assert lc["state"] == "idle"
        sock = next(Path(short_root, "run").glob(f"{A}*.sock"))
        for pid, start in ((lc["hostPid"], lc["hostStart"]), (lc["workerPid"], lc["workerStart"])):
            os.kill(pid, signal.SIGKILL)  # this test's own fake host and child
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline and owned_pid_alive(lc["hostPid"], lc["hostStart"]):
            time.sleep(.04)
        assert not owned_pid_alive(lc["hostPid"], lc["hostStart"])
        assert store.record(A)["lifecycle"]["state"] == "idle" and sock.exists()
        before = launches.read_text().count("provider-start")

        sent = _rpc(store, "turn.send", "after-restart", target=f"claude:{A}",
                    delivery_id="agent-message:after-restart", mode="auto",
                    text="message after restart")

        assert sent["ok"], sent
        assert sent["result"]["delivery"]["route"] == "new_turn"
        done = _settled(store, "agent-message:after-restart")
        assert done["status"] == "settled" and done["placement"] == "new_turn"
        revived = store.record(A)["lifecycle"]
        assert revived["hostPid"] != lc["hostPid"]
        assert owned_pid_alive(revived["hostPid"], revived["hostStart"])
        assert launches.read_text().count("provider-start") == before + 1
    finally:
        _stop_disposable_original(short_root)


def test_auto_send_to_live_idle_host_does_not_revive(short_root, tmp_path, monkeypatch):
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    try:
        lc = store.record(A)["lifecycle"]
        before = launches.read_text().count("provider-start")

        sent = _rpc(store, "turn.send", "live", target=f"claude:{A}",
                    delivery_id="agent-message:live", mode="auto", text="message to live host")

        assert sent["ok"], sent
        assert _settled(store, "agent-message:live")["placement"] == "new_turn"
        now = store.record(A)["lifecycle"]
        assert (now["hostPid"], now["hostStart"]) == (lc["hostPid"], lc["hostStart"])
        assert launches.read_text().count("provider-start") == before
    finally:
        _stop_disposable_original(short_root)
