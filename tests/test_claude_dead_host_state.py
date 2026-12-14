"""A Claude host killed without its final write must not leave a busy worker."""
from __future__ import annotations

import json
import os
import signal
import time

import pytest

from ccx import CcxClient, WorkerClient, constants
from ccx.claude import delivery
from ccx.cli import main as cli
from ccx.errors import SessionUnavailable
from ccx.ops.common import recorded_inspector
from ccx.store import liveness
from ccx.store.paths import record_path
from ccx.store.root import require_ccx_active
from test_claude_auto_dead_host import _ready_worker, _rpc, _settled
from test_claude_native_cli import _stop_disposable_original
from test_generation_store import A, add_worker, short_root  # noqa: F401

HANDLE = f"claude:{A}"


@pytest.fixture
def worker(short_root, tmp_path, monkeypatch):
    try:
        yield _ready_worker(short_root, tmp_path, monkeypatch)
    finally:
        _stop_disposable_original(short_root)


def _kill_host(store):
    lc = store.record(A)["lifecycle"]
    for key in ("host", "worker"):
        pid, start = lc[key + "Pid"], lc[key + "Start"]
        if liveness.owned_pid_alive(pid, start):
            os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 3
    while liveness.owned_process(lc["hostPid"], lc["hostStart"]) != "dead":
        assert time.monotonic() < deadline
        time.sleep(.04)
    assert store.record(A)["lifecycle"] == lc
    return lc


def _busy(store):
    store.mutate_record(A, patches={"lifecycle.state": "busy",
                                    "lifecycle.activeTurnId": "t-crashed"})


def test_crash_is_visible_on_every_read_and_send_recovers(worker, capsys):
    store, launches = worker
    client = WorkerClient()
    _busy(store)
    # Populate this client's inventory cache while the host is still alive.
    for _ in range(2):
        row, = client.list()["workers"]
        assert row["state"] == "busy" and row["loaded"] is True
    lc = _kill_host(store)
    path = record_path(A)
    before = path.read_bytes(), path.stat().st_mtime_ns
    starts = launches.read_text().count("provider-start")

    status = client.status(HANDLE)
    listed, = client.list(state="failed")["workers"]
    assert client.list(state="busy")["workers"] == []
    cli._main(["list", "--json"])
    cli_row, = json.loads(capsys.readouterr().out)
    cli._main(["peek", HANDLE, "--status", "--json"])
    peek, = json.loads(capsys.readouterr().out)["statuses"]
    cli._main(["peek", HANDLE, "--json"])
    assert json.loads(capsys.readouterr().out)["state"] == "failed"
    inspected = _rpc(store, "worker.inspect", "inspect", target=HANDLE)
    assert inspected["ok"], inspected
    view = inspected["result"]["worker_view"]
    events = client.events(HANDLE, tail=0)
    for row in (status, listed, cli_row, peek, view, events):
        assert (row["state"], row["native_state"]) == ("failed", "crashed")
        assert row["state_source"] == "derived"
        if row is not events:
            assert row["loaded"] is False
    assert status["host"] == peek["host_status"] == "dead"
    for row in (client.recap([HANDLE])["workers"][0], client.wait(A, timeout=0)):
        assert (row["state"], row["native_state"]) == ("failed", "crashed")
    for row in (client.context(A), recorded_inspector(store, HANDLE)["state"]):
        assert row["state"] == row["native_state"] == "crashed"
    claude = CcxClient()
    assert claude.peek(A).state == claude.list()[0].state == claude.context(A).state == "crashed"
    assert claude.delivery_status(A, "warm").state == "crashed"
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before

    # The dashboard chooses steer only for a busy native state.
    send = client.steer if status["native_state"] == "busy" else client.send
    sent = send(HANDLE, "after crash", delivery_id="after-crash", timeout=30)
    assert sent["settled"] and sent["delivery_status"] == "settled"
    assert store.record(A)["lifecycle"]["hostPid"] != lc["hostPid"]
    assert launches.read_text().count("provider-start") == starts + 1
    assert client.status(HANDLE)["state"] == "idle"


def test_dead_host_steer_refused_before_any_delivery(worker):
    store, launches = worker
    _busy(store)
    _kill_host(store)
    before = store.record(A), launches.read_text()
    with pytest.raises(SessionUnavailable, match="no running turn to steer") as exc:
        WorkerClient().steer(HANDLE, "lost turn", delivery_id="py-steer", wait=False)
    assert exc.value.reason == "host_dead"
    reply = _rpc(store, "turn.deliver", "steer", target=HANDLE, delivery_id="rpc-steer",
                 mode="steer_only", text="lost turn")
    assert not reply["ok"]
    assert reply["error"]["code"] == "unavailable"
    assert reply["error"]["details"]["reason"] == "host_dead"
    assert "send it as a new message" in reply["error"]["message"]
    for token in ("py-steer", "rpc-steer"):
        assert delivery.read_receipt(HANDLE, token) is None
        assert store.read_receipt(HANDLE, "claude-delivery", token) is None
    assert (store.record(A), launches.read_text()) == before


def test_idle_host_loss(worker):
    store, _ = worker
    _kill_host(store)
    client = WorkerClient()
    status = client.status(HANDLE)
    assert (status["state"], status["native_state"], status["loaded"]) == ("stopped", "dead", False)
    for row in (client.context(A), recorded_inspector(store, HANDLE)["state"]):
        assert row["state"] == row["native_state"] == "dead"


def test_auto_still_revives_after_busy_host_loss(worker):
    store, _ = worker
    _busy(store)
    _kill_host(store)
    sent = _rpc(store, "turn.send", "auto", target=HANDLE, delivery_id="auto-after-crash",
                mode="auto", text="auto after crash")
    assert sent["ok"], sent
    assert _settled(store, "auto-after-crash")["status"] == "settled"


@pytest.mark.parametrize("state", ["booting", "resuming", "waiting", "busy"])
def test_only_proven_host_loss_changes_state(short_root, monkeypatch, state):
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    add_worker(short_root, A, "claude")
    store = require_ccx_active(short_root)
    client = WorkerClient()
    pid = os.getpid()
    start = liveness.proc_start_token(pid)
    assert start
    if state == "waiting":
        store.mutate_record(A, patches={"waitingFor": {"id": "request", "tool": "AskUserQuestion"}})
    for token, loaded in ((start, True), (None, None), ("another-start", False)):
        store.mutate_record(A, patches={"lifecycle.state": state, "lifecycle.hostPid": pid,
                                        "lifecycle.hostStart": token})
        status = client.status(A)
        assert status["loaded"] is loaded
        if state == "waiting":
            assert (status["pending_input"] is None) == (loaded is False)
        if loaded is False:
            assert (status["state"], status["native_state"]) == ("failed", "crashed")
        else:
            assert status["native_state"] == state and status["state_source"] == "recorded"


def test_probe_once_per_live_read_and_never_for_terminal_records(short_root, monkeypatch):
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    add_worker(short_root, A, "claude")
    store = require_ccx_active(short_root)
    pid = os.getpid()
    start = liveness.proc_start_token(pid)
    store.mutate_record(A, patches={"backgroundTaskSummary": {"runningCount": 0},
                                    "lifecycle.state": "busy", "lifecycle.hostPid": pid,
                                    "lifecycle.hostStart": start})
    client = WorkerClient()
    probes = []
    original = liveness.owned_process

    def counted(pid, token):
        probes.append((pid, token))
        return original(pid, token)

    monkeypatch.setattr(liveness, "owned_process", counted)
    assert client.status(A)["loaded"] is True
    assert client.list()["workers"][0]["state"] == "busy"
    inspected = _rpc(store, "worker.inspect", "live", target=HANDLE)
    assert inspected["ok"], inspected
    view = inspected["result"]["worker_view"]
    assert view["state"] == "busy" and view["loaded"] is None
    assert probes == [(pid, start)] * 3

    store.mutate_record(A, patches={"lifecycle.state": "crashed"})
    assert client.status(A)["state_source"] == "recorded"
    assert client.list()["workers"][0]["state"] == "failed"
    assert len(probes) == 3


def test_unverified_connection_alone_does_not_prove_host_dead(short_root, monkeypatch):
    from ccx.rpc import rpc
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    add_worker(short_root, A, "claude", confirmed=True)
    store = require_ccx_active(short_root)
    store.mutate_record(A, patches={"lifecycle.state": "busy", "lifecycle.hostPid": os.getpid(),
                                    "lifecycle.hostStart": None})
    monkeypatch.setattr(rpc, "_rpc", lambda *a, **kw: {"ok": False, "error": "unreachable"})
    with pytest.raises(SessionUnavailable, match="could not be verified") as exc:
        WorkerClient().steer(HANDLE, "uncertain", delivery_id="unproven", wait=False)
    assert exc.value.reason is None
    assert delivery.read_receipt(HANDLE, "unproven") is None
