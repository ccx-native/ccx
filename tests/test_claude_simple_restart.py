"""Crash windows of the one durable operation, on disposable fake hosts."""
from __future__ import annotations

import json
import os
import signal
import time
from pathlib import Path

import pytest

from ccx.claude import delivery as cd
from ccx.ops.send import send_turn
from ccx.ops.wait import reconcile_turn
from ccx.store.liveness import owned_pid_alive
from ccx.store.root import NativeEffectIndeterminate
from ccx.store.paths import events_ndjson_path
from test_claude_auto_dead_host import _ready_worker, _rpc, _settled
from test_claude_native_cli import _stop_disposable_original
from test_generation_store import A, short_root  # noqa: F401


HANDLE = f"claude:{A}"


def eventually(fn, predicate=bool, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = fn()
        if predicate(value):
            return value
        time.sleep(.05)
    pytest.fail("fake-host condition did not arrive")


def kill_fixture(store):
    lc = store.record(A)["lifecycle"]
    for key, start in (("hostPid", "hostStart"), ("workerPid", "workerStart")):
        pid = lc.get(key)
        if owned_pid_alive(pid, lc.get(start)):
            os.kill(pid, signal.SIGKILL)
    eventually(lambda: all(not owned_pid_alive(lc.get(key), lc.get(start))
                           for key, start in (("hostPid", "hostStart"),
                                              ("workerPid", "workerStart"))))
    return lc


def prepare_without_admission(store, token, prompt, *, charge=False):
    """Simulate a caller crash after its durable global IPC fence."""
    def lost(*args):
        if charge:
            # Simulate the host dying after charging, before the first byte.
            rec = store.record(A)
            st = Path(rec["transcript"]).stat()
            cd.mark_owned(HANDLE, token, route="new_turn")
            cd.mark_attempt(HANDLE, token, expected_attempts=0, boundary={
                "sessionId": rec["native"]["sessionId"], "transcript": rec["transcript"],
                "device": st.st_dev, "inode": st.st_ino, "offset": st.st_size,
                "hostEpoch": "before-paste-crash", "matchText": prompt, "imageCount": 0,
            })
        raise TimeoutError("synthetic lost admission")
    with pytest.raises(NativeEffectIndeterminate):
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto", _native_submit=lost)
    assert store.read_receipt(A, "claude-delivery", token)["state"] == "submitted-unknown"


def test_same_id_lost_admission_reattaches_once(short_root, tmp_path, monkeypatch):
    log = tmp_path / "input.log"
    monkeypatch.setenv("FAKE_LOG", str(log))
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    token, prompt = "lost-admit", "reattach before ownership"
    try:
        prepare_without_admission(store, token, prompt)
        assert cd.read_receipt(A, token)["state"] == "prepared"
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto", timeout=10)
        assert _settled(store, token)["status"] == "settled"
        result = cd.read_receipt(A, token)
        assert result["attempts"] == 1
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto")
        assert log.read_bytes().count(prompt.encode()) == 1
        assert cd.read_receipt(A, token) == result
        assert launches.read_text().splitlines() == ["provider-start"]
    finally:
        _stop_disposable_original(short_root)


def test_crash_after_attempt_charge_before_paste_spends_remaining_attempt(short_root, tmp_path, monkeypatch):
    log = tmp_path / "input.log"
    monkeypatch.setenv("FAKE_LOG", str(log))
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    token, prompt = "charged-not-written", "resume the charged original"
    try:
        prepare_without_admission(store, token, prompt, charge=True)
        assert cd.read_receipt(A, token)["attempts"] == 1
        old = kill_fixture(store)
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto", timeout=15)
        assert _settled(store, token, seconds=48)["status"] == "settled"
        row = cd.read_receipt(A, token)
        assert row["attempts"] == 2 and row["state"] == "accepted"
        assert log.read_bytes().count(prompt.encode()) == 1
        assert store.record(A)["lifecycle"]["hostPid"] != old["hostPid"]
        assert launches.read_text().splitlines() == ["provider-start"] * 2
    finally:
        _stop_disposable_original(short_root)


@pytest.mark.parametrize("placed", [False, True])
def test_restart_after_enter_scans_original_row_before_retry(short_root, tmp_path, monkeypatch, placed):
    log = tmp_path / "input.log"
    gate = tmp_path / "crash-gate"
    gate.mkdir()
    token, prompt = "crash-after-enter", "recover exactly this input"
    monkeypatch.setenv("FAKE_LOG", str(log))
    monkeypatch.setenv("FAKE_DELIVERY_CRASH_GATE", str(gate))
    monkeypatch.setenv("FAKE_DELIVERY_CRASH_TEXT", prompt)
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    try:
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto")
        eventually(lambda: (gate / "enter-seen").exists())
        row = cd.read_receipt(A, token)
        assert row["state"] == "owned" and row["attempts"] == 1
        starts = [json.loads(line) for line in events_ndjson_path(A).read_text().splitlines()]
        ref = next(event["turn_ref"] for event in starts
                   if event.get("type") == "turn_start" and event.get("delivery_id") == token)
        if placed:
            lc = store.record(A)["lifecycle"]
            assert owned_pid_alive(lc["hostPid"], lc["hostStart"])
            os.kill(lc["hostPid"], signal.SIGSTOP)
            (gate / "allow-row").touch()
            eventually(lambda: (gate / "row-seen").exists())
        kill_fixture(store)
        monkeypatch.delenv("FAKE_DELIVERY_CRASH_GATE")
        monkeypatch.delenv("FAKE_DELIVERY_CRASH_TEXT")
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto", timeout=15)
        if placed:
            view = reconcile_turn(HANDLE, delivery_id=token)
            assert view["status"] == "accepted" and view["turn_ref"] == ref
            assert cd.read_receipt(A, token)["attempts"] == 1
            assert launches.read_text().splitlines() == ["provider-start"]
        else:
            assert _settled(store, token, seconds=48)["status"] == "settled"
            assert cd.read_receipt(A, token)["attempts"] == 2
        assert log.read_bytes().count(prompt.encode()) == (1 if placed else 2)
        send_turn(HANDLE, "next input", delivery_id="next", mode="auto", timeout=15)
        assert _settled(store, "next")["status"] == "settled"
    finally:
        _stop_disposable_original(short_root)


@pytest.mark.parametrize("explicit_kill", [False, True])
def test_stopped_unplaced_delivery_closes_without_native_replay(short_root, tmp_path, monkeypatch, explicit_kill):
    log = tmp_path / "input.log"
    monkeypatch.setenv("FAKE_LOG", str(log))
    store, launches = _ready_worker(short_root, tmp_path, monkeypatch)
    token, prompt = "stopped-unplaced", "never replay this prompt"
    try:
        prepare_without_admission(store, token, prompt, charge=True)
        kill_fixture(store)
        if explicit_kill:
            reply = _rpc(store, "worker.kill", "kill", target=HANDLE)
            assert reply["ok"], reply
        else:
            row = cd.read_receipt(A, token)
            row["deadlineAtMs"] = cd.now_ms() - 1
            cd._write(A, token, row)
        view = reconcile_turn(HANDLE, delivery_id=token)
        assert view["status"] == "rejected" and view["pending"] is False
        assert view["delivery"]["may_have_run"]
        assert cd.read_receipt(A, token)["state"] == "failed"
        assert log.read_bytes().count(prompt.encode()) == 0
        assert launches.read_text().splitlines() == ["provider-start"]
        send_turn(HANDLE, prompt, delivery_id=token, mode="auto", timeout=15)
        assert launches.read_text().splitlines() == ["provider-start"]
        send_turn(HANDLE, "next after failure", delivery_id="next", mode="auto", timeout=15)
        assert _settled(store, "next")["status"] == "settled"
    finally:
        _stop_disposable_original(short_root)
