"""Explicit kill and recovery share a lifetime lock, with no second journal."""
from __future__ import annotations

import fcntl
import time

import pytest

from ccx.claude import delivery as cd
from ccx.errors import SessionUnavailable
from ccx.ops import terminate
from ccx.rpc import rpc
from ccx.store.paths import respawn_lock_path
from test_generation_store import A
from test_notify_claude import owners  # noqa: F401


def _fixture(owners, monkeypatch):
    _, store = owners
    handle = f"claude:{A}"
    store.mutate_record(handle, patches={"lifecycle.state": "idle",
                                        "lifecycle.hostPid": 12345,
                                        "lifecycle.hostStart": "old-start"})
    token = "old-owned"
    cd.prepare(handle, token, "old prompt", mode="new_turn_only")
    cd.mark_owned(handle, token, route="new_turn")
    monkeypatch.setattr(terminate, "owned_process", lambda *_: "dead")
    monkeypatch.setattr(terminate, "owned_pid_alive", lambda *_: False)
    monkeypatch.setattr(rpc, "owned_process", lambda *_: "dead")
    monkeypatch.setattr(rpc, "_rpc", lambda *_a, **_kw: {"ok": False})
    from ccx.claude import delivery_recovery
    monkeypatch.setattr(delivery_recovery, "owned_process", lambda *_: "dead")
    return store, handle, token


def test_explicit_kill_holds_revive_lock_until_old_receipt_closed(owners, monkeypatch):
    store, handle, token = _fixture(owners, monkeypatch)
    from ccx.claude import delivery_recovery
    actual = delivery_recovery.recover_stopped
    checked = []
    def verify(*args, **kwargs):
        assert kwargs["killed"] and kwargs["lock_held"]
        with respawn_lock_path(A).open("a") as contender:
            with pytest.raises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
        checked.append(True)
        return actual(*args, **kwargs)
    monkeypatch.setattr(delivery_recovery, "recover_stopped", verify)
    result = terminate.confirmed_kill_uuid(store, handle, timeout=5)
    assert result["killed"] and checked
    assert cd.read_receipt(A, token)["state"] == "failed"
    # A new owner can now start; the old token is immutable.
    cd.prepare(handle, "next", "new work", mode="new_turn_only")
    cd.mark_owned(handle, "next", route="new_turn")
    assert cd.read_receipt(A, "next")["state"] == "owned"


@pytest.mark.parametrize("timeout", [0, .2])
def test_contested_revive_lock_bounds_explicit_kill(owners, monkeypatch, timeout):
    store, handle, token = _fixture(owners, monkeypatch)
    with respawn_lock_path(A).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        start = time.monotonic()
        with pytest.raises(SessionUnavailable, match="revive or teardown"):
            terminate.confirmed_kill_uuid(store, handle, timeout=timeout)
        assert time.monotonic() - start < 1
        assert cd.read_receipt(A, token)["state"] == "owned"
    assert terminate.confirmed_kill_uuid(store, handle, timeout=5)["killed"]
    assert cd.read_receipt(A, token)["state"] == "failed"


def test_reviver_holding_lock_does_not_cancel_or_reacquire(owners, monkeypatch):
    store, handle, token = _fixture(owners, monkeypatch)
    with respawn_lock_path(A).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        monkeypatch.setattr(rpc, "_acquire_respawn_lock",
                            lambda *_a, **_kw: pytest.fail("reacquired held revive lock"))
        assert terminate.confirmed_kill_uuid(
            store, handle, timeout=3, _respawn_lock_held=True)["killed"]
    assert cd.read_receipt(A, token)["state"] == "owned"
