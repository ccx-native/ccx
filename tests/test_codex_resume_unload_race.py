"""A send's resume must not fail on a Worker that an idle unload is removing."""
from __future__ import annotations

import threading
import time
from types import SimpleNamespace

from ccx.codex.daemon import daemon as codexd
from ccx.codex.daemon import native

W = "d328d92c-0000-4000-8000-000000000001"


def _worker(*, in_registry_of=None, teardown=False):
    worker = SimpleNamespace(
        teardown_claimed=teardown, last_activity=0.0,
        kill_intent=threading.Event(), killed=threading.Event(),
        operation_lock=threading.Lock(), load_lock=threading.Lock(),
        lock=threading.RLock(), record={"lifecycle": {"state": "idle-killed"}},
    )
    if in_registry_of is not None:
        in_registry_of.workers[W] = worker
    return worker


def test_load_waits_for_a_leaving_worker_and_adopts_a_fresh_one(monkeypatch):
    daemon = codexd.CodexDaemon()
    leaving = _worker(in_registry_of=daemon, teardown=True)
    fresh = _worker()
    adoptions = []

    def adopt(handle, *, read_timeout):
        adoptions.append(handle)
        with daemon.lock:
            if daemon.workers.get(W) is None:
                daemon.workers[W] = fresh
            return daemon.workers[W]

    monkeypatch.setattr(daemon, "_adopt_original_native_worker", adopt)

    def finish_teardown():
        time.sleep(0.15)
        with daemon.lock:
            del daemon.workers[W]

    threading.Thread(target=finish_teardown).start()
    started = time.monotonic()
    assert native._adopt_for_load(daemon, f"codex:{W}", W, 5.) is fresh
    assert len(adoptions) >= 2
    assert fresh.last_activity >= started  # the janitor's grace restarts
    assert leaving.last_activity == 0.0


def test_adoption_gives_up_at_the_budget(monkeypatch):
    daemon = codexd.CodexDaemon()
    stuck = _worker(in_registry_of=daemon, teardown=True)
    monkeypatch.setattr(daemon, "_adopt_original_native_worker",
                        lambda handle, *, read_timeout: stuck)
    assert native._adopt_for_load(daemon, f"codex:{W}", W, 0.2) is stuck


def _load_through(monkeypatch, worker, daemon):
    daemon._uuid_store = SimpleNamespace(authorize_native_action=lambda *a: None)
    monkeypatch.setattr(native, "_adopt_for_load", lambda *a: worker)
    monkeypatch.setattr(native, "_release_terminal_send_start", lambda *a: None)
    abandoned = []
    monkeypatch.setattr(native.daemon_release, "_abandon_killed_load",
                        lambda d, w: abandoned.append(w))
    return native._load_original_native_worker(daemon, W, 5.), abandoned


def test_an_unloaded_worker_is_not_recorded_as_killed(monkeypatch):
    daemon = codexd.CodexDaemon()
    gone = _worker()  # an idle unload took it out of the registry
    result, abandoned = _load_through(monkeypatch, gone, daemon)
    assert result == {"ok": False, "error": "original Codex Worker unloaded during resume"}
    assert abandoned == []


def test_a_killed_worker_is_still_finished_as_killed(monkeypatch):
    daemon = codexd.CodexDaemon()
    killed = _worker(in_registry_of=daemon)
    killed.kill_intent.set()
    result, abandoned = _load_through(monkeypatch, killed, daemon)
    assert result == {"ok": False, "error": "original Codex Worker is being killed"}
    assert abandoned == [killed]
