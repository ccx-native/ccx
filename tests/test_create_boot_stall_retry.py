"""A create retry relaunches a Claude whose first launch ran nothing."""
from __future__ import annotations

import shlex
import sys
import time
from pathlib import Path

import pytest

from test_generation_store import A, short_root  # noqa: F401
from test_claude_native_cli import _stop_disposable_original
from test_claude_simple_restart import kill_fixture
from ccx import constants
from ccx.errors import CreatePartialFailure
from ccx.ops import creation
from ccx.store.root import require_ccx_active


def _first_launch(tmp_path, monkeypatch, root, first: str, boot_timeout: int):
    """A fake Claude whose first launch runs ``first`` and later launches start."""
    repo = Path(__file__).resolve().parent.parent
    marker = tmp_path / "first-launch-done"
    wrapper = tmp_path / "claude-fake"
    wrapper.write_text(
        "#!/bin/sh\n"
        f"if [ ! -e {shlex.quote(str(marker))} ]; then\n"
        f"  touch {shlex.quote(str(marker))}; {first}\nfi\n"
        f"exec {shlex.quote(sys.executable)} {shlex.quote(str(repo / 'tests' / 'fake_claude.py'))} \"$@\"\n")
    wrapper.chmod(0o700)
    claude_home = tmp_path / "claude-home"
    monkeypatch.setattr(constants, "CCX_ROOT", root)
    monkeypatch.setattr(constants, "CLAUDE_BIN", str(wrapper))
    from ccx.store import paths
    monkeypatch.setattr(paths, "CLAUDE_HOME", claude_home)
    for name, value in {"CCX_ROOT": str(root), "CCX_CLAUDE_BIN": str(wrapper),
                        "CCX_SPAWN_SCOPE": "0", "CCX_BOOT_TIMEOUT_S": str(boot_timeout),
                        "CLAUDE_CONFIG_DIR": str(claude_home), "FAKE_MODE": "",
                        "FAKE_LOG": str(tmp_path / "fake-input.log"),
                        "FAKE_NATIVE_SESSION_METADATA": "1",
                        "PYTHONPATH": str(repo)}.items():
        monkeypatch.setenv(name, value)
    for name in ("CCX_SELF_SHORT", "CCX_SELF_WORKER_ID", "CCX_SELF_ENGINE"):
        monkeypatch.delenv(name, raising=False)


def _create(timeout):
    return creation.create(engine="claude", cwd=str(Path.cwd()), worker_id=A,
                           permissions="full", start_timeout=timeout)


def _eventually(check, timeout=12):
    until = time.monotonic() + timeout
    while not check() and time.monotonic() < until:
        time.sleep(.1)
    assert check()


@pytest.mark.parametrize("ending", ["boot-stall", "host-killed", "host-lost-after-start"])
def test_create_retry_relaunches_a_claude_that_ran_nothing(short_root, tmp_path, monkeypatch,  # noqa: F811
                                                           ending):
    first, boot_timeout = {
        "boot-stall": ("exec sleep 60", 2),        # stops at a prompt, like trust
        "host-killed": ("exec sleep 60", 60),      # killed before the stall is recorded
        "host-lost-after-start": ("sleep 3", 30),  # starts after the create gave up
    }[ending]
    _first_launch(tmp_path, monkeypatch, short_root, first, boot_timeout)
    monkeypatch.chdir(tmp_path)
    try:
        with pytest.raises(CreatePartialFailure):
            _create(1.5)
        store = require_ccx_active(short_root)
        if ending == "boot-stall":
            _eventually(lambda: store.record(A)["lifecycle"]["state"] == "crashed")
        elif ending == "host-killed":
            kill_fixture(store)
        else:
            _eventually(lambda: store.record(A)["lifecycle"].get("nativeStartProof"))
            _stop_disposable_original(short_root)
        _create(8)
        assert store.native_activation(A)["state"] == "confirmed"
    finally:
        _stop_disposable_original(short_root)


def test_a_slower_retry_leaves_the_relaunched_worker_alone(short_root, tmp_path, monkeypatch):  # noqa: F811
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from ccx.claude import settings
    from test_turn_deliver import rpc
    _first_launch(tmp_path, monkeypatch, short_root, "sleep 3", 30)
    monkeypatch.chdir(tmp_path)
    store = require_ccx_active(short_root)
    paused, release = threading.Event(), threading.Event()
    trust = settings.ensure_trusted_paths

    def slow_trust(paths, **kwargs):  # The slower retry stops after deciding to relaunch.
        if threading.current_thread().name.startswith("slow"):
            paused.set()
            release.wait(25)
        return trust(paths)

    try:
        with pytest.raises(CreatePartialFailure):
            _create(1.5)
        _eventually(lambda: store.record(A)["lifecycle"].get("nativeStartProof"))
        _stop_disposable_original(short_root)
        monkeypatch.setattr(settings, "ensure_trusted_paths", slow_trust)
        with ThreadPoolExecutor(1, thread_name_prefix="slow") as pool:
            slower = pool.submit(_create, 15)
            assert paused.wait(6)
            _create(8)
            release.set()
            slower.result()
        assert store.record(A)["lifecycle"].get("nativeStartProof")
        sent = rpc(store, "turn.deliver", target="claude:" + A, text="follow-up",
                   delivery_id="after-two-retries", mode="auto", timeout_ms=4000)
        assert sent["result"]["delivery"]["status"] == "delivered", sent
    finally:
        release.set()
        _stop_disposable_original(short_root)


def test_create_that_runs_out_of_time_waiting_for_claudes_lock_stays_retryable(
        short_root, tmp_path, monkeypatch):  # noqa: F811
    from ccx.claude import settings
    _first_launch(tmp_path, monkeypatch, short_root, ":", 30)
    monkeypatch.chdir(tmp_path)
    config = tmp_path / "claude-home" / ".claude.json"
    monkeypatch.setattr(settings, "CLAUDE_DOTFILE", config)
    lock = config.with_name(".claude.json.lock")
    lock.mkdir(parents=True)  # Claude is saving its config
    try:
        with pytest.raises(CreatePartialFailure):
            creation.create(engine="claude", cwd=str(tmp_path), worker_id=A,
                            permissions="full", deadline=time.monotonic() + .8)
        store = require_ccx_active(short_root)
        assert store.native_activation(A)["state"] in {"unprepared", "prepared"}
        lock.rmdir()
        _create(8)
        assert store.native_activation(A)["state"] == "confirmed"
    finally:
        _stop_disposable_original(short_root)
