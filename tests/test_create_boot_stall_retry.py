"""A create retry relaunches a Claude whose first boot stalled before starting."""
from __future__ import annotations

import shlex
import sys
import time
from pathlib import Path

import pytest

from test_generation_store import A, short_root  # noqa: F401
from test_claude_native_cli import _stop_disposable_original
from ccx import constants
from ccx.errors import CreatePartialFailure
from ccx.ops import creation
from ccx.store.root import require_ccx_active


def test_create_retry_relaunches_a_claude_whose_boot_stalled(short_root, tmp_path, monkeypatch):  # noqa: F811
    repo = Path(__file__).resolve().parent.parent
    stalled_once = tmp_path / "stalled-once"
    wrapper = tmp_path / "claude-fake"
    # The first launch sits silent, like Claude at a trust prompt.
    wrapper.write_text(
        "#!/bin/sh\n"
        f"if [ ! -e {shlex.quote(str(stalled_once))} ]; then\n"
        f"  touch {shlex.quote(str(stalled_once))}; exec sleep 60\nfi\n"
        f"exec {shlex.quote(sys.executable)} {shlex.quote(str(repo / 'tests' / 'fake_claude.py'))} \"$@\"\n")
    wrapper.chmod(0o700)
    claude_home = tmp_path / "claude-home"
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    monkeypatch.setattr(constants, "CLAUDE_BIN", str(wrapper))
    from ccx.store import paths
    monkeypatch.setattr(paths, "CLAUDE_HOME", claude_home)
    for name, value in {"CCX_ROOT": str(short_root), "CCX_CLAUDE_BIN": str(wrapper),
                        "CCX_SPAWN_SCOPE": "0", "CCX_BOOT_TIMEOUT_S": "2",
                        "CLAUDE_CONFIG_DIR": str(claude_home), "FAKE_MODE": "",
                        "FAKE_LOG": str(tmp_path / "fake-input.log"),
                        "FAKE_NATIVE_SESSION_METADATA": "1",
                        "PYTHONPATH": str(repo)}.items():
        monkeypatch.setenv(name, value)
    for name in ("CCX_SELF_SHORT", "CCX_SELF_WORKER_ID", "CCX_SELF_ENGINE"):
        monkeypatch.delenv(name, raising=False)

    def create():
        return creation.create(engine="claude", cwd=str(tmp_path), worker_id=A,
                               permissions="full", start_timeout=8)

    try:
        with pytest.raises(CreatePartialFailure):
            create()
        store = require_ccx_active(short_root)
        until = time.monotonic() + 10
        while store.record(A)["lifecycle"]["state"] != "crashed" and time.monotonic() < until:
            time.sleep(.1)
        assert "boot stalled" in store.record(A)["lifecycle"]["lastError"]
        created = create()
        lifecycle = require_ccx_active(short_root).record(A)["lifecycle"]
        assert lifecycle.get("nativeStartProof"), (created, lifecycle)
    finally:
        _stop_disposable_original(short_root)
