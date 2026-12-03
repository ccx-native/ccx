"""ccx answers Claude's folder-trust prompt for a folder it trusted itself."""
from __future__ import annotations

import json
import shlex
import sys
from pathlib import Path

from test_create_boot_stall_retry import _create, _first_launch
from test_generation_store import A, short_root  # noqa: F401
from test_claude_simple_restart import kill_fixture
from ccx.claude.host.pty import trust_prompt_selection
from ccx.store.root import require_ccx_active

FRAMES = (Path(__file__).resolve().parent / "fixtures"
          / "claude_trust_prompt_2.1.335.bin").read_bytes()
PROMPT = shlex.quote(str(Path(__file__).resolve().parent / "fake_trust_prompt.py"))


def test_selection_follows_the_newest_marker_of_the_captured_prompt():
    assert trust_prompt_selection(FRAMES[:1435]) == "no"
    assert trust_prompt_selection(FRAMES[:1548]) == "yes"
    assert trust_prompt_selection(FRAMES[:1649]) == "no"
    assert trust_prompt_selection(b"") is None
    # A marker drawn after the prompt (the new session's input) is not a choice.
    assert trust_prompt_selection(FRAMES[:1548] + "\r\n❯ Try".encode()) is None


def _launch_with_trust_prompt(tmp_path, monkeypatch, root):
    _first_launch(tmp_path, monkeypatch, root,
                  f"exec {shlex.quote(sys.executable)} {PROMPT} \"$@\"", 60)
    monkeypatch.setenv("FAKE_TRUST_LOG", str(tmp_path / "trust-keys.log"))
    # The host must read the profile this test process writes trust into.
    from ccx.claude import settings
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(settings.CLAUDE_DOTFILE.parent))
    monkeypatch.chdir(tmp_path)


def test_create_answers_the_trust_prompt_for_a_folder_ccx_trusted(
        short_root, tmp_path, monkeypatch):  # noqa: F811
    _launch_with_trust_prompt(tmp_path, monkeypatch, short_root)
    try:
        _create(15)
        store = require_ccx_active(short_root)
        assert store.native_activation(A)["state"] == "confirmed"
        keys = (tmp_path / "trust-keys.log").read_bytes().split(b"\n")
        assert keys[-2:] == [b"\r", b""] and b"\x1b[B" in keys
    finally:
        kill_fixture(require_ccx_active(short_root))


def test_prompt_for_a_folder_ccx_did_not_trust_is_left_alone(
        short_root, tmp_path, monkeypatch):  # noqa: F811
    _launch_with_trust_prompt(tmp_path, monkeypatch, short_root)
    from ccx.claude import settings
    monkeypatch.setattr(settings, "ensure_trusted_paths", lambda *a, **k: False)
    try:
        import pytest
        from ccx.errors import CreatePartialFailure
        with pytest.raises(CreatePartialFailure):
            _create(5)
        assert not (tmp_path / "trust-keys.log").exists()
    finally:
        kill_fixture(require_ccx_active(short_root))
