"""The actual PTY loop retries at most once, then releases the input slot."""
from __future__ import annotations

import json
import time
from pathlib import Path

from ccx.claude import delivery as cd
from test_generation_store import A, short_root  # noqa: F401
from test_claude_auto_dead_host import _rpc, _ready_worker, _settled
from test_claude_native_cli import _stop_disposable_original


def _events(root):
    path = next(Path(root).glob(f"identity/generations/*/workers/claude/{A}/events.ndjson"))
    return [json.loads(line) for line in path.read_text().splitlines()]


def _event_seen(root, kind, token, seconds=10):
    """The host writes the receipt before it broadcasts the event."""
    until = time.monotonic() + seconds
    while not any(e["type"] == kind and e["delivery_id"] == token for e in _events(root)):
        if time.monotonic() > until:
            return False
        time.sleep(.1)
    return True


def _terminal(store, token, seconds=85):
    until = time.monotonic() + seconds
    while True:
        reply = _rpc(store, "turn.reconcile", f"rec-{time.monotonic_ns()}",
                     target=f"claude:{A}", delivery_id=token)
        assert reply["ok"], reply
        result = reply["result"]["delivery"]
        if result["status"] in {"settled", "rejected"} or time.monotonic() > until:
            return result
        time.sleep(.2)


def test_ignored_enter_is_retried_and_second_miss_releases_slot(short_root, tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MODE", "prefilled_editor")
    store, _ = _ready_worker(short_root, tmp_path, monkeypatch)
    handle = f"claude:{A}"
    try:
        for token, prompt, expected in (
            ("once", "[ignore-enter-once] retry me", "settled"),
            ("twice", "[ignore-enter-twice] release me", "rejected"),
        ):
            sent = _rpc(store, "turn.send", token, target=handle, delivery_id=token,
                        mode="new_turn_only", text=prompt)
            assert sent["ok"], sent
            result = _terminal(store, token)
            assert result["status"] == expected, result
            row = cd.read_receipt(handle, token)
            assert row["attempts"] == 2, row
            if expected == "rejected":
                assert row["state"] == "failed"
                assert result["recommended_action"] == "none"
                assert row["rejectionCode"] == "delivery-failed"
                assert "may have run" in row["rejectionMessage"]
                assert _event_seen(short_root, "semantic_failed", token)
            replay = _rpc(store, "turn.send", token + "-replay", target=handle,
                          delivery_id=token, mode="new_turn_only", text=prompt)
            assert replay["ok"], replay
            assert cd.read_receipt(handle, token)["attempts"] == 2
        nxt = _rpc(store, "turn.send", "next", target=handle, delivery_id="next",
                   mode="new_turn_only", text="next message")
        assert nxt["ok"], nxt
        done = _settled(store, "next")
        assert done["status"] == "settled" and done["placement"] == "new_turn"
    finally:
        _stop_disposable_original(short_root)


def test_hook_without_a_recognized_row_fails_once_instead_of_pasting_again(
        short_root, tmp_path, monkeypatch):
    """A Claude transcript format change must not make every send run twice."""
    store, _ = _ready_worker(short_root, tmp_path, monkeypatch)
    handle = f"claude:{A}"
    try:
        sent = _rpc(store, "turn.send", "fmt", target=handle, delivery_id="fmt",
                    mode="new_turn_only", text="[future-row] format changed prompt")
        assert sent["ok"], sent
        result = _terminal(store, "fmt")
        assert result["status"] == "rejected", result
        row = cd.read_receipt(handle, "fmt")
        assert row["state"] == "failed" and row["attempts"] == 1, row
        assert row["rejectionCode"] == "delivery-failed" and row["maybeWritten"]
        assert any(e["type"] == "semantic_matcher_unmatched" and e["delivery_id"] == "fmt"
                   for e in _events(short_root))
    finally:
        _stop_disposable_original(short_root)
