"""A Claude delivery CCX can't confirm is released instead of blocking sends.

Claude Code may rewrite a prompt in ways CCX can't match. The worker then
refused every later send until `ccx kill`. Once it is idle, the unconfirmed
delivery ends as unknown and the next send goes through.
"""
from __future__ import annotations
import json
import time
from pathlib import Path
from test_generation_store import A, short_root  # noqa: F401
from test_claude_auto_dead_host import _rpc, _ready_worker, _settled
from test_claude_native_cli import _stop_disposable_original


def _events(root):
    path = next(Path(root).glob(f"identity/generations/*/workers/claude/{A}/events.ndjson"))
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_unmatched_prompt_is_released_and_the_next_send_goes_through(
        short_root, tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_MODE", "rewrite_prompt")
    store, _launches = _ready_worker(short_root, tmp_path, monkeypatch)
    try:
        sent = _rpc(store, "turn.send", "rewritten", target=f"claude:{A}",
                    delivery_id="rewritten", mode="new_turn_only",
                    text="please [rewrite-me] now")
        assert sent["ok"], sent

        # Once Claude has started a turn with other text, a send is refused
        # and told why.
        message = ""
        deadline = time.monotonic() + 5
        while "can't tell whether" not in message and time.monotonic() < deadline:
            token = f"early-{time.monotonic_ns()}"
            reply = _rpc(store, "turn.send", token, target=f"claude:{A}",
                         delivery_id=token, mode="new_turn_only", text="too early")
            message = str((reply.get("result") or {}).get("delivery"))
            time.sleep(.1)
        assert "CCX releases it a few seconds after the worker is idle" in message

        released = _settled(store, "rewritten", seconds=15)
        assert released["status"] == "unknown"
        assert released["recommended_action"] == "none"
        assert any(e["type"] == "semantic_released" and e["delivery_id"] == "rewritten"
                   for e in _events(short_root))

        nxt = _rpc(store, "turn.send", "next", target=f"claude:{A}",
                   delivery_id="next", mode="new_turn_only", text="next message")
        assert nxt["ok"], nxt
        done = _settled(store, "next")
        assert done["status"] == "settled" and done["placement"] == "new_turn"
    finally:
        _stop_disposable_original(short_root)
