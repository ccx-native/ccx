"""A slow Codex daemon reply is a wait, never a false "may have run"."""
from __future__ import annotations

import pytest

from ccx.codex import delivery as codex_delivery
from ccx.codex import runtime
from ccx.ops.send import send_turn
from test_generation_store import A, short_root  # noqa: F401 - pytest fixture
from test_steer_codex import original_codex  # noqa: F401 - pytest fixture


@pytest.mark.parametrize("mode", ["new_turn_only", "auto"])
def test_send_waits_for_the_daemon_ack_when_its_reply_comes_too_late(
        original_codex, monkeypatch, mode):
    store, trace = original_codex
    real_rpc = runtime.daemon_rpc

    def late(message, timeout=10, **kwargs):
        reply = real_rpc(message, timeout=10, **kwargs)
        if message.get("op") != "native-send":
            return reply
        assert reply.get("accepted") is True, reply  # the daemon placed it ...
        return {"ok": False, "error": "codexd unavailable: TimeoutError",
                "transport": "inconclusive"}  # ... after the caller's budget

    monkeypatch.setattr(runtime, "daemon_rpc", late)
    token = f"late-ack-{mode}"
    result = send_turn(f"codex:{A}", "late ack", delivery_id=token, mode=mode)
    assert result["status"] == "accepted", result
    assert result["delivery"]["turn_id"]
    assert trace.read_text().count("RPC turn/start") == 1  # never resent


def test_ack_does_not_scan_every_receipt_of_the_worker(original_codex, monkeypatch):
    rows = []
    real_rows = codex_delivery._receipt_rows
    monkeypatch.setattr(codex_delivery, "_receipt_rows",
                        lambda *a, **k: rows.append(1) or real_rows(*a, **k))
    real_ack = codex_delivery.record_ack

    def ack(*args, **kwargs):
        before = len(rows)
        value = real_ack(*args, **kwargs)
        assert len(rows) == before, "record_ack read every receipt"
        return value

    monkeypatch.setattr(codex_delivery, "record_ack", ack)
    result = send_turn(f"codex:{A}", "plain ack", delivery_id="no-scan-ack")
    assert result["status"] == "accepted", result


def test_waiting_for_a_lost_reply_respects_the_caller_timeout(original_codex, monkeypatch):
    import time
    from ccx.errors import SendIndeterminate
    real_rpc = runtime.daemon_rpc

    def lost(message, timeout=10, **kwargs):
        if message.get("op") == "native-send":  # never reaches the daemon
            return {"ok": False, "error": "codexd unavailable: TimeoutError",
                    "transport": "inconclusive"}
        return real_rpc(message, timeout=timeout, **kwargs)

    monkeypatch.setattr(runtime, "daemon_rpc", lost)
    started = time.monotonic()
    with pytest.raises(SendIndeterminate, match="not recorded yet"):
        send_turn(f"codex:{A}", "lost reply", delivery_id="lost-bounded", timeout=1)
    assert time.monotonic() - started < 5  # not the 30 s delivery deadline
