"""Delivery routing regressions from the 2026-12-03 third audit round."""
from __future__ import annotations

import json
import os
import signal
from pathlib import Path

import pytest

import test_steer
import test_steer_codex
from ccx.claude import delivery as claude_delivery
from ccx.codex import delivery as codex_delivery
from ccx.codex import runtime
from ccx.notify import daemon, registry
from ccx.ops import send
from ccx.ops.wait import reconcile_turn
from test_codex_delivery_recovery_reconcile import bound  # noqa: F401
from test_generation_store import A, B, short_root  # noqa: F401
from test_notify_claude import owners  # noqa: F401
from test_notify_receiptless import _claude_sources
from test_notify_registration import prepare
from test_steer import (  # noqa: F401
    _accepted_receipt, _admit_steer, _original_busy, _release_gate, eventually, hosted,
)
from test_steer_codex import original_codex  # noqa: F401
from test_turn_deliver import rpc


def _auto_send(store, token):
    return rpc(store, "turn.deliver", target="codex:" + B, delivery_id=token,
               text="follow-up instruction", mode="auto", literal_text=True,
               timeout_ms=2700)


def test_codex_auto_steers_a_turn_that_starts_during_readiness(request, monkeypatch):
    store, trace = request.getfixturevalue("original_codex")
    ready = send.ensure_ready

    def turn_starts_first(*args, **kwargs):
        monkeypatch.setattr(send, "ensure_ready", ready)
        test_steer_codex._hold_busy(store, trace)
        return ready(*args, **kwargs)

    monkeypatch.setattr(send, "ensure_ready", turn_starts_first)
    sent = _auto_send(store, "during-readiness")
    assert sent["ok"], sent
    assert sent["result"]["delivery"]["status"] == "delivered", sent
    assert sent["result"]["delivery"]["placement"] == "current_turn"


def test_codex_auto_restarts_codexd_for_a_turn_lost_with_it(request, tmp_path, monkeypatch):
    fake = test_steer_codex._fake_codex_executable

    def resumable(path, trace):
        binary = fake(path, trace, persisted_threads=tmp_path / "threads.json")
        script = binary.read_text()
        marker = "        elif method=='thread/unsubscribe':"
        assert script.count(marker) == 1
        binary.write_text(script.replace(marker, (
            "        elif method=='thread/resume':\n"
            "            tid=params['threadId']\n"
            "            result={'thread':dict(threads[tid],status={'type':'idle'}),"
            "'model':threads[tid]['model']}\n") + marker))
        return binary

    monkeypatch.setattr(test_steer_codex, "_fake_codex_executable", resumable)
    short = request.getfixturevalue("short_root")
    store, trace = request.getfixturevalue("original_codex")
    test_steer_codex._hold_busy(store, trace)
    first = runtime.daemon_rpc({"op": "daemon-status", "workers": False})["pid"]
    os.killpg(first, signal.SIGKILL)
    eventually(lambda: runtime.daemon_rpc({"op": "daemon-status"}, timeout=.1),
               lambda status: status.get("transport") != "served")
    assert store.record(B)["lifecycle"]["state"] == "busy"
    repo = Path(__file__).resolve().parents[1]
    for name, value in {"CCX_ROOT": str(short), "CCX_CODEX_BIN": str(tmp_path / "fake-codex"),
                        "PYTHONPATH": str(repo), "CCX_REAL_PARITY": "0"}.items():
        monkeypatch.setenv(name, value)
    try:
        sent = _auto_send(store, "after-crash")
    finally:
        status = runtime.daemon_rpc({"op": "daemon-status", "workers": False}, timeout=.5)
        if status.get("transport") == "served" and status.get("pid") != first:
            os.killpg(status["pid"], signal.SIGTERM)
    assert sent["ok"], sent
    assert sent["result"]["delivery"]["status"] == "delivered", sent


def test_notify_closes_an_overdue_codex_send_that_never_reached_codexd(bound, monkeypatch):  # noqa: F811
    store, _thread, _calls = bound
    token = "never-submitted"
    reg, _ = prepare(store, token=token, text="notify")
    receipt = codex_delivery.read_receipt(B, token)
    assert receipt["state"] == "prepared"
    monkeypatch.setattr(codex_delivery, "now_ms",
                        lambda: codex_delivery.deadline_at_ms(receipt) + 1000)
    sent = []
    monkeypatch.setattr(daemon, "deliver_to_parent",
                        lambda _reg, payload: sent.append(payload["turnStatus"]) or {"captured": True})
    daemon.process_registration(reg)
    assert registry.read_registration(reg["eventId"])["state"] == "delivered"
    assert sent == ["rejected"]


@pytest.mark.parametrize("successor", ["text", "text-and-image"])
def test_claude_steer_taken_by_a_successor_turn_is_placed_there(request, monkeypatch, tmp_path,
                                                                 successor):
    make_fake = test_steer._deadline_fake_claude

    def successor_prompt(root, directory, patch):
        launches = make_fake(root, directory, patch)
        provider = Path(test_steer.__file__).with_name("fake_claude.py")
        old = '"content": "<task-notification>done</task-notification>"'
        body = "message from attached user"
        if successor == "text-and-image":
            body = [{"type": "text", "text": body},
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                                 "data": "AA=="}}]
        script = provider.read_text()
        assert script.count(old) == 1
        copy = directory / "provider.py"
        copy.write_text(script.replace(old, '"content": ' + json.dumps(body)))
        wrapper = directory / "deadline-claude-fake"
        wrapper.write_text(wrapper.read_text().replace(str(provider), str(copy)))
        return launches

    monkeypatch.setattr(test_steer, "_deadline_fake_claude", successor_prompt)
    handle, _store, native, _ = request.getfixturevalue("hosted")
    first = _original_busy(handle)
    _admit_steer(handle, "late", "queued instruction")
    eventually(native.read_bytes, lambda raw: b"queued instruction" in raw)
    _release_gate(tmp_path, 1, "consume", "later_turn")
    eventually(lambda: reconcile_turn(handle, delivery_id="first-turn-R"),
               lambda view: view["status"] == "settled")
    _release_gate(tmp_path, 1, "later")
    placed = _accepted_receipt(handle, "late")
    assert placed["placement"] == "new_turn" and placed["turnRef"] != first


@pytest.mark.parametrize("prose", ["Explain this chart", "Explain [Image #1]"])
def test_claude_image_prompt_that_names_its_image_is_recognized(owners, tmp_path, monkeypatch,  # noqa: F811
                                                                prose):
    _root, store = owners
    source = _claude_sources(store, monkeypatch, tmp_path)
    image = tmp_path / "chart.png"
    image.write_bytes(b"fake image")
    target, token = "claude:" + A, "with-image"
    claude_delivery.prepare(target, token, f"{image}\n{prose}", mode="auto")
    claude_delivery.mark_owned(target, token, route="new_turn")
    stat = source.stat()
    receipt = claude_delivery.mark_attempt(target, token, boundary={
        "transcript": str(source), "sessionId": store.record(A)["native"]["sessionId"],
        "device": stat.st_dev, "inode": stat.st_ino, "offset": 0, "hostEpoch": "first-host",
        "matchText": prose, "imageCount": 1})
    source.write_text(json.dumps({"type": "user", "uuid": "native-input", "imagePasteIds": [1],
                                  "message": {"content": [
                                      {"type": "text", "text": "[Image #1]" + prose},
                                      {"type": "image", "source": {
                                          "type": "base64", "media_type": "image/png",
                                          "data": "AA=="}}]}}) + "\n")
    store.mutate_record(A, patches={"lifecycle.state": "crashed"})
    monkeypatch.setattr(claude_delivery, "now_ms", lambda: receipt["deadlineAtMs"] + 1)
    assert reconcile_turn(target, delivery_id=token)["status"] == "accepted"


def test_interrupt_markers_and_tool_results_are_not_prompts(tmp_path):
    from ccx.claude.transcript import foreign_prompt_since
    path = tmp_path / "t.jsonl"
    rows = [
        {"type": "user", "message": {"content": [
            {"type": "text", "text": "[Request interrupted by user for tool use]"}]}},
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": "t1", "content": "ok"}]}},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    assert not foreign_prompt_since(path)
    with path.open("a") as handle:
        handle.write(json.dumps({"type": "user", "message": {"content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                         "data": "AA=="}}]}}) + "\n")
    assert foreign_prompt_since(path)

