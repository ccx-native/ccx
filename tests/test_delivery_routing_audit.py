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



@pytest.mark.parametrize("case", ["swapped-images", "queued-without-image"])
def test_claude_image_prompt_with_different_instructions_is_not_recognized(  # noqa: F811
        owners, tmp_path, monkeypatch, case):
    _root, store = owners
    source = _claude_sources(store, monkeypatch, tmp_path)
    images = [tmp_path / "one.png", tmp_path / "two.png"][:1 if case == "queued-without-image" else 2]
    for image in images:
        image.write_bytes(b"fake image")
    prose = "Use [Image #1] and ignore [Image #2]"
    target, token, ref = "claude:" + A, "with-image", "ccx-turn:claude:v1:image-target"
    claude_delivery.prepare(target, token, "\n".join([*map(str, images), prose]), mode="auto")
    steer = case == "queued-without-image"
    claude_delivery.mark_owned(target, token, route="steer" if steer else "new_turn",
                               target_turn_ref=ref if steer else None)
    stat = source.stat()
    receipt = claude_delivery.mark_attempt(target, token, boundary={
        "transcript": str(source), "sessionId": store.record(A)["native"]["sessionId"],
        "device": stat.st_dev, "inode": stat.st_ino, "offset": 0, "hostEpoch": "first-host",
        "matchText": prose, "imageCount": len(images), "targetTurnRef": ref if steer else None})
    block = {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}}
    row = ({"type": "attachment", "uuid": "queued-text-only",
            "attachment": {"type": "queued_command", "prompt": prose}} if steer else
           {"type": "user", "uuid": "native-input", "imagePasteIds": [1, 2], "message": {
               "content": [{"type": "text", "text": "[Image #1] [Image #2]"
                            "Use [Image #2] and ignore [Image #1]"}, block, block]}})
    source.write_text(json.dumps(row) + "\n")
    store.mutate_record(A, patches={"lifecycle.state": "crashed"})
    monkeypatch.setattr(claude_delivery, "now_ms", lambda: receipt["deadlineAtMs"] + 1)
    assert reconcile_turn(target, delivery_id=token)["status"] == "rejected"


def test_claude_steer_taken_by_a_later_turn_while_the_host_was_stopped(hosted, tmp_path):  # noqa: F811
    from test_claude_simple_restart import kill_fixture
    handle, store, native, _ = hosted
    first = _original_busy(handle)
    text = "steer consumed in successor"
    _admit_steer(handle, "recover-steer", text, mode="auto")
    eventually(native.read_bytes, lambda raw: text.encode() in raw)
    _release_gate(tmp_path, 1, "consume", "later_turn")
    eventually(lambda: reconcile_turn(handle, delivery_id="first-turn-R"),
               lambda view: view["status"] == "settled")
    record = store.record(A)
    os.kill(record["lifecycle"]["hostPid"], signal.SIGSTOP)  # the host stops seeing the turn
    _release_gate(tmp_path, 1, "later")
    eventually(Path(record["transcript"]).read_bytes, lambda raw: b"Later turn reply" in raw)
    kill_fixture(store)
    sent = rpc(store, "turn.deliver", target=handle, text=text, delivery_id="recover-steer",
               mode="auto")
    assert sent["result"]["delivery"]["placement"] == "new_turn"
    assert sent["result"]["delivery"]["turn_ref"] != first


@pytest.mark.parametrize("opener", ["another-delivery", None])
def test_recovered_steer_joins_a_recorded_later_turn_and_keeps_its_reply(hosted, tmp_path,  # noqa: F811
                                                                         opener):
    from test_claude_simple_restart import kill_fixture
    from test_notify_receiptless import _claude_hook_events
    from ccx.store.paths import events_ndjson_path
    handle, store, native, _ = hosted
    first = _original_busy(handle)
    text = "steer consumed in successor"
    _admit_steer(handle, "recover-steer", text, mode="auto")
    eventually(native.read_bytes, lambda raw: text.encode() in raw)
    _release_gate(tmp_path, 1, "consume", "later_turn")
    eventually(lambda: reconcile_turn(handle, delivery_id="first-turn-R"),
               lambda view: view["status"] == "settled")
    record = store.record(A)
    os.kill(record["lifecycle"]["hostPid"], signal.SIGSTOP)
    _release_gate(tmp_path, 1, "later")
    eventually(Path(record["transcript"]).read_bytes, lambda raw: b"Later turn reply" in raw)
    kill_fixture(store)
    # The host had recorded the later turn before it stopped.
    rows = [json.loads(line) for line in events_ndjson_path(A).read_text().splitlines()]
    ended = next(row for row in rows if row.get("type") == "turn_complete"
                 and row.get("turn_ref") == first)
    later, eof = "ccx-turn:claude:v1:later-turn", Path(record["transcript"]).stat().st_size
    _claude_hook_events(
        store,
        {"type": "turn_start", "epoch": ended["epoch"], "turn_ref": later, "turn": 2,
         "report_start_offset": ended["transcript_offset"], "delivery_id": opener},
        {"type": "turn_complete", "epoch": ended["epoch"], "turn_ref": later, "turn": 2,
         "transcript_offset": eof},
        {"type": "turn_start", "epoch": ended["epoch"], "turn_ref": later + "-next", "turn": 3,
         "report_start_offset": eof})
    sent = rpc(store, "turn.deliver", target=handle, text=text, delivery_id="recover-steer",
               mode="auto")
    assert sent["result"]["delivery"]["turn_ref"] == later
    report = rpc(store, "worker.report", target=handle, turn_ref=later)
    assert report["result"]["text"] == "Later turn reply", report


def test_recovered_steer_is_not_credited_to_a_later_turn_that_had_ended(hosted, tmp_path):  # noqa: F811
    from test_claude_simple_restart import kill_fixture
    from test_notify_receiptless import _claude_hook_events
    from ccx.store.paths import events_ndjson_path
    handle, store, native, _ = hosted
    first = _original_busy(handle)
    text = "steer consumed in successor"
    _admit_steer(handle, "recover-steer", text, mode="auto")
    eventually(native.read_bytes, lambda raw: text.encode() in raw)
    _release_gate(tmp_path, 1, "consume", "later_turn")
    eventually(lambda: reconcile_turn(handle, delivery_id="first-turn-R"),
               lambda view: view["status"] == "settled")
    record = store.record(A)
    os.kill(record["lifecycle"]["hostPid"], signal.SIGSTOP)
    _release_gate(tmp_path, 1, "later")
    eventually(Path(record["transcript"]).read_bytes, lambda raw: b"Later turn reply" in raw)
    kill_fixture(store)
    # Turn B opened and ended before the host stopped; C then took the steer.
    rows = [json.loads(line) for line in events_ndjson_path(A).read_text().splitlines()]
    ended = next(row for row in rows if row.get("type") == "turn_complete"
                 and row.get("turn_ref") == first)
    transcript = Path(record["transcript"])
    raw, stop = transcript.read_bytes(), ended["transcript_offset"]
    middle = "".join(json.dumps(row) + "\n" for row in (
        {"type": "user", "uuid": "b-input", "message": {"content": "turn B input"}},
        {"type": "assistant", "uuid": "b-reply",
         "message": {"content": [{"type": "text", "text": "turn B reply"}]}})).encode()
    transcript.write_bytes(raw[:stop] + middle + raw[stop:])
    turn_b = "ccx-turn:claude:v1:turn-b"
    _claude_hook_events(
        store,
        {"type": "turn_start", "epoch": ended["epoch"], "turn_ref": turn_b, "turn": 2,
         "report_start_offset": stop, "delivery_id": "turn-b-input"},
        {"type": "turn_complete", "epoch": ended["epoch"], "turn_ref": turn_b, "turn": 2,
         "transcript_offset": stop + len(middle)})
    sent = rpc(store, "turn.deliver", target=handle, text=text, delivery_id="recover-steer",
               mode="auto")
    assert sent["result"]["delivery"]["turn_ref"] not in {first, turn_b}


@pytest.mark.parametrize("row_after_steer", [False, True])
def test_recovered_steer_that_ended_a_recorded_turn_belongs_to_it(owners, monkeypatch,  # noqa: F811
                                                                  tmp_path, row_after_steer):
    from test_notify_receiptless import _claude_hook_events, _claude_line
    _root, store = owners
    native = _claude_sources(store, monkeypatch, tmp_path)
    handle, token, text = "claude:" + A, "queued-work", "Please stop after the current item"
    first, later = "ccx-turn:claude:v1:first", "ccx-turn:claude:v1:second"

    def event(kind, ref, turn, **fields):
        _claude_hook_events(store, {"type": kind, "epoch": "original-host", "turn_ref": ref,
                                    "turn": turn, **fields})

    event("turn_start", first, 1, report_start_offset=0)
    _claude_line(native, {"type": "user", "uuid": "a", "message": {"content": "first request"}})
    claude_delivery.prepare(handle, token, text, mode="auto", literal_text=True)
    claude_delivery.mark_owned(handle, token, route="steer", target_turn_ref=first,
                               managed_turn_ordinal=1)
    stat = native.stat()
    claude_delivery.mark_attempt(handle, token, boundary={
        "transcript": str(native), "sessionId": store.record(A)["native"]["sessionId"],
        "device": stat.st_dev, "inode": stat.st_ino, "offset": stat.st_size,
        "hostEpoch": "original-host", "matchText": text, "imageCount": 0,
        "targetTurnRef": first})
    _claude_line(native, {"type": "assistant",
                          "message": {"content": [{"type": "text", "text": "first reply"}]}})
    event("turn_complete", first, 1, transcript_offset=native.stat().st_size)
    event("turn_start", later, 2, report_start_offset=native.stat().st_size)
    _claude_line(native, {"type": "user", "uuid": "b", "message": {"content": "second request"}})
    _claude_line(native, {"type": "attachment", "uuid": "steer-input",
                          "attachment": {"type": "queued_command", "prompt": text}})
    if row_after_steer:
        _claude_line(native, {"type": "user", "message": {
            "content": [{"type": "text", "text": "[Request interrupted by user]"}]}})
    # The later turn is interrupted; the steer may be its last row.
    event("turn_complete", later, 2, transcript_offset=native.stat().st_size, interrupted=True)
    store.mutate_record(A, patches={"lifecycle.state": "dead"})
    sent = rpc(store, "turn.deliver", target=handle, text=text, delivery_id=token, mode="auto",
               literal_text=True)
    assert sent["result"]["delivery"]["turn_ref"] == later
    assert sent["result"]["delivery"]["placement"] == "current_turn"
