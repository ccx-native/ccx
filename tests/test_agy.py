"""agy (Antigravity CLI) workers, against the scripted fake agy in fake_agy.py.

The fake reproduces what live probes of agy 1.5.29 over ACP showed; see its
docstring. Integration tests here start real turn processes.
"""
from __future__ import annotations

import fcntl
import json
import os
import pathlib
import sys
import time
import uuid

import pytest

from ccx import constants
from ccx.agy import paths, runtime
from ccx.agy import worker as aw
from ccx.agy.client import AgyClient
from ccx.agy.turn import Answers, choose_permission
from ccx.errors import (
    BudgetStopped, CapabilityUnsupported, CcxError, DeliveryRejected, InvalidRequest,
    OperationConflict, SessionNotFound, SessionUnavailable, TurnIncomplete,
)
from ccx.store.root import require_ccx_active
from test_generation_store import fixture_root

FAKE = pathlib.Path(__file__).with_name("fake_agy.py")

MODELS_TEXT = "\n".join([
    "gemini-4-neon-high\tGemini 4 Neon (High)",
    "gemini-4-neon-low\tGemini 4 Neon (Low)",
    "gemini-4-carbon-medium\tGemini 4 Carbon (Medium)",
    "gemini-pro-orchestrator\tOrchestrator (Carbon)",
])


# --- pure units ----------------------------------------------------------------

def test_parse_models_groups_levels_into_efforts():
    models = runtime.parse_models("Fetching available models...\n" + MODELS_TEXT)
    assert [m["id"] for m in models] == [
        "gemini-4-neon", "gemini-4-carbon", "gemini-pro-orchestrator"]
    neon = models[0]
    assert neon["name"] == "Gemini 4 Neon"
    assert neon["efforts"] == ["high", "low"]
    assert neon["ids"] == {"high": "gemini-4-neon-high", "low": "gemini-4-neon-low"}
    assert models[2]["efforts"] == []


def test_resolve_model_accepts_model_or_level_id():
    models = runtime.parse_models(MODELS_TEXT)
    assert runtime.resolve_model(None, None, models=models) == (None, None)
    assert runtime.resolve_model("gemini-4-neon", "low", models=models) == ("gemini-4-neon", "low")
    assert runtime.resolve_model("gemini-4-neon-high", None, models=models) == ("gemini-4-neon", "high")
    assert runtime.resolve_model("gemini-4-neon-high", "high", models=models) == ("gemini-4-neon", "high")
    assert runtime.resolve_model(None, "medium", models=models) == (None, "medium")
    with pytest.raises(InvalidRequest, match="already selects effort"):
        runtime.resolve_model("gemini-4-neon-high", "low", models=models)
    with pytest.raises(InvalidRequest, match="unknown agy model"):
        runtime.resolve_model("gpt-9", None, models=models)
    with pytest.raises(InvalidRequest, match="no effort 'medium'"):
        runtime.resolve_model("gemini-4-neon", "medium", models=models)
    with pytest.raises(InvalidRequest, match="has no effort levels"):
        runtime.resolve_model("gemini-pro-orchestrator", "low", models=models)
    with pytest.raises(InvalidRequest, match="unknown agy effort"):
        runtime.resolve_model(None, "max", models=models)


def test_worker_env_drops_caller_identity_and_shell_hooks(agy):
    base = {
        "PATH": "/usr/bin", "HOME": "/home/x",
        "CCX_SELF_WORKER_ID": "11111111-1111-4111-8111-111111111111",
        "CCX_SELF_ENGINE": "claude", "CCX_SELF_SHORT": "11111111",
        "CLAUDE_CODE_SESSION_ID": "s", "CODEX_THREAD_ID": "t", "CLAUDECODE": "1",
        "BASH_ENV": "/home/x/.ccx/g/variables/env/claude/11111111-1111-4111-8111-111111111111.sh",
        "CCX_CALLER_PYTHONPATH": "/user/lib", "PYTHONPATH": "/ccx/pkg:/user/lib",
    }
    worker_id = "22222222-2222-4222-8222-222222222222"
    env = runtime.worker_env(base, worker_id=worker_id)
    assert env["CCX_SELF_WORKER_ID"] == worker_id
    assert env["CCX_SELF_ENGINE"] == "agy"
    assert env["CCX_ROOT"] == str(constants.CCX_ROOT)
    for gone in ("CCX_SELF_SHORT", "CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID",
                 "CLAUDECODE", "BASH_ENV", "CCX_CALLER_PYTHONPATH"):
        assert gone not in env  # a caller's ccx shell bridge is not the user's
    assert env["PYTHONPATH"] == "/user/lib"
    # A user's own BASH_ENV stays, as for Claude workers' commands.
    own = runtime.worker_env({"BASH_ENV": "/home/x/.bashenv"}, worker_id=worker_id)
    assert own["BASH_ENV"] == "/home/x/.bashenv"
    assert env["PATH"] == "/usr/bin" and env["HOME"] == "/home/x"
    assert "PYTHONPATH" not in runtime.user_env({"CCX_CALLER_PYTHONPATH": "", "PYTHONPATH": "/ccx"})


def test_permission_choice_prefers_one_time_allow():
    options = [{"optionId": "a", "kind": "allow_always"},
               {"optionId": "o", "kind": "allow_once"},
               {"optionId": "d", "kind": "reject_once"}]
    assert choose_permission(options)["optionId"] == "o"
    assert choose_permission([{"optionId": "d", "kind": "reject_once"}]) is None
    assert choose_permission(None) is None


def test_answers_split_on_tool_work():
    answers = Answers()
    answers.add("working ")
    answers.add("on it")
    answers.boundary()
    answers.boundary()
    answers.add("final")
    assert answers.all() == ["working on it", "final"]


def test_presence_lock_counts_only_when_held(tmp_path, monkeypatch):
    monkeypatch.setenv("CCX_AGY_APP_DIR", str(tmp_path))
    session = "33333333-3333-4333-8333-333333333333"
    assert runtime.session_open_in_agy(session) is False  # no file
    lock = tmp_path / "presence" / f"{session}.lock"
    lock.parent.mkdir()
    lock.write_bytes(b"")
    assert runtime.session_open_in_agy(session) is False  # stale file
    fd = os.open(lock, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        assert runtime.session_open_in_agy(session) is True
    finally:
        os.close(fd)
    assert lock.read_bytes() == b""  # never written
    with pytest.raises(Exception):
        paths.presence_lock_path("../../etc/passwd")


# --- integration against the fake agy ----------------------------------------

@pytest.fixture
def agy(socket_tmp_path, monkeypatch, tmp_path):
    root = fixture_root(socket_tmp_path)
    monkeypatch.setattr(constants, "CCX_ROOT", root)
    monkeypatch.setenv("CCX_ROOT", str(root))
    monkeypatch.setenv("CCX_AGY_BIN", str(FAKE))
    monkeypatch.setenv("FAKE_AGY_STATE", str(tmp_path / "fake-state"))
    monkeypatch.setenv("FAKE_AGY_LOG", str(tmp_path / "fake.log"))
    monkeypatch.setenv("CCX_AGY_APP_DIR", str(tmp_path / "agy-app"))
    for name in ("CCX_SELF_WORKER_ID", "CCX_SELF_ENGINE", "CCX_SPAWN_SCOPE"):
        monkeypatch.delenv(name, raising=False)
    workspace = tmp_path / "ws"
    workspace.mkdir()
    store = require_ccx_active(root)
    client = AgyClient(store)

    class Env:
        pass

    env = Env()
    env.store, env.client, env.cwd, env.tmp = store, client, str(workspace), tmp_path

    def fake_log():
        path = tmp_path / "fake.log"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines()]

    env.fake_log = fake_log
    yield env
    for row in store.list_workers(engine="agy"):
        owner = store.resolve(row["worker"])
        if aw.turn_running(store, owner.worker_id):
            try:
                aw.kill(store, owner, timeout=10)
            except Exception:
                pass


def _new(env, prompt=None, **kwargs):
    return env.client.create(cwd=env.cwd, prompt=prompt, **kwargs)


def _wait_until(predicate, timeout=20.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def _tool_running(env, worker):
    def check():
        view = env.client.peek(worker)
        return any(item["kind"] == "tool" and item.get("status") == "in_progress"
                   for item in view["items"])
    return check


def test_create_with_prompt_then_wait_and_report(agy):
    created = _new(agy, "hello", name="first", wait=True, timeout=30)
    assert created["engine"] == "agy" and created["reply"] == "echo: hello"
    assert created["state"] == "idle" and created["delivery_id"] == "create:initial"
    status = agy.client.status(created["worker"])
    assert status["native_id"] and status["observed_model"] == "gemini-4-neon-high"
    assert status["managed_turns"] == 1 and status["loaded"] is False
    assert status["context"]["tokens_used"] == 1000
    report = agy.client.report(created["worker"])
    assert report["text"] == "echo: hello" and report["status"] == "completed"
    assert report["turn_ref"].startswith("ccx-turn:agy:v1:")


def test_empty_create_binds_session_on_first_turn(agy):
    created = _new(agy)
    record = agy.store.record(created["worker"])
    assert record["agySession"] is None and record["native"] == {}
    assert not any(entry.get("event") == "start" for entry in agy.fake_log())
    agy.client.send(created["worker"], "hi")
    assert agy.store.record(created["worker"])["agySession"]["sessionId"]


def test_session_resumes_across_turn_processes(agy):
    worker = _new(agy, "one", wait=True, timeout=30)["worker"]
    agy.client.send(worker, "two")
    reply = agy.client.send(worker, "history")["reply"]
    assert reply == "one|two"
    starts = [e for e in agy.fake_log() if e.get("event") == "start"]
    assert len(starts) == 3  # one agy process per turn
    resumes = [e for e in agy.fake_log() if e.get("method") == "session/resume"]
    assert len(resumes) == 2


def test_agy_child_gets_its_own_identity_not_the_callers(agy, monkeypatch):
    bridge = "/home/someone/.ccx/g/variables/env/codex/11111111-1111-4111-8111-111111111111.sh"
    monkeypatch.setenv("BASH_ENV", bridge)
    monkeypatch.setenv("CCX_SELF_ENGINE", "codex")
    monkeypatch.setenv("CCX_SELF_WORKER_ID", "not-a-uuid")
    monkeypatch.setenv("CODEX_THREAD_ID", "foreign-thread")
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    owner = agy.store.resolve(worker)
    assert agy.client.send(worker, "env:CCX_SELF_WORKER_ID")["reply"] == f"env={owner.worker_id}"
    assert agy.client.send(worker, "env:CCX_SELF_ENGINE")["reply"] == "env=agy"
    assert agy.client.send(worker, "env:CODEX_THREAD_ID")["reply"] == "env=<unset>"
    start = [e for e in agy.fake_log() if e.get("event") == "start"][-1]
    assert start["bash_env"] is None and start["cwd"] == agy.cwd


def test_send_while_busy_is_refused_and_stop_cancels(agy):
    worker = _new(agy)["worker"]
    sent = agy.client.send(worker, "sleep:30", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    with pytest.raises(DeliveryRejected) as refused:
        agy.client.send(worker, "again")
    assert refused.value.refusal == "busy"
    # Nothing was written: "rejected", as for the other engines.
    assert refused.value.delivery_status == "rejected"
    stopped = agy.client.stop(worker)
    assert stopped["requested"] and stopped["accepted"]
    result = agy.client.wait(worker, timeout=20)
    assert result["status"] == "idle" and not result["timed_out"]
    assert result["last_turn"]["status"] == "cancelled"
    assert result["last_turn"]["turn_id"] == sent["turn_id"]
    assert agy.client.stop(worker)["requested"] is False


def test_second_prompt_mid_turn_merges_into_one_turn(agy):
    worker = _new(agy)["worker"]
    first = agy.client.send(worker, "sleep:2", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    owner = agy.store.resolve(worker)
    reply = aw.control(agy.store, owner, {"op": "steer", "deliveryId": "steer-1",
                                          "text": "and this"})
    assert reply["accepted"] and reply["turnId"] == first["turn_id"]
    result = agy.client.wait(worker, timeout=20)
    deliveries = {d["deliveryId"]: d["status"] for d in result["last_turn"]["deliveries"]}
    assert deliveries == {first["delivery_id"]: "superseded", "steer-1": "resolved"}
    assert result["last_turn"]["status"] == "completed"
    assert agy.client.report(worker)["text"] == "echo: sleep:2 + and this"
    assert agy.store.record(worker)["stats"]["turns"] == 1


def test_kill_mid_turn_then_send_revives(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:60", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    killed = agy.client.kill(worker, timeout=15)
    assert killed["state"] == "stopped"
    owner = agy.store.resolve(worker)
    assert not aw.turn_running(agy.store, owner.worker_id)
    record = agy.store.record(worker)
    assert record["lifecycle"]["state"] == "dead"
    assert record["lastTurn"]["status"] == "cancelled"
    assert agy.client.status(worker)["state"] == "stopped"
    assert agy.client.send(worker, "back")["reply"] == "echo: back"
    assert agy.client.status(worker)["state"] == "idle"


def test_agy_crash_mid_turn_settles_interrupted(agy):
    worker = _new(agy)["worker"]
    with pytest.raises(TurnIncomplete) as incomplete:
        agy.client.send(worker, "crash", timeout=20)
    assert incomplete.value.turn_status == "interrupted"
    assert agy.client.status(worker)["state"] == "idle"
    assert agy.client.send(worker, "after")["reply"] == "echo: after"


def test_permission_requests_are_allowed_and_recorded(agy):
    worker = _new(agy)["worker"]
    assert agy.client.send(worker, "permission")["reply"] == "permission:allow"
    items = agy.client.peek(worker)["items"]
    assert {"kind": "permission", "decision": "allow", "title": "echo hi"} in items


def test_report_keeps_earlier_answers(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "two-answers")
    report = agy.client.report(worker)
    assert report["text"] == "final answer"
    assert report["earlier_answers"] == ["working on it"]


def test_reader_reports_vanished_turn_without_writing(agy):
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    agy.store.mutate_record(worker, patches={
        "lifecycle.state": "busy", "lifecycle.activeTurnId": "44444444-4444-4444-8444-444444444444"})
    revision = agy.store.record(worker)["recordRevision"]
    status = agy.client.status(worker)
    assert status["state"] == "idle" and status["interrupted_turn_ref"].endswith("44444444-4444-4444-8444-444444444444")
    waited = agy.client.wait(worker, timeout=1)
    assert waited["last_turn"]["status"] == "interrupted" and not waited["timed_out"]
    assert agy.store.record(worker)["recordRevision"] == revision  # readers never write
    agy.client.send(worker, "next")  # the next writer records it
    assert agy.store.record(worker)["lifecycle"]["state"] == "idle"
    assert aw.turn_running(agy.store, owner.worker_id) is False


def test_session_open_in_agy_refuses_the_turn(agy):
    worker = _new(agy, "first", wait=True, timeout=30)["worker"]
    session = agy.store.record(worker)["agySession"]["sessionId"]
    lock = agy.tmp / "agy-app" / "presence" / f"{session}.lock"
    lock.parent.mkdir(parents=True)
    lock.write_bytes(b"")
    fd = os.open(lock, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with pytest.raises(TurnIncomplete, match="open in another agy process"):
            agy.client.send(worker, "second", timeout=20)
        deliveries = agy.store.record(worker)["lastTurn"]["deliveries"]
        assert deliveries[0]["status"] == "not-delivered"
    finally:
        os.close(fd)
    assert agy.client.send(worker, "third")["reply"] == "echo: third"


def test_delivery_id_is_idempotent_and_never_reused(agy):
    worker = _new(agy)["worker"]
    first = agy.client.send(worker, "once", delivery_id="d-1")
    again = agy.client.send(worker, "once", delivery_id="d-1", wait=False)
    assert again["duplicate"] and again["turn_id"] == first["turn_id"]
    with pytest.raises(OperationConflict):
        agy.client.send(worker, "different", delivery_id="d-1")
    assert agy.store.record(worker)["stats"]["turns"] == 1


def test_model_and_effort_reach_agy(agy):
    worker = _new(agy, model="gemini-4-carbon-medium")["worker"]
    assert agy.store.record(worker)["createArgs"] == {"model": "gemini-4-carbon",
                                                      "effort": "medium"}
    agy.client.send(worker, "hi")
    assert agy.client.status(worker)["observed_model"] == "gemini-4-carbon-medium"
    agy.client.set_effort(worker, "high")
    agy.client.send(worker, "hi again")
    assert agy.client.status(worker)["observed_model"] == "gemini-4-carbon-high"
    sets = [e["params"] for e in agy.fake_log() if e.get("method") == "session/set_config_option"]
    assert {"configId": "thought_level", "value": "high"} in [
        {k: p[k] for k in ("configId", "value")} for p in sets]
    with pytest.raises(InvalidRequest):
        agy.client.set_effort(worker, "max")


def test_prompt_text_stays_out_of_argv(agy):
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    argv = aw._turn_process_argv(agy.store, owner, "55555555-5555-4555-8555-555555555555", 9)
    assert "secret prompt" not in " ".join(argv)
    agy.client.send(worker, "secret prompt")
    start_files = list(paths.turns_dir(owner.worker_id, agy.store).glob("*.start.json"))
    assert all("secret" not in path.read_text() for path in start_files)


# --- CP1 review fixes ---------------------------------------------------------

def _turn_pid(agy, worker, turn_id):
    owner = agy.store.resolve(worker)
    for event in aw.turn_events(agy.store, owner, turn_id):
        if event.get("type") == "turn-start":
            return event["pid"]
    return None


def test_send_right_after_a_settled_turn_is_not_refused(agy, monkeypatch):
    monkeypatch.setenv("FAKE_AGY_SLOW_EXIT", "1")
    worker = _new(agy)["worker"]
    # agy takes a second to exit; the record turns idle only after it has,
    # right before the lock is released, so the next send is not "busy".
    assert agy.client.send(worker, "one")["reply"] == "echo: one"
    assert agy.client.send(worker, "two")["reply"] == "echo: two"


def test_a_reply_is_never_another_turns(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "old text", delivery_id="d-old")
    assert agy.client.send(worker, "silent")["reply"] == ""
    assert agy.client.report(worker)["text"] == ""
    agy.client.send(worker, "newer")
    again = agy.client.send(worker, "old text", delivery_id="d-old")
    # An older turn's own reply, from its stored report; never the latest's.
    assert again["duplicate"] and again["reply"] == "echo: old text"
    assert again["note"] is None


def test_a_delivery_that_never_reached_agy_runs_on_retry(agy, monkeypatch):
    worker = _new(agy)["worker"]
    with monkeypatch.context() as patched:
        patched.setattr(aw, "_launch", lambda store, owner, turn_id, lock_fd: None)
        queued = agy.client.send(worker, "retry me", delivery_id="d-r", wait=False)
    assert queued["delivery_status"] == "queued"
    # The turn never ran: the record is busy, nothing holds the lock.
    assert agy.client.status(worker)["state"] == "idle"
    again = agy.client.send(worker, "retry me", delivery_id="d-r")
    assert again["duplicate"] is False and again["reply"] == "echo: retry me"
    assert again["turn_id"] != queued["turn_id"]
    owner = agy.store.resolve(worker)
    lost = aw.read_delivery(agy.store, owner, "d-r")
    assert lost["previousTurnIds"] == [queued["turn_id"]] and lost["status"] == "resolved"
    assert agy.store.record(worker)["stats"]["turns"] == 1


def test_a_launch_failure_leaves_the_delivery_not_delivered(agy, monkeypatch):
    worker = _new(agy)["worker"]
    with monkeypatch.context() as patched:
        patched.setattr(aw, "_turn_process_argv",
                        lambda *a: [sys.executable, "-c", "raise SystemExit(3)"])
        with pytest.raises(SessionUnavailable, match="failed to start"):
            agy.client.send(worker, "never", delivery_id="d-n")
    owner = agy.store.resolve(worker)
    assert aw.read_delivery(agy.store, owner, "d-n")["status"] == "not-delivered"
    assert agy.store.record(worker)["lifecycle"]["state"] == "idle"
    assert agy.client.send(worker, "never", delivery_id="d-n")["reply"] == "echo: never"


def test_a_delivery_lost_after_it_was_written_is_never_resent(agy):
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    with pytest.raises(TurnIncomplete):
        agy.client.send(worker, "crash", delivery_id="d-c", timeout=20)
    assert aw.read_delivery(agy.store, owner, "d-c")["status"] == "unknown"
    with pytest.raises(DeliveryRejected) as refused:
        agy.client.send(worker, "crash", delivery_id="d-c")
    assert refused.value.delivery_status == "unknown"
    # A turn process that died outright: the next writer settles its delivery.
    turn_id = "77777777-7777-4777-8777-777777777777"
    aw.write_json_atomic(paths.delivery_path(owner.worker_id, "d-s", agy.store), {
        "deliveryId": "d-s", "turnId": turn_id, "text": "x",
        "textSha256": aw._text_sha("x"), "status": "sent"})
    aw.write_json_atomic(paths.turns_dir(owner.worker_id, agy.store) / f"{turn_id}.start.json",
                         {"turnId": turn_id, "deliveryId": "d-s"})
    agy.store.mutate_record(worker, patches={"lifecycle.state": "busy",
                                             "lifecycle.activeTurnId": turn_id})
    with pytest.raises(DeliveryRejected):
        agy.client.send(worker, "x", delivery_id="d-s")
    assert aw.read_delivery(agy.store, owner, "d-s")["status"] == "unknown"
    last = agy.store.record(worker)["lastTurn"]
    assert last["status"] == "interrupted"
    assert last["deliveries"] == [{"deliveryId": "d-s", "status": "unknown"}]


@pytest.mark.parametrize("op", ["stop", "kill"])
def test_stop_or_kill_during_startup_never_sends_the_prompt(agy, monkeypatch, op):
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "3")
    worker = _new(agy)["worker"]
    sent = agy.client.send(worker, "too late", wait=False)
    started = time.monotonic()
    if op == "stop":
        assert agy.client.stop(worker)["accepted"]
        result = agy.client.wait(worker, timeout=20)
        assert result["last_turn"]["status"] == "cancelled"
    else:
        agy.client.kill(worker, timeout=15)
        assert time.monotonic() - started < 6
        assert agy.store.record(worker)["lifecycle"]["state"] == "dead"
    owner = agy.store.resolve(worker)
    assert aw.read_delivery(agy.store, owner, sent["delivery_id"])["status"] == "not-delivered"
    assert not any(e.get("method") == "session/prompt" for e in agy.fake_log())
    assert agy.store.record(worker)["stats"]["turns"] == 0


def test_the_turn_process_is_not_the_senders_child(agy):
    worker = _new(agy)["worker"]
    sent = agy.client.send(worker, "sleep:2", wait=False)
    assert _wait_until(lambda: _turn_pid(agy, worker, sent["turn_id"]) is not None)
    pid = _turn_pid(agy, worker, sent["turn_id"])
    with open(f"/proc/{pid}/stat") as handle:
        parent = int(handle.read().rsplit(")", 1)[1].split()[1])
    assert parent != os.getpid()
    agy.client.wait(worker, timeout=20)


def test_the_turn_process_refuses_a_lock_it_does_not_hold(agy, tmp_path):
    from ccx.agy import turn
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    os.close(aw._open_lock(agy.store, owner.worker_id, create=True))
    other = os.open(tmp_path / "not-the-lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        assert "not this worker's turn.lock" in turn.holds_worker_lock(agy.store, owner, other)
    finally:
        os.close(other)
    held = aw._open_lock(agy.store, owner.worker_id, create=True)
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        mine = aw._open_lock(agy.store, owner.worker_id, create=False)
        try:
            assert "held elsewhere" in turn.holds_worker_lock(agy.store, owner, mine)
        finally:
            os.close(mine)
        assert turn.holds_worker_lock(agy.store, owner, held) is None
    finally:
        os.close(held)
    revision = agy.store.record(worker)["recordRevision"]
    assert turn.main(["--root", str(constants.CCX_ROOT), "--worker", owner.worker_id,
                      "--turn", "88888888-8888-4888-8888-888888888888"]) == 3
    assert agy.store.record(worker)["recordRevision"] == revision


def test_reports_are_bounded_in_the_record(agy):
    from ccx.agy.turn import ANSWERS_MAX_SERIALIZED, bounded_report
    kept = bounded_report(["a" * 600_000, "b" * 600_000, "c"])
    assert kept["text"] == "c" and kept["earlierAnswers"] == ["b" * 600_000]
    assert kept["answersDropped"] == 1
    cut = bounded_report(["\u00e9" * 400_000])
    assert cut["textTruncated"] and len(json.dumps(cut["text"])) <= ANSWERS_MAX_SERIALIZED
    worker = _new(agy)["worker"]
    assert len(agy.client.send(worker, "big:5000000")["reply"]) < ANSWERS_MAX_SERIALIZED
    assert agy.client.report(worker)["status"] == "completed"


def test_list_and_recap_show_a_vanished_turn_as_idle(agy):
    from ccx.workers import WorkerClient
    worker = _new(agy)["worker"]
    agy.store.mutate_record(worker, patches={
        "lifecycle.state": "busy",
        "lifecycle.activeTurnId": "99999999-9999-4999-8999-999999999999"})

    def state():
        return {row["worker"]: row for row in agy.store.list_workers(engine="agy")}[worker]["state"]

    assert state() == state() == "idle"
    assert WorkerClient().recap([worker])["workers"][0]["state"] == "idle"
    revision = agy.store.record(worker)["recordRevision"]
    lock = aw._open_lock(agy.store, agy.store.resolve(worker).worker_id, create=True)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert state() == "busy"
    finally:
        os.close(lock)
    assert state() == "idle"
    assert agy.store.record(worker)["lifecycle"]["state"] == "busy"  # nothing written
    assert agy.store.record(worker)["recordRevision"] == revision


def test_a_turn_that_finishes_as_a_stop_arrives_is_completed(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "ignore-cancel:1.5", wait=False)
    assert _wait_until(lambda: any(e.get("type") == "prompt-sent" for e in aw.turn_events(
        agy.store, agy.store.resolve(worker), agy.store.record(worker)["lifecycle"]["activeTurnId"] or "-")))
    agy.client.stop(worker)
    result = agy.client.wait(worker, timeout=20)
    assert result["last_turn"]["status"] == "completed"
    assert agy.client.report(worker)["text"] == "ignored the cancel"


def test_a_dead_agy_whose_pipe_stays_open_still_settles(agy):
    worker = _new(agy)["worker"]
    started = time.monotonic()
    try:
        with pytest.raises(TurnIncomplete) as incomplete:
            agy.client.send(worker, "orphan-crash", timeout=20)
        assert incomplete.value.turn_status == "interrupted"
        assert time.monotonic() - started < 10
    finally:
        for entry in agy.fake_log():
            if entry.get("event") == "orphan":
                try:
                    os.kill(entry["pid"], 9)
                except ProcessLookupError:
                    pass


def test_claude_and_codex_handles_never_touch_the_store_in_the_router(agy):
    from ccx.rpc.local_rpc import _refuse_agy_targets
    from ccx.workers import WorkerClient, _agy_target
    client = WorkerClient()
    client._uuid_store = _Tripwire("store")
    for handle in ("claude:11111111-1111-4111-8111-111111111111",
                   "codex:11111111-1111-4111-8111-111111111111"):
        assert _agy_target(client, "status", handle) is False
        _refuse_agy_targets(_Tripwire("store"), {"target": handle})


def test_small_review_items(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "permission")
    assert agy.store.record(worker)["lastTurn"]["permissionsGranted"] == 1
    agy.client.set_model(worker, "gemini-4-carbon-medium")
    agy.client.set_model(worker, None)
    assert agy.store.record(worker)["createArgs"] == {"model": None, "effort": "medium"}


# --- CP2: steer, compact, usage and caps, shutdown, Codex callers ------------

def _usage(agy, **remaining):
    path = agy.tmp / "usage.json"
    path.write_text(json.dumps({"Gemini Models": remaining}))
    return path


def test_steer_joins_the_running_turn(agy):
    from ccx.workers import WorkerClient
    worker = _new(agy)["worker"]
    with pytest.raises(DeliveryRejected) as idle:
        agy.client.steer(worker, "nothing runs")
    assert idle.value.refusal == "not-busy"
    first = agy.client.send(worker, "sleep:2", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    steered = WorkerClient().steer(worker, "and this", delivery_id="s-1")
    assert steered["accepted"] and steered["turn_id"] == first["turn_id"]
    assert steered["status"] == "accepted-current-turn"
    again = agy.client.steer(worker, "and this", delivery_id="s-1")
    assert again["duplicate"]
    with pytest.raises(OperationConflict):
        agy.client.steer(worker, "other text", delivery_id="s-1")
    agy.client.wait(worker, timeout=20)
    assert agy.client.report(worker)["text"] == "echo: sleep:2 + and this"
    assert agy.client.steer_status(worker, "s-1")["status"] == "resolved"
    assert agy.client.delivery_status(worker, first["delivery_id"])["status"] == "superseded"
    with pytest.raises(SessionNotFound):
        agy.client.delivery_status(worker, "never-sent")
    assert WorkerClient().capabilities(worker)["steer_current_turn"] is True


def test_a_large_steer_does_not_block_the_turn(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:1", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    agy.client.steer(worker, "y" * 1_000_000)
    result = agy.client.wait(worker, timeout=30)
    assert result["last_turn"]["status"] == "completed"


def test_compact_is_a_turn_that_sends_slash_compact(agy):
    from ccx.workers import WorkerClient
    worker = _new(agy, "hello", wait=True, timeout=30)["worker"]
    result = WorkerClient().compact(worker, operation_id="op-c")
    assert result["compacted"] and result["operation_status"] == "succeeded"
    assert result["tokens_before"] == 1000 and result["tokens_after"] is None
    assert agy.client.compact_status(worker, "op-c")["operation_status"] == "succeeded"
    assert agy.client.compact(worker, operation_id="op-c")["duplicate"]
    agy.client.send(worker, "sleep:2", wait=False)
    with pytest.raises(DeliveryRejected):
        agy.client.compact(worker)
    agy.client.stop(worker)
    agy.client.wait(worker, timeout=20)


def test_a_compact_is_not_a_conversation_turn(agy):
    """It keeps the last reply and its time, says it was a compact, and its
    events are compact.* only: no follower sees a finished user turn."""
    from ccx.workers import WorkerClient
    worker = _new(agy, "hello", wait=True, timeout=30)["worker"]
    owner = agy.store.resolve(worker)
    before = agy.store.record(owner.worker)
    cursor = WorkerClient().events(worker, tail=0)["next_cursor"]
    WorkerClient().compact(worker, operation_id="op-k")
    record = agy.store.record(owner.worker)
    assert record["lastTurnAt"] == before["lastTurnAt"]
    assert record["lastReport"] == before["lastReport"]
    assert record["stats"]["turns"] == before["stats"]["turns"]
    assert record["lastTurn"]["kind"] == "compact" and record["lastTurn"]["status"] == "completed"
    assert agy.client.status(worker)["last_turn_at"] == before["lastTurnAt"]
    report = agy.client.report(worker)
    assert report["text"] == "echo: hello" and report["note"] is None
    assert agy.client.peek(worker)["last_turn"]["kind"] == "compact"

    def settled():
        page = WorkerClient().events(worker, after=cursor, limit=50)
        return page if page["events"] and page["events"][-1]["kind"] == "state" else None
    assert _wait_until(settled, 10)
    kinds = [event["kind"] for event in settled()["events"]]
    assert "compact.started" in kinds and "compact.ended" in kinds
    assert "turn.started" not in kinds and "turn.ended" not in kinds
    # The next real turn moves them again.
    agy.client.send(worker, "after", wait=True, timeout=30)
    record = agy.store.record(owner.worker)
    assert record["lastTurnAt"] > before["lastTurnAt"]
    assert record["lastTurn"]["kind"] == "prompt"
    assert agy.client.report(worker)["text"] == "echo: after"


def test_a_steer_is_refused_while_the_turn_is_a_compact(agy, monkeypatch):
    from ccx.workers import WorkerClient
    worker = _new(agy, "hello", wait=True, timeout=30)["worker"]
    owner = agy.store.resolve(worker)
    reply = agy.store.record(owner.worker)["lastReport"]
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "3")
    WorkerClient().compact(worker, wait=False, operation_id="op-slow")
    assert _wait_until(lambda: agy.client.status(worker)["native_state"] == "busy")
    with pytest.raises(DeliveryRejected) as refused:
        agy.client.steer(worker, "while compacting", delivery_id="d-steer")
    assert "compacting" in str(refused.value) and refused.value.refusal == "not-busy"
    assert aw.read_delivery(agy.store, owner, "d-steer") is None
    agy.client.wait(worker, timeout=30)
    record = agy.store.record(owner.worker)
    assert record["lastTurn"]["kind"] == "compact" and record["lastTurn"]["status"] == "completed"
    assert record["lastReport"] == reply


def test_a_compact_is_refused_while_a_question_waits(agy):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    pending = agy.client.status(worker)["pending_input"]
    with pytest.raises(DeliveryRejected) as refused:
        agy.client.compact(worker, operation_id="op-q")
    assert refused.value.refusal == "waiting" and refused.value.delivery_status == "rejected"
    assert "answer the question first" in str(refused.value)
    assert agy.client.status(worker)["pending_input"] == pending
    owner = agy.store.resolve(worker)
    assert aw.read_delivery(agy.store, owner, "op-q") is None
    answered = agy.client.answer(worker, "red", wait=True, timeout=30)
    assert "Answer: red" in answered["reply"]


def test_a_lost_delivery_id_resent_while_busy_is_unknown_not_rejected(agy):
    worker = _new(agy, "hello", wait=True, timeout=30)["worker"]
    with pytest.raises(TurnIncomplete):
        agy.client.send(worker, "crash", delivery_id="d-lost", timeout=20)
    agy.client.send(worker, "sleep:30", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    with pytest.raises(DeliveryRejected) as refused:
        agy.client.send(worker, "crash", delivery_id="d-lost")
    assert refused.value.refusal == "delivery_unknown"
    assert refused.value.delivery_status == "unknown"
    agy.client.stop(worker)
    agy.client.wait(worker, timeout=20)


def test_usage_reads_agy_groups(agy, monkeypatch):
    from ccx.workers import WorkerClient
    monkeypatch.setenv("FAKE_AGY_USAGE", str(_usage(agy, weekly=0.75, **{"5h": 0.5})))
    usage = WorkerClient().usage("agy")
    windows = {window["id"]: window for window in usage["windows"]}
    assert windows["gemini-models:5h"]["used_percent"] == 50.0
    assert windows["gemini-models:7d"]["used_percent"] == 25.0
    assert windows["claude-and-gpt-models:7d"]["used_percent"] == 0.0


def test_a_reached_cap_refuses_the_turn_before_it_starts(agy, monkeypatch):
    monkeypatch.setenv("FAKE_AGY_USAGE", str(_usage(agy, **{"5h": 0.3})))
    worker = _new(agy, model="gemini-4-carbon-medium")["worker"]
    with pytest.raises(BudgetStopped) as stopped:
        agy.client.send(worker, "hi", caps={"5h": 60})
    assert stopped.value.phase == "before" and "Gemini Models" in str(stopped.value)
    assert agy.store.record(worker)["lifecycle"]["state"] == "idle"
    assert agy.client.send(worker, "hi", caps={"7d": 60})["reply"] == "echo: hi"
    with pytest.raises(BudgetStopped):
        agy.client.create(cwd=agy.cwd, prompt="x", model="gemini-4-neon", caps={"5h": 60})
    unknown = _new(agy)["worker"]
    with pytest.raises(InvalidRequest, match="need the worker's model"):
        agy.client.send(unknown, "hi", caps={"5h": 90})


def test_a_cap_reached_during_the_turn_stops_it(agy, monkeypatch):
    monkeypatch.setenv("CCX_AGY_CAP_POLL_S", "0.3")
    usage = _usage(agy, **{"5h": 0.9})
    monkeypatch.setenv("FAKE_AGY_USAGE", str(usage))
    worker = _new(agy, model="gemini-4-neon-high")["worker"]
    agy.client.send(worker, "sleep:30", wait=False, caps={"5h": 50})
    assert _wait_until(_tool_running(agy, worker))
    usage.write_text(json.dumps({"Gemini Models": {"5h": 0.4}}))
    result = agy.client.wait(worker, timeout=20)
    assert result["last_turn"]["status"] == "budget-stopped"
    assert "usage cap 5h reached for Gemini Models" in result["last_turn"]["error"]
    # A waiting send says so with BudgetStopped. (Usage is cached briefly;
    # the cached reading still says the cap is reached.)
    import threading
    usage.write_text(json.dumps({"Gemini Models": {"5h": 0.9}}))
    (constants.CCX_ROOT / "agy-usage-cache.json").unlink()
    raised = []

    def send():
        try:
            agy.client.send(worker, "sleep:30", caps={"5h": 50}, timeout=20)
        except BudgetStopped as error:
            raised.append(error)

    thread = threading.Thread(target=send)
    thread.start()
    assert _wait_until(_tool_running(agy, worker))
    usage.write_text(json.dumps({"Gemini Models": {"5h": 0.1}}))
    thread.join(25)
    assert raised and raised[0].phase == "turn"


def test_shutdown_ends_running_agy_turns_and_keeps_the_worker(agy, monkeypatch):
    from ccx.ops import maintenance
    monkeypatch.setattr(maintenance, "_live_claude_workers", _Tripwire("claude workers"))
    monkeypatch.setattr(maintenance, "_loaded_codex_workers", _Tripwire("codex workers"))
    idle = _new(agy)["worker"]
    busy = _new(agy)["worker"]
    agy.client.send(busy, "sleep:60", wait=False)
    assert _wait_until(_tool_running(agy, busy))
    planned = maintenance.shutdown(dry_run=True, engine="agy")
    assert [row["worker"] for row in planned["agy"]] == [busy]
    result = maintenance.shutdown(engine="agy", timeout=15)
    assert result["ok"] and result["agy"][0]["action"] == "ended-turn"
    assert result["codexd"] == "untouched" and result["notifyd"] == "untouched"
    record = agy.store.record(busy)
    assert record["lifecycle"]["state"] == "idle"
    assert record["lastTurn"]["status"] == "cancelled"
    assert record["lastTurn"]["error"] == "ended by ccx shutdown"
    assert agy.store.record(idle)["lifecycle"]["state"] == "idle"


def test_codex_parents_may_block_on_agy_workers(agy, monkeypatch):
    from types import SimpleNamespace
    from ccx.controllers import policy
    worker = _new(agy)["worker"]
    monkeypatch.setattr(policy, "current_caller",
                        lambda: SimpleNamespace(supports_parent_notify=True))
    policy.reject_codex_blocking_call(["send", worker, "hi"])
    policy.reject_codex_blocking_call(["wait", worker[4:12]])
    policy.reject_codex_blocking_call(["new", "--engine", "agy", "--wait", "hi"])
    with pytest.raises(SystemExit):
        policy.reject_codex_blocking_call(
            ["send", "codex:11111111-1111-4111-8111-111111111111", "hi"])
    with pytest.raises(SystemExit):
        policy.reject_codex_blocking_call(["new", "--engine", "codex", "--wait", "hi"])


# --- CP2 review fixes ---------------------------------------------------------

def test_an_accepted_steer_is_never_dropped_at_the_turn_end(agy):
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    for attempt in range(12):
        sent = agy.client.send(worker, "sleep:0.15", wait=False)
        assert _wait_until(lambda: any(e.get("type") == "prompt-sent" for e in
                                       aw.turn_events(agy.store, owner, sent["turn_id"])))
        time.sleep(0.01 * attempt)
        try:
            steered = agy.client.steer(worker, f"late {attempt}", delivery_id=f"race-{attempt}")
        except DeliveryRejected:
            steered = None
        agy.client.wait(worker, timeout=20)
        doc = aw.read_delivery(agy.store, owner, f"race-{attempt}")
        if steered is not None and steered["accepted"]:
            assert doc["status"] in ("resolved", "superseded"), (attempt, doc)
        else:
            assert doc is None or doc["status"] == "not-delivered", (attempt, doc)


def test_a_steer_during_startup_waits_for_the_prompt(agy, monkeypatch):
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "2")
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:1", wait=False)
    steered = agy.client.steer(worker, "second")
    assert steered["accepted"]
    agy.client.wait(worker, timeout=20)
    assert agy.client.report(worker)["text"] == "echo: sleep:1 + second"


def test_answers_of_back_to_back_prompts_stay_apart(agy):
    from types import SimpleNamespace
    run = _turn_run(agy, _new(agy)["worker"])

    def chunk(text):
        run.on_update({"update": {"sessionUpdate": "agent_message_chunk",
                                  "content": {"type": "text", "text": text}}})

    chunk("echo: first")
    run.on_response(SimpleNamespace(method="session/prompt"))  # on the reader thread
    chunk("echo: second")
    assert run.answers.all() == ["echo: first", "echo: second"]


def test_a_steer_agy_rejects_fails_only_itself(agy):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:1", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    assert agy.client.steer(worker, "reject-me", delivery_id="bad")["accepted"]
    result = agy.client.wait(worker, timeout=20)
    assert result["last_turn"]["status"] == "completed"
    assert agy.client.report(worker)["text"] == "slept"
    assert agy.client.delivery_status(worker, "bad")["status"] == "error"


def test_a_steer_lost_after_it_was_sent_is_indeterminate(agy, monkeypatch):
    from ccx.errors import SteerIndeterminate
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    agy.client.send(worker, "sleep:3", wait=False)
    assert _wait_until(_tool_running(agy, worker))

    def lost(store, owner_, request, timeout=None):
        aw.write_json_atomic(paths.delivery_path(owner.worker_id, "lost", agy.store), {
            "deliveryId": "lost", "turnId": "t", "text": "x",
            "textSha256": aw._text_sha("x"), "status": "sent"})
        raise SessionUnavailable("socket closed")

    monkeypatch.setattr(aw, "control", lost)
    with pytest.raises(SteerIndeterminate) as indeterminate:
        agy.client.steer(worker, "x", delivery_id="lost")
    assert indeterminate.value.delivery_status == "unknown"
    monkeypatch.undo()
    agy.client.stop(worker)


def test_a_compact_repeated_after_a_later_turn_keeps_its_outcome(agy):
    worker = _new(agy, "hello", wait=True, timeout=30)["worker"]
    agy.client.compact(worker, operation_id="op-again")
    agy.client.send(worker, "later")
    again = agy.client.compact(worker, operation_id="op-again")
    assert again["compacted"] and again["duplicate"]


def test_caps_map_models_exactly_and_refuse_what_they_cannot_check(agy, monkeypatch):
    from ccx.agy import usage
    monkeypatch.setattr(runtime, "list_models", lambda **kw: [
        {"id": "gemini-4", "name": "Gemini 4", "efforts": ["x"], "ids": {"x": "gemini-4-x"}},
        {"id": "gemini-4-neon", "name": "Gemini 4 Neon", "efforts": ["high"],
         "ids": {"high": "gemini-4-neon-high"}},
    ])
    data = {"groups": [
        {"name": "Old", "description": "Models within this group: Gemini 4",
         "buckets": [{"window": "5h", "remaining_fraction": 0.5}]},
        {"name": "New", "description": "Models within this group: Gemini 4 Neon",
         "buckets": [{"window": "weekly", "remaining_fraction": 0.5}]},
    ]}
    assert usage.model_group("gemini-4-neon-high", data)["name"] == "New"
    assert usage.model_group("gemini-4-neon-ultra", data)["name"] == "New"
    assert usage.model_group("gemini-4-x", data)["name"] == "Old"
    with pytest.raises(InvalidRequest, match="no 5h limit"):
        usage.check_group_caps(usage.model_group("gemini-4-neon", data), {"5h": 50})


def test_a_cap_that_cannot_be_read_refuses_the_turn(agy, monkeypatch):
    monkeypatch.setenv("FAKE_AGY_USAGE_FAIL", "1")
    worker = _new(agy, model="gemini-4-neon-high")["worker"]
    with pytest.raises(SessionUnavailable, match="can't be checked"):
        agy.client.send(worker, "hi", caps={"5h": 90})
    assert agy.store.record(worker)["stats"]["turns"] == 0


def _turn_run(agy, worker):
    from ccx.agy.turn import TurnRun
    owner = agy.store.resolve(worker)
    paths.turns_dir(owner.worker_id, agy.store).mkdir(parents=True, exist_ok=True)
    return TurnRun(agy.store, owner, "abababab-abab-4bab-8bab-abababababab", None)


def test_a_user_stop_is_not_labelled_a_cap_stop(agy, monkeypatch):
    from ccx.agy import turn
    worker = _new(agy)["worker"]
    run = _turn_run(agy, worker)
    run.deliveries = {"d": {"status": "resolved", "stopReason": "cancelled"}}
    run.cancel_requested, run.cancel_cause = True, "stop"
    monkeypatch.setattr(turn, "CAP_POLL_S", 0.01)
    run._watch_caps({"5h": 1}, "Gemini Models")  # returns: the turn is already ending
    assert run.cap_trip is None
    assert run.outcome() == ("cancelled", None)
    run.cap_trip, run.cancel_cause = ("5h", 99.0, 1.0, "Gemini Models"), "cap"
    assert run.outcome()[0] == "budget-stopped"


def test_a_failed_settle_write_still_settles(agy, monkeypatch):
    worker = _new(agy)["worker"]
    agy.store.mutate_record(worker, patches={
        "lifecycle.state": "busy", "lifecycle.activeTurnId": "abababab-abab-4bab-8bab-abababababab"})
    run = _turn_run(agy, worker)
    run.deliveries = {"d": {"status": "resolved"}}
    real = agy.store.mutate_record
    calls = []

    def flaky(handle, **kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise OSError("disk full")
        return real(handle, **kwargs)

    monkeypatch.setattr(agy.store, "mutate_record", flaky)
    run.settle("completed")
    record = agy.store.record(worker)
    assert record["lifecycle"]["state"] == "idle"
    assert record["lastTurn"]["status"] == "completed"
    assert "could not be written in full" in record["lastReport"]["note"]


def test_kill_never_writes_while_a_turn_may_be_starting(agy):
    import threading
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    held = aw._open_lock(agy.store, owner.worker_id, create=True)
    fcntl.flock(held, fcntl.LOCK_EX)  # a launcher between its lock and its CAS
    revision = agy.store.record(worker)["recordRevision"]
    try:
        with pytest.raises(SessionUnavailable, match="still running"):
            agy.client.kill(worker, timeout=0.5)
        assert agy.store.record(worker)["recordRevision"] == revision
        done = []
        thread = threading.Thread(target=lambda: done.append(agy.client.kill(worker, timeout=10)))
        thread.start()
        time.sleep(0.3)
    finally:
        os.close(held)
    thread.join(15)
    assert done and agy.store.record(worker)["lifecycle"]["state"] == "dead"


def test_a_record_conflict_at_launch_is_a_ccx_error(agy, monkeypatch):
    from ccx.store.root import RecordConflict
    worker = _new(agy)["worker"]
    real = agy.store.mutate_record

    def racing(handle, **kwargs):
        if (kwargs.get("patches") or {}).get("lifecycle.state") == "busy":
            raise RecordConflict("changed")
        return real(handle, **kwargs)

    monkeypatch.setattr(agy.store, "mutate_record", racing)
    with pytest.raises(OperationConflict, match="nothing was sent"):
        agy.client.send(worker, "hi", delivery_id="d-conflict")
    owner = agy.store.resolve(worker)
    assert aw.read_delivery(agy.store, owner, "d-conflict")["status"] == "not-delivered"


def test_stop_racing_a_natural_settle_is_not_an_error(agy, monkeypatch):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:0.5", wait=False)
    assert _wait_until(_tool_running(agy, worker))

    def settled_meanwhile(store, owner, request, timeout=None):
        agy.client.wait(worker, timeout=20)
        raise SessionUnavailable("socket gone")

    monkeypatch.setattr(aw, "control", settled_meanwhile)
    assert agy.client.stop(worker)["requested"] is False


def test_cli_reports_a_duplicate_steers_real_status(agy, capsys):
    from ccx.cli.main import main
    worker = _new(agy)["worker"]
    owner = agy.store.resolve(worker)
    aw.write_json_atomic(paths.delivery_path(owner.worker_id, "s-dup", agy.store), {
        "deliveryId": "s-dup", "turnId": "t", "kind": "steer", "text": "x",
        "textSha256": aw._text_sha("x"), "status": "not-delivered"})
    with pytest.raises(SystemExit) as exited:
        main(["steer", worker, "x", "--delivery-id", "s-dup"])
    assert exited.value.code == 5
    assert "was not steered (status: not-delivered)" in capsys.readouterr().err


def test_a_turn_process_that_dies_after_the_fork(agy, monkeypatch):
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "3")
    worker = _new(agy)["worker"]
    sent = agy.client.send(worker, "after death", wait=False, delivery_id="d-death")
    assert _wait_until(lambda: _turn_pid(agy, worker, sent["turn_id"]) is not None)
    os.kill(_turn_pid(agy, worker, sent["turn_id"]), 9)
    owner = agy.store.resolve(worker)
    assert _wait_until(lambda: not aw.turn_running(agy.store, owner.worker_id))
    assert agy.client.status(worker)["state"] == "idle"
    assert agy.client.delivery_status(worker, "d-death")["status"] == "not-delivered"
    monkeypatch.delenv("FAKE_AGY_SLOW_INIT")
    assert agy.client.send(worker, "after death", delivery_id="d-death")["reply"] == "echo: after death"


def test_default_shutdown_with_agy_rows_and_a_broken_agy_inventory(agy, monkeypatch):
    from ccx.ops import maintenance, terminate
    killed = []
    claude_row = {"engine": "claude", "worker": "claude:11111111-1111-4111-8111-111111111111",
                  "worker_id": "11111111-1111-4111-8111-111111111111", "short": "11111111",
                  "name": "c", "state": "idle"}
    monkeypatch.setattr(maintenance, "_live_claude_workers", lambda store: ([dict(claude_row)], []))
    monkeypatch.setattr(maintenance, "_loaded_codex_workers",
                        lambda store: ("absent", [], [], None))
    monkeypatch.setattr(maintenance, "_bound_notifyd_pid", lambda store: None)
    monkeypatch.setattr(terminate, "confirmed_kill_uuid",
                        lambda store, worker, timeout=None: killed.append(worker) or
                        {"changed": True, "state": "dead"})
    busy = _new(agy)["worker"]
    agy.client.send(busy, "sleep:60", wait=False)
    assert _wait_until(_tool_running(agy, busy))
    result = maintenance.shutdown(timeout=15)
    assert result["ok"] and killed == [claude_row["worker"]]
    assert result["agy"][0]["action"] == "ended-turn"
    killed.clear()

    def broken(store):
        raise OSError("bad agy record")

    monkeypatch.setattr(maintenance, "_running_agy_turns", broken)
    result = maintenance.shutdown(timeout=15)
    assert killed == [claude_row["worker"]] and result["claude"][0]["action"] == "killed"
    assert not result["ok"] and result["errors"][0]["engine"] == "agy"


def test_codex_guard_with_bare_claude_and_codex_ids_and_compact(agy, monkeypatch):
    from types import SimpleNamespace
    from ccx.controllers import policy
    from ccx.ops.creation_steps import prepare_worker
    claude_id = "cccccccc-1234-4000-8000-000000000001"
    prepare_worker(agy.store, engine="claude", cwd=agy.cwd, worker_id=claude_id)
    worker = _new(agy)["worker"]
    monkeypatch.setattr(policy, "current_caller",
                        lambda: SimpleNamespace(supports_parent_notify=True))
    policy.reject_codex_blocking_call(["compact", worker])
    for argv in (["send", claude_id, "hi"], ["wait", claude_id[:8]],
                 ["compact", claude_id], ["send", "dddddddd-1234-4000-8000-000000000001", "x"]):
        with pytest.raises(SystemExit):
            policy.reject_codex_blocking_call(argv)


# --- the guard: agy never reaches a Claude or Codex path ---------------------

class _Tripwire:
    def __init__(self, label):
        self._label = label

    def __getattr__(self, name):
        raise AssertionError(f"agy target reached {self._label}.{name}")

    def __call__(self, *args, **kwargs):
        raise AssertionError(f"agy target reached {self._label}")


_ENGINE_FUNCTIONS = [
    ("ccx.ops.wait", "wait_worker"), ("ccx.ops.wait", "park_worker"),
    ("ccx.ops.send", "ensure_ready"), ("ccx.ops.report", "report_worker"),
    ("ccx.ops.report", "telemetry_worker"), ("ccx.ops.forking", "fork"),
    ("ccx.ops.creation", "create"), ("ccx.ops.cancel", "stop_worker"),
    ("ccx.codex.ops", "compact_worker"), ("ccx.codex.ops", "compact_observation"),
    ("ccx.claude.transcript", "open_original_claude_source"),
    ("ccx.claude.context", "read_claude_observation"),
    ("ccx.workers", "read_claude_observation"), ("ccx.workers", "current_context"),
]

# A value for every required parameter of a public WorkerClient method.
_ARGUMENTS = {
    "engine": "agy", "cwd": None, "text": "hi", "handles": None, "model": None,
    "effort": None, "name": "renamed", "destination": None, "operation_id": "op-1",
    "item_id": "item-1", "request_id": "req-1", "content": {}, "action": "accept",
    "answers": {"1": "a"}, "decision": "allow",
}

_WORKS = {"create", "fork", "send", "wait", "report", "status", "context", "stop", "kill",
          "resume", "set_model", "set_effort", "models", "capabilities", "list",
          "set_name", "summaries", "recap", "steer", "compact", "compact_status", "usage",
          "events", "follow", "conversation", "conversation_page", "answer"}


def test_every_public_workerclient_method_handles_or_refuses_agy(agy, monkeypatch):
    import importlib
    import inspect
    from ccx.workers import WorkerClient
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    client = WorkerClient()
    client._claude = _Tripwire("CcxClient")
    client._codex = _Tripwire("CodexClient")
    for module_name, attr in _ENGINE_FUNCTIONS:
        module = importlib.import_module(module_name)
        monkeypatch.setattr(module, attr, _Tripwire(f"{module_name}.{attr}"))
    monkeypatch.setattr(aw, "start_turn", lambda store, owner, text, **kw: {
        "deliveryId": "d", "turnId": "66666666-6666-4666-8666-666666666666",
        "kind": "prompt", "status": "queued", "createdAtMs": 1,
        "duplicate": False, "turn_ref": "ccx-turn:agy:v1:66666666-6666-4666-8666-666666666666"})
    arguments = dict(_ARGUMENTS, cwd=agy.cwd, handles=[worker],
                     destination=str(agy.tmp / "export"))
    methods = [name for name, member in vars(WorkerClient).items()
               if not name.startswith("_") and callable(member)
               and not isinstance(member, (staticmethod, classmethod))]
    assert len(methods) > 30
    outcomes = {}
    for name in methods:
        signature = inspect.signature(getattr(WorkerClient, name))
        kwargs = {}
        for param in list(signature.parameters.values())[1:]:
            if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
                continue
            if param.name == "worker":
                kwargs["worker"] = worker
            elif param.name == "engine":
                kwargs["engine"] = "agy"
            elif param.default is param.empty:
                assert param.name in arguments, f"guard test needs a value for {name}({param.name})"
                kwargs[param.name] = arguments[param.name]
        if name in ("send", "wait", "create", "compact"):
            kwargs["timeout"] = 0.01
        if name in ("send", "create", "compact"):
            kwargs["wait"] = False
        try:
            getattr(client, name)(**kwargs)
            outcomes[name] = "ok"
        except CapabilityUnsupported as error:
            assert "not supported for agy workers" in str(error), (name, error)
            assert error.engine == "agy"
            outcomes[name] = "refused"
        except CcxError:
            outcomes[name] = "ok"  # agy's own answer (not found, refused while idle...)
    unexpected = {name for name, outcome in outcomes.items() if outcome == "ok"} - _WORKS
    assert not unexpected, f"agy unexpectedly handled: {unexpected}"
    for name in _WORKS & set(outcomes):
        assert outcomes[name] == "ok", (name, outcomes[name])


def test_send_options_other_engines_offer_are_refused(agy):
    from ccx.workers import WorkerClient
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    client = WorkerClient()
    with pytest.raises(InvalidRequest, match="cap-opus"):
        client.send(worker, "hi", caps={"opus": 50})
    with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
        client.wait(worker, next_turn=True)
    with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
        client.create(engine="agy", cwd=agy.cwd, permissions="restricted")


def test_cli_refuses_unsupported_commands_for_agy(agy, capsys):
    from ccx.cli.main import main
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    for argv in (["logs", worker], ["attach", worker],
                 ["approve", worker], ["reject", worker],
                 ["vars", worker], ["notify", worker],
                 ["reconcile", worker, "--delivery-id", "x"]):
        with pytest.raises(SystemExit) as exited:
            main(argv)
        assert exited.value.code == 1, argv
        assert f"{argv[0]} is not supported for agy workers" in capsys.readouterr().err


def test_cli_agy_history(agy, capsys):
    from ccx.agy import journal
    from ccx.cli.main import main

    worker = agy.client.create(cwd=agy.cwd)["worker"]
    log = journal.Journal(agy.store, agy.store.resolve(worker).worker_id)
    for kind, items in [
        ("prompt", [journal.user_item("d1", "first", "prompt"),
                    journal.assistant_item("a1", "working", None),
                    journal.user_item("s", "change course", "steer"),
                    journal.assistant_item("a2", "done", None)]),
        ("answer", [journal.user_item("d2", "question wrapper", "answer", "blue")]),
        ("compact", [journal.user_item("d3", "/compact", "compact"),
                     journal.assistant_item("a3", "internal reply", None)]),
    ]:
        log.record({"type": "turn-start", "turn_id": kind, "kind": kind, "ts_ms": 1000})
        for item in items:
            log.record(journal.record_line(kind, item["id"], [item]))
        log.record({"type": "turn-end", "turn_id": kind, "status": "completed", "ts_ms": 2000})

    def history(*args):
        main(["history", worker, *args])
        return capsys.readouterr().out

    outline = history()
    assert "U: first" in outline and ".2 U+: change course" in outline and ".3 A*: done" in outline
    assert "U: blue" in outline and "latest compaction #3.0" in outline
    for view in (outline, history("--view", "trace", "--full")):
        assert view.count("══ #3.0 compaction") == 1
        assert "/compact" not in view and "internal reply" not in view and "wrapper" not in view
    assert "#1.2 U+" in history("--turns", "1.2")
    assert history("--turns", "2.0").strip().endswith("blue")
    assert "(no summary text)" in history("--turns", "3.0")
    assert "0 hits" in history("--grep", "wrapper|internal reply|/compact")
    assert "#2.0" in history("--grep", "blue", "--role", "user")
    assert "1 compactions" in history("--view", "map")
    assert agy.client.conversation(worker)["turns"][1]["input"][0]["text"] == "question wrapper"


def test_agy_history_numbers_first_surviving_line_of_each_turn(agy, capsys):
    from ccx.agy import journal
    from ccx.cli.main import main

    worker = agy.client.create(cwd=agy.cwd)["worker"]
    log = journal.Journal(agy.store, agy.store.resolve(worker).worker_id)
    log.record({"type": "turn-start", "turn_id": "one", "kind": "prompt"})
    log.record({"type": "turn-end", "turn_id": "one", "status": "completed"})
    # A damaged line must not take a turn number. Appends can fail separately.
    log.record({"type": "turn-end", "turn_id": None})
    log.record(journal.record_line("two", "p", [journal.user_item("p", "/compact", "compact")]))
    log.record(journal.record_line("two", "a", [journal.assistant_item("a", "hidden", None)]))
    log.record({"type": "turn-end", "turn_id": "two", "status": "completed"})
    log.record({"type": "turn-end", "turn_id": "three", "status": "interrupted"})
    log.record({"type": "turn-start", "turn_id": "four", "kind": "prompt"})
    log.record(journal.record_line("four", "s", [journal.user_item("s", "only steer", "steer")]))

    doc = agy.client.conversation(worker)
    assert doc["completeness"]["status"] == "partial"
    assert [(t["turnId"], t["sequence"]) for t in doc["turns"]] == [
        ("one", 1), ("two", 2), ("three", 3), ("four", 4)]
    assert doc["turns"][1]["kind"] == "compact"
    main(["history", worker, "--turns", "2,4"])
    out = capsys.readouterr().out
    assert "══ #2.0 compaction" in out and "hidden" not in out
    assert "━━ #4 " in out and "[.0 U+] only steer" in out


def test_cli_send_report_list_peek(agy, capsys):
    from ccx.cli.main import main
    worker = agy.client.create(cwd=agy.cwd, name="cli")["worker"]
    main(["send", worker[4:12], "from cli"])
    out = capsys.readouterr().out
    assert worker in out and "echo: from cli" in out
    main(["report", worker[4:12]])
    assert capsys.readouterr().out.strip() == "echo: from cli"
    main(["list", "--engine", "agy"])
    assert "cli" in capsys.readouterr().out
    main(["peek", worker[4:12]])
    out = capsys.readouterr().out
    assert "agent: echo: from cli" in out and "turn completed" in out


def test_cli_steer_compact_usage_shutdown(agy, capsys, monkeypatch):
    from ccx.cli.main import main
    from ccx.ops import maintenance
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    main(["usage", "--engine", "agy"])
    assert "Gemini Models" in capsys.readouterr().out
    with pytest.raises(SystemExit) as refused:
        main(["steer", worker, "nothing runs"])
    assert refused.value.code == 5
    assert "nothing was steered" in capsys.readouterr().err
    main(["compact", worker[4:12]])
    assert "compact succeeded" in capsys.readouterr().out
    monkeypatch.setattr(maintenance, "_live_claude_workers", _Tripwire("claude workers"))
    main(["shutdown", "--engine", "agy"])
    assert "codexd: untouched" in capsys.readouterr().out


def test_rpc_refuses_agy_handles(agy):
    from ccx.rpc.local_rpc import _refuse_agy_targets
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    owner = agy.store.resolve(worker)
    for params in ({"target": worker}, {"target": owner.worker_id}, {"targets": [worker]}):
        with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
            _refuse_agy_targets(agy.store, params)
    _refuse_agy_targets(agy.store, {"target": "11111111-1111-4111-8111-111111111111"})


def test_agy_caller_cannot_arm_parent_notifications(agy, monkeypatch):
    from ccx.controllers.orchestrator import current_caller
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    owner = agy.store.resolve(worker)
    monkeypatch.setenv("CCX_SELF_WORKER_ID", owner.worker_id)
    monkeypatch.setenv("CCX_SELF_ENGINE", "agy")
    caller = current_caller()
    assert caller.kind == "agy"
    assert "not supported for agy workers" in caller.parent_notify_unavailable()
    # and an agy caller's children record it as their parent
    child = agy.client.create(cwd=agy.cwd)["worker"]
    assert agy.store.record(child)["spawnedBy"] == {
        "kind": "ccx-worker", "engine": "agy", "workerId": owner.worker_id}


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))


# --- CP3: questions, event feed, conversation, older reports -----------------

def _kinds(page):
    return [event["kind"] for event in page["events"]]


def _after_settle(client, worker, ended=1, **kwargs):
    """The event page once ``ended`` turns have their events: they follow the record."""
    def ready():
        events = client.events(worker, limit=200)["events"]
        return (sum(event["kind"] == "turn.ended" for event in events) >= ended
                and events[-1]["kind"] == "state")
    assert _wait_until(ready, 10)
    return client.events(worker, limit=200, **kwargs)


def test_turn_prompts_carry_their_kind_and_an_answer_its_text(agy):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    agy.client.answer(worker, options=[(1, "blue")], wait=True, timeout=30)
    agy.client.compact(worker, wait=True, timeout=30)
    agy.client.send(worker, "sleep:3", wait=False)
    assert _wait_until(_tool_running(agy, worker))
    agy.client.steer(worker, "and then stop", delivery_id="d-steer")
    agy.client.wait(worker, timeout=30)

    prompts = [item for record in agy.client.conversation_page(worker)["records"]
               for item in record["items"] if item["kind"] == "user-text"]
    assert [item.get("turnKind") for item in prompts] == [
        "prompt", "answer", "compact", "prompt", None]  # a steer is not a turn
    answer = prompts[1]
    assert answer["answerText"] == "blue"
    assert answer["text"].startswith("User provided answer")  # what agy received
    assert not any("answerText" in item for item in prompts if item is not answer)
    turns = agy.client.conversation(worker)["turns"]
    assert [turn["kind"] for turn in turns] == ["prompt", "answer", "compact", "prompt"]
    assert turns[1]["input"][0]["answerText"] == "blue"


def test_a_turn_ending_on_a_question_waits_for_an_answer(agy):
    from ccx.errors import DeliveryRejected
    from ccx.workers import WorkerClient
    created = _new(agy, "question", wait=True, timeout=30)
    worker = created["worker"]
    assert created["state"] == "waiting" and "Pick a color" in created["reply"]
    status = agy.client.status(worker)
    pending = status["pending_input"]
    assert pending["kind"] == "question" and pending["tool"] == "ask_question"
    assert pending["questions"] == [{"question": "Pick a color", "header": None,
                                     "options": [{"label": "red", "description": None},
                                                 {"label": "blue", "description": None}],
                                     "multiSelect": False}]
    asked = [item for record in agy.client.conversation_page(worker)["records"]
             for item in record["items"] if item["kind"] == "tool-call"]
    assert [(item["name"], item["status"]) for item in asked] == [("ask_question", "pending")]
    waited = agy.client.wait(worker, timeout=5)
    assert waited["status"] == "waiting" and waited["pending_input"]["request_id"] == \
        pending["request_id"]
    assert agy.client.peek(worker)["pending_input"]["request_id"] == pending["request_id"]
    assert WorkerClient().capabilities("agy")["answer_question"] is True
    with pytest.raises(DeliveryRejected, match="stale_request") as stale:
        agy.client.answer(worker, "red", request_id="other")
    assert stale.value.delivery_status == "rejected"
    answered = WorkerClient().answer(worker, options=[(1, "red")], wait=True, timeout=30)
    assert answered["request_id"] == pending["request_id"]
    assert "Question: Pick a color\nAnswer: red" in answered["reply"]
    assert answered["state"] == "idle"
    assert agy.store.record(worker).get("pendingQuestion") is None
    with pytest.raises(DeliveryRejected, match="no pending question"):
        agy.client.answer(worker, "blue")
    kinds = _kinds(WorkerClient().events(worker, limit=200))
    assert kinds.index("input.requested") < kinds.index("input.resolved")


def test_a_plain_send_answers_a_waiting_question_as_free_text(agy):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    result = agy.client.send(worker, "green please")
    assert result["reply"] == "echo: green please" and result["state"] == "idle"
    assert agy.store.record(worker).get("pendingQuestion") is None
    page = agy.client.status(worker)
    assert page["pending_input"] is None
    owner = agy.store.resolve(worker)
    start = json.loads(next(aw.paths.turns_dir(owner.worker_id, agy.store).glob(
        f"{result['turn_id']}.start.json")).read_text())
    assert start["answers"]["freeText"] is True and start["fromState"] == "waiting"


def test_cli_question_exits_waiting_and_answer_resumes(agy, capsys):
    from ccx.cli.main import main
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    with pytest.raises(SystemExit) as waiting:
        main(["send", worker, "question"])
    assert waiting.value.code == 4
    captured = capsys.readouterr()
    assert "Pick a color" in captured.out and "waiting for an answer" in captured.err
    main(["peek", worker])
    assert "awaiting=question" in capsys.readouterr().out
    with pytest.raises(SystemExit) as again:
        main(["wait", worker])
    assert again.value.code == 4
    capsys.readouterr()
    main(["answer", worker, "--option", "1", "blue", "--wait"])
    assert "Answer: blue" in capsys.readouterr().out


def test_event_feed_reads_the_agy_journal(agy):
    from ccx.workers import WorkerClient
    client = WorkerClient()
    worker = _new(agy, "two-answers", wait=True, timeout=30)["worker"]
    page = _after_settle(client, worker)
    events = page["events"]
    kinds = _kinds(page)
    for kind in ("state", "turn.started", "tool.started", "tool.finished",
                 "message.completed", "delivery.changed", "turn.ended"):
        assert kind in kinds, (kind, kinds)
    ended = next(event for event in events if event["kind"] == "turn.ended")
    assert ended["outcome"] == "completed" and ended["turn_ref"].startswith("ccx-turn:agy:v1:")
    tool = next(event for event in events if event["kind"] == "tool.finished")
    assert tool["ok"] is True and tool["tool"] == "run_command" and "hi" in tool["result_preview"]
    assert sum(kind == "message.completed" for kind in kinds) == 2
    assert all(event.get("cursor") for event in events)
    # From now, then a held long poll that a new turn wakes.
    cursor = client.events(worker, tail=0)["next_cursor"]
    agy.client.send(worker, "next", wait=False)
    woke = client.events(worker, after=cursor, wait=20)
    assert woke["events"] and woke["events"][0]["kind"] == "state"
    agy.client.wait(worker, timeout=30)
    _after_settle(client, worker, ended=2)
    rest = client.events(worker, after=cursor, limit=200)
    assert "turn.ended" in _kinds(rest)
    assert _kinds(client.events(worker, kinds=["turn.ended"], limit=200)) == ["turn.ended"] * 2


def test_kill_and_resume_journal_state_changes(agy):
    from ccx.workers import WorkerClient
    worker = _new(agy, "hi", wait=True, timeout=30)["worker"]
    agy.client.kill(worker)
    agy.client.resume(worker)
    states = [(event["from"], event["to"]) for event in WorkerClient().events(
        worker, kinds=["state"], limit=200)["events"]]
    assert states[-2:] == [("idle", "dead"), ("dead", "idle")]


def test_conversation_pages_and_document_from_the_journal(agy):
    from ccx.workers import WorkerClient
    client = WorkerClient()
    worker = _new(agy, "first", wait=True, timeout=30)["worker"]
    agy.client.send(worker, "two-answers")
    page = client.conversation_page(worker)
    items = [item for record in page["records"] for item in record["items"]]
    assert [item["kind"] for item in items] == [
        "user-text", "assistant-text", "user-text", "assistant-text", "tool-call",
        "assistant-text"]
    assert items[0]["text"] == "first" and items[0]["origin"] == "ccx-start"
    tool = items[4]
    assert tool["name"] == "shell" and tool["arguments"]["command"] == "echo hi"
    assert tool["status"] == "completed" and "hi" in tool["result"]["content"]
    assert tool["summary"] == {"verb": "Ran", "target": "echo hi", "description": "Say hi"}
    assert page["older_cursor"] is None and page["completeness"]["status"] == "complete"
    assert all(record["turn_id"] for record in page["records"])
    # Small pages walk back without overlap.
    seen, cursor = [], None
    while True:
        part = client.conversation_page(worker, cursor=cursor, source_record_target=2)
        seen = part["records"] + seen
        cursor = part["older_cursor"]
        if cursor is None:
            break
    assert seen == page["records"]
    document = client.conversation(worker)
    assert document["worker"]["engine"] == "agy" and len(document["turns"]) == 2
    second = document["turns"][1]
    assert second["status"] == "completed" and [i["kind"] for i in second["input"]] == ["user-text"]
    assert [i["ordinal"] for i in second["input"] + second["output"]] == [0, 1, 2, 3]
    bounded = client.conversation_page(worker, max_tool_result_bytes=3)
    cut = [item for record in bounded["records"] for item in record["items"]
           if item["kind"] == "tool-call"][0]
    assert cut["result"]["truncated"] is True


def test_a_conversation_cursor_from_another_file_is_refused(agy):
    from ccx.errors import CursorInvalidated
    worker = _new(agy, "a", wait=True, timeout=30)["worker"]
    agy.client.send(worker, "b")
    cursor = agy.client.conversation_page(worker, source_record_target=1)["older_cursor"]
    owner = agy.store.resolve(worker)
    path = aw.paths.worker_dir(owner.worker_id, agy.store) / "conversation.jsonl"
    copy = path.with_name("copy.jsonl")
    copy.write_bytes(path.read_bytes())
    os.replace(copy, path)  # a new inode with the same bytes
    with pytest.raises(CursorInvalidated):
        agy.client.conversation_page(worker, cursor=cursor)


def test_report_reads_an_older_turn_from_its_stored_report(agy):
    worker = _new(agy, "one", wait=True, timeout=30)["worker"]
    first = agy.client.report(worker)
    agy.client.send(worker, "two")
    older = agy.client.report(worker, turn_ref=first["turn_ref"])
    assert older["text"] == "echo: one" and older["turn_ref"] == first["turn_ref"]
    assert agy.client.report(worker)["text"] == "echo: two"
    with pytest.raises(InvalidRequest, match="no stored reply"):
        agy.client.report(worker, turn_ref="ccx-turn:agy:v1:" + str(uuid.uuid4()))
    with pytest.raises(InvalidRequest, match="no stored reply"):
        agy.client.report(worker, turn_ref="ccx-turn:agy:v1:../../record")


def test_report_and_peek_status_take_several_workers(agy, capsys):
    from ccx.cli.main import main
    one = _new(agy, "alpha", wait=True, timeout=30)["worker"]
    two = _new(agy, "beta", wait=True, timeout=30)["worker"]
    main(["report", one, two])
    out = capsys.readouterr().out
    assert f"=== {one} ===\necho: alpha" in out and f"=== {two} ===\necho: beta" in out
    main(["peek", one, two, "--status", "--json"])
    rows = json.loads(capsys.readouterr().out)["statuses"]
    assert [row["engine"] for row in rows] == ["agy", "agy"]
    assert all(row["state"] == "idle" and row["context"]["tokens_used"] for row in rows)


def test_peek_reads_a_bounded_tail_of_a_large_turn(agy, monkeypatch):
    from ccx.agy import journal
    worker = _new(agy, "big:2000", wait=True, timeout=30)["worker"]
    owner = agy.store.resolve(worker)
    turn_id = agy.store.record(worker)["lastTurn"]["turnId"]
    full = journal.turn_tail(agy.store, owner, turn_id, max_bytes=10**9)
    small = journal.turn_tail(agy.store, owner, turn_id, max_bytes=400)
    assert small and small == full[-len(small):] and len(small) < len(full)


# --- CP3 review fixes ---------------------------------------------------------

def _recorded_turn_pid(env, worker, timeout=20.0):
    assert _wait_until(lambda: (env.store.record(worker)["lifecycle"].get("turnPid")),
                       timeout)
    return env.store.record(worker)["lifecycle"]["turnPid"]


def _waiting_on(env, worker):
    record = env.store.record(worker)
    return record["lifecycle"]["state"], (record.get("pendingQuestion") or {}).get("requestId")


def _resolved(worker):
    from ccx.workers import WorkerClient
    return [event.get("decision") for event in WorkerClient().events(
        worker, kinds=["input.resolved"], limit=200)["events"]]


def test_an_answer_that_cannot_start_keeps_the_question(agy):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    request = agy.client.status(worker)["pending_input"]["request_id"]
    session = agy.store.record(worker)["agySession"]["sessionId"]
    lock_path = paths.presence_lock_path(session)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    holder = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX)  # the session is open in agy's TUI
        with pytest.raises(TurnIncomplete):
            agy.client.answer(worker, "red", wait=True, timeout=30)
    finally:
        os.close(holder)
    assert _waiting_on(agy, worker) == ("waiting", request)
    assert _resolved(worker) == []
    answered = agy.client.answer(worker, "red", wait=True, timeout=30)
    assert "Answer: red" in answered["reply"] and _resolved(worker) == ["answered"]


def test_an_answer_stopped_during_startup_keeps_the_question(agy, monkeypatch):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    request = agy.client.status(worker)["pending_input"]["request_id"]
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "3")
    agy.client.answer(worker, "red")
    assert agy.client.stop(worker)["requested"] is True
    agy.client.wait(worker, timeout=30)
    assert _waiting_on(agy, worker) == ("waiting", request)
    assert agy.client.status(worker)["pending_input"]["request_id"] == request
    assert _resolved(worker) == []


def test_an_answer_whose_turn_process_dies_keeps_the_question(agy, monkeypatch):
    import signal
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    request = agy.client.status(worker)["pending_input"]["request_id"]
    monkeypatch.setenv("FAKE_AGY_SLOW_INIT", "5")
    agy.client.answer(worker, "red")
    os.kill(_recorded_turn_pid(agy, worker), signal.SIGKILL)
    assert _wait_until(lambda: agy.client.status(worker)["state"] == "waiting")
    assert _waiting_on(agy, worker) == ("waiting", request)
    assert agy.store.record(worker)["lastTurn"]["status"] == "interrupted"
    assert _resolved(worker) == []


def test_multi_question_and_multi_select_answers(agy):
    from ccx.workers import WorkerClient
    worker = _new(agy, "questions2", wait=True, timeout=30)["worker"]
    pending = agy.client.status(worker)["pending_input"]
    assert [q["multiSelect"] for q in pending["questions"]] == [False, True]
    with pytest.raises(InvalidRequest, match="missing answer"):
        agy.client.answer(worker, options=[(1, "a")])
    answered = WorkerClient().answer(worker, options=[(1, "b"), (2, "x"), (2, "z")],
                                     wait=True, timeout=30)
    assert ("Question: Pick a letter\nAnswer: b\nQuestion: Pick sizes\nAnswer: x, z"
            in answered["reply"])


def test_kill_of_a_waiting_worker_drops_its_question(agy):
    worker = _new(agy, "question", wait=True, timeout=30)["worker"]
    agy.client.kill(worker)
    record = agy.store.record(worker)
    assert record["lifecycle"]["state"] == "dead" and record.get("pendingQuestion") is None
    assert agy.client.status(worker)["pending_input"] is None
    assert _resolved(worker) == ["cancelled"]


def test_events_follow_the_settled_record(agy):
    import threading
    from ccx.workers import WorkerClient
    client = WorkerClient()
    worker = _new(agy)["worker"]
    cursor = client.events(worker, tail=0)["next_cursor"]
    seen: dict = {}

    def follow():
        nonlocal cursor
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and "state" not in seen:
            page = client.events(worker, after=cursor, wait=5)
            cursor = page["next_cursor"]
            for event in page["events"]:
                if event["kind"] == "turn.ended":
                    # Read at once: the record must already be settled.
                    seen["state"] = agy.store.record(worker)["lifecycle"]["state"]
                    seen["report"] = agy.client.report(worker)["turn_ref"]
                    seen["turn_ref"] = event["turn_ref"]
                    return

    reader = threading.Thread(target=follow)
    reader.start()
    agy.client.send(worker, "hello")
    reader.join(40)
    assert seen["state"] == "idle" and seen["report"] == seen["turn_ref"]


def test_a_follower_sees_a_killed_turn_process_end(agy):
    import signal
    from ccx.workers import WorkerClient
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:30", wait=False)
    pid = _recorded_turn_pid(agy, worker)
    assert _wait_until(_tool_running(agy, worker))
    cursor = WorkerClient().events(worker, tail=0)["next_cursor"]
    os.kill(pid, signal.SIGKILL)
    started = time.monotonic()
    ended = None
    for event in WorkerClient().follow(worker, after=cursor, timeout=10, heartbeat=1):
        if event.get("kind") == "turn.ended":
            ended = event
            break
    assert ended is not None and ended["outcome"] == "interrupted"
    assert time.monotonic() - started < 8
    assert agy.store.record(worker)["lifecycle"]["state"] == "idle"
    page = WorkerClient().events(worker, tail=1)
    assert page["state"] == agy.client.status(worker)["state"] == "idle"


def test_kill_ends_a_hung_turn_process(agy, monkeypatch):
    import signal
    monkeypatch.setattr(aw, "FORCE_AFTER_S", 1.0)
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:30", wait=False)
    pid = _recorded_turn_pid(agy, worker)
    assert _wait_until(_tool_running(agy, worker))
    os.kill(pid, signal.SIGSTOP)  # hung: no socket replies, the lock stays held
    started = time.monotonic()
    killed = agy.client.kill(worker, timeout=10)
    assert killed["state"] == "stopped" and time.monotonic() - started < 9
    assert not aw.turn_running(agy.store, agy.store.resolve(worker).worker_id)
    record = agy.store.record(worker)
    assert record["lifecycle"]["state"] == "dead"
    assert record["lastTurn"]["status"] == "interrupted"


def test_force_end_needs_a_matching_identity(agy, monkeypatch):
    worker = _new(agy)["worker"]
    agy.client.send(worker, "sleep:30", wait=False)
    _recorded_turn_pid(agy, worker)
    owner = agy.store.resolve(worker)
    agy.store.mutate_record(worker, patches={"lifecycle.turnStart": "not-its-start"})
    assert aw.force_end_turn(agy.store, owner) is False
    agy.client.kill(worker)


def test_paging_skips_an_unfinished_last_line(agy):
    worker = _new(agy, "one", wait=True, timeout=30)["worker"]
    before = agy.client.conversation_page(worker)["records"]
    owner = agy.store.resolve(worker)
    path = paths.worker_dir(owner.worker_id, agy.store) / "conversation.jsonl"
    with open(path, "ab") as handle:
        handle.write(b'{"type": "record", "turn_id": "x", "items": [')
    assert agy.client.conversation_page(worker)["records"] == before
    agy.client.send(worker, "two")  # the next append starts a fresh line
    texts = [item.get("text") for record in agy.client.conversation_page(worker)["records"]
             for item in record["items"]]
    assert texts == ["one", "echo: one", "two", "echo: two"]


def test_an_oversized_prompt_is_stored_bounded_and_older_history_stays(agy):
    from ccx.agy import journal
    worker = _new(agy, "first", wait=True, timeout=30)["worker"]
    big = "p" * (5 * 1024 * 1024)
    agy.client.send(worker, big)
    owner = agy.store.resolve(worker)
    path = paths.worker_dir(owner.worker_id, agy.store) / "conversation.jsonl"
    assert max(len(line) for line in path.read_bytes().splitlines()) <= journal.STORED_LINE_BYTES
    seen, cursor = [], None
    while True:
        page = agy.client.conversation_page(worker, cursor=cursor, source_record_target=1)
        seen = page["records"] + seen
        cursor = page["older_cursor"]
        if cursor is None:
            break
    items = [item for record in seen for item in record["items"]]
    assert items[0]["text"] == "first"
    cut = items[2]
    assert cut["kind"] == "user-text" and len(cut["text"]) < len(big)
    assert any(mark["source"] == journal.TRUNCATION_SOURCE and mark["path"] == "text"
               for mark in cut["truncations"])
    # The delivery file keeps the whole prompt.
    delivery = aw.read_delivery(agy.store, owner, cut["clientId"])
    assert delivery["text"] == big


def test_caller_limit_applies_to_a_result_cut_at_storage(agy):
    worker = _new(agy, "bigtool:600000", wait=True, timeout=30)["worker"]
    page = agy.client.conversation_page(worker, max_tool_result_bytes=16384)
    tool = next(item for record in page["records"] for item in record["items"]
                if item["kind"] == "tool-call")
    assert len(tool["result"]["content"].encode()) <= 16384
    assert tool["result"]["truncated"] is True
    assert tool["result"]["originalByteCount"] == 600000


def test_lost_delivery_sidecar_falls_back_to_the_turn_log(agy):
    worker = _new(agy, "hi", wait=True, timeout=30)["worker"]
    owner = agy.store.resolve(worker)
    turn_id = agy.store.record(worker)["lastTurn"]["turnId"]
    paths.turn_deliveries_path(owner.worker_id, turn_id, agy.store).unlink()
    assert aw.turn_delivery_ids(agy.store, owner, turn_id) == ["create:initial"]


def test_peek_says_when_the_turn_log_tail_is_partial(agy, monkeypatch):
    from ccx.agy import journal
    worker = _new(agy, "big:3000", wait=True, timeout=30)["worker"]
    monkeypatch.setattr(journal, "TURN_TAIL_BYTES", 300)
    items = agy.client.peek(worker)["items"]
    assert items[0]["kind"] == "truncated" and items[0]["skipped_bytes"] > 0


def test_report_and_peek_status_mix_agy_with_other_engines(agy, capsys):
    from ccx.cli.main import main
    from ccx.ops.creation_steps import prepare_worker
    worker = _new(agy, "alpha", wait=True, timeout=30)["worker"]
    claude = prepare_worker(agy.store, engine="claude", cwd=agy.cwd,
                            worker_id=str(uuid.uuid4()))
    codex = prepare_worker(agy.store, engine="codex", cwd=agy.cwd,
                           worker_id=str(uuid.uuid4()))
    handles = [worker, f"claude:{claude.record['workerId']}",
               f"codex:{codex.record['workerId']}"]
    main(["peek", *handles, "--status", "--json"])
    rows = json.loads(capsys.readouterr().out)["statuses"]
    assert [row["engine"] for row in rows] == ["agy", "claude", "codex"]
    with pytest.raises(SystemExit):
        main(["report", "--json", *handles])
    out = json.loads(capsys.readouterr().out)
    reports = {row["worker"]: row for row in out["reports"]}
    assert reports[worker]["text"] == "echo: alpha"
    assert len(out["reports"]) + len(out["errors"]) == 3


def test_cli_events_and_follow_on_an_agy_worker(agy, capsys):
    from ccx.cli.main import main
    worker = _new(agy, "hi", wait=True, timeout=30)["worker"]
    main(["events", worker, "--json"])
    out = capsys.readouterr().out
    assert "turn.ended" in out
    main(["events", worker, "--follow", "--timeout", "1", "--json"])
    assert "heartbeat" in capsys.readouterr().out


def test_native_fork_copies_history_and_retries_the_same_child(agy, capsys):
    from ccx.cli.main import main
    from ccx import WorkerClient, new_worker_id

    source = _new(agy, "original", wait=True)
    source_id = source["worker_id"]
    child_id = new_worker_id()
    agy.client.kill(source_id)
    before = agy.store.record(source_id)
    main(["fork", source["worker"], "--worker-id", child_id, "--json"])
    fork = json.loads(capsys.readouterr().out)
    assert fork["created"] and fork["native_ready"]
    assert fork["forked_from"]["session_id"] == before["agySession"]["sessionId"]
    assert agy.store.record(source_id) == before
    assert agy.client.status(child_id)["native_id"] != agy.client.status(source_id)["native_id"]
    assert agy.client.status(child_id)["forked_from"] == fork["forked_from"]
    assert agy.client.conversation(child_id)["turns"] == agy.client.conversation(source_id)["turns"]
    assert len([e for e in agy.fake_log() if e.get("method") == "session/prompt"]) == 1

    workers = WorkerClient()
    workers.send(source_id, "source only")
    replay = workers.fork(source_id, worker_id=child_id)
    assert replay["reconciled"] and not replay["created"]
    assert replay["forked_from"] == fork["forked_from"]
    assert workers.send(child_id, "history")["reply"] == "original"
    assert workers.send(source_id, "history")["reply"] == "original|source only"
    assert len([e for e in agy.fake_log() if e.get("method") == "session/fork"]) == 1
    assert [turn["input"][0]["text"] for turn in workers.conversation(child_id)["turns"]] == [
        "original", "history",
    ]


def test_native_fork_waited_first_prompt_is_idempotent(agy):
    from ccx import WorkerClient, new_worker_id

    source = _new(agy, "original", model="gemini-4-neon-low", wait=True)
    workers = WorkerClient()
    child_id = new_worker_id()
    for created in (True, False):
        result = workers.fork(source, worker_id=child_id, model="gemini-4-neon-high",
                              prompt="history", wait=True, timeout=15)
        assert result["created"] is created
        assert result["reply"] == "original"
    assert workers.status(child_id)["requested_effort"] == "high"
    assert workers.status(source)["requested_effort"] == "low"
    with pytest.raises(OperationConflict):
        workers.fork(source, worker_id=child_id, model="gemini-4-neon-high", prompt="different")
    assert len([e for e in agy.fake_log() if e.get("method") == "session/prompt"]) == 2


def test_native_fork_refuses_missing_capability_and_fences_lost_reply(agy, monkeypatch):
    from ccx.errors import CreatePartialFailure
    from ccx import new_worker_id

    empty = _new(agy)
    with pytest.raises(InvalidRequest, match="no native conversation"):
        agy.client.fork(empty)
    source = _new(agy, "original", wait=True)
    child_id = new_worker_id()
    with monkeypatch.context() as legacy:
        legacy.setenv("FAKE_AGY_NO_FORK", "1")
        with pytest.raises(CapabilityUnsupported, match="session/fork"):
            agy.client.fork(source, worker_id=child_id)
    assert child_id not in agy.store.owner_ids()

    monkeypatch.setenv("FAKE_AGY_LOSE_FORK_REPLY", "1")
    for _ in range(2):
        with pytest.raises(CreatePartialFailure) as incomplete:
            agy.client.fork(source, worker_id=child_id, timeout=10)
        assert incomplete.value.worker_id == child_id
    assert len([e for e in agy.fake_log() if e.get("method") == "session/fork"]) == 1
    assert len(agy.store.list_workers(engine="agy")) == 2


def test_native_fork_rejects_busy_and_waiting_source(agy):
    from ccx import new_worker_id

    source = _new(agy, "original", wait=True)
    owner = agy.store.resolve(source["worker"])
    child_id = new_worker_id()
    fd = aw._open_lock(agy.store, owner.worker_id, create=True)
    try:
        assert aw._take_lock(agy.store, owner, fd)
        with pytest.raises(OperationConflict, match="busy"):
            agy.client.fork(source, worker_id=child_id)
    finally:
        os.close(fd)
    agy.store.mutate_record(owner.worker, patches={"lifecycle.state": "waiting"})
    with pytest.raises(OperationConflict, match="waiting"):
        agy.client.fork(source, worker_id=child_id)
    assert child_id not in agy.store.owner_ids()
    assert not [e for e in agy.fake_log() if e.get("method") == "session/fork"]


def test_native_fork_recovers_a_published_record_after_lost_promotion(agy, monkeypatch):
    from ccx import new_worker_id
    from ccx.errors import CreatePartialFailure

    source = _new(agy, "original", wait=True)
    child_id = new_worker_id()
    publish = agy.store.publish_first_record

    def interrupt_after_record(reservation, record):
        def stop(phase):
            assert phase == "after-record"
            raise OSError("injected crash before owner promotion")

        publish(reservation, record, _failpoint=stop)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(agy.store, "publish_first_record", interrupt_after_record)
        with pytest.raises(CreatePartialFailure):
            agy.client.fork(source, worker_id=child_id)

    recovered = agy.client.fork(source, worker_id=child_id)
    assert recovered["reconciled"]
    assert agy.client.send(child_id, "history")["reply"] == "original"
    assert len([e for e in agy.fake_log() if e.get("method") == "session/fork"]) == 1
