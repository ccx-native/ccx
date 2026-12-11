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

import pytest

from ccx import constants
from ccx.agy import paths, runtime
from ccx.agy import worker as aw
from ccx.agy.client import AgyClient
from ccx.agy.turn import Answers, choose_permission
from ccx.errors import (
    CapabilityUnsupported, DeliveryRejected, InvalidRequest, OperationConflict,
    TurnIncomplete,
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
        "BASH_ENV": "/home/x/.ccx/run/claude-bridge.sh",
        "CCX_CALLER_PYTHONPATH": "/user/lib", "PYTHONPATH": "/ccx/pkg:/user/lib",
    }
    worker_id = "22222222-2222-4222-8222-222222222222"
    env = runtime.worker_env(base, worker_id=worker_id)
    assert env["CCX_SELF_WORKER_ID"] == worker_id
    assert env["CCX_SELF_ENGINE"] == "agy"
    assert env["CCX_ROOT"] == str(constants.CCX_ROOT)
    for gone in ("CCX_SELF_SHORT", "CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID",
                 "CLAUDECODE", "BASH_ENV", "CCX_CALLER_PYTHONPATH"):
        assert gone not in env
    assert env["PYTHONPATH"] == "/user/lib"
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
    monkeypatch.setenv("BASH_ENV", "/home/someone/.ccx/run/bridge.sh")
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
    ("ccx.ops.worker_events", "wait_full_uuid_event_page"),
    ("ccx.ops.worker_events", "follow_full_uuid_events"),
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

_WORKS = {"create", "send", "wait", "report", "status", "context", "stop", "kill",
          "resume", "set_model", "set_effort", "models", "capabilities", "list",
          "set_name", "summaries", "recap"}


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
        if name in ("send", "wait", "create"):
            kwargs["timeout"] = 0.01
        if name in ("send", "create"):
            kwargs["wait"] = False
        try:
            getattr(client, name)(**kwargs)
            outcomes[name] = "ok"
        except CapabilityUnsupported as error:
            assert "not supported for agy workers" in str(error), (name, error)
            assert error.engine == "agy"
            outcomes[name] = "refused"
        except TurnIncomplete:
            outcomes[name] = "ok"
    unexpected = {name for name, outcome in outcomes.items() if outcome == "ok"} - _WORKS
    assert not unexpected, f"agy unexpectedly handled: {unexpected}"
    for name in _WORKS & set(outcomes):
        assert outcomes[name] == "ok", (name, outcomes[name])


def test_send_options_other_engines_offer_are_refused(agy):
    from ccx.workers import WorkerClient
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    client = WorkerClient()
    with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
        client.send(worker, "hi", caps={"5h": 50})
    with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
        client.wait(worker, next_turn=True)
    with pytest.raises(CapabilityUnsupported, match="not supported for agy workers"):
        client.create(engine="agy", cwd=agy.cwd, permissions="restricted")


def test_cli_refuses_unsupported_commands_for_agy(agy, capsys):
    from ccx.cli.main import main
    worker = agy.client.create(cwd=agy.cwd)["worker"]
    for argv in (["steer", worker, "x"], ["compact", worker], ["logs", worker],
                 ["history", worker], ["events", worker], ["attach", worker],
                 ["answer", worker, "x"], ["approve", worker], ["reject", worker],
                 ["fork", worker], ["vars", worker], ["notify", worker],
                 ["reconcile", worker, "--delivery-id", "x"]):
        with pytest.raises(SystemExit) as exited:
            main(argv)
        assert exited.value.code == 1, argv
        assert f"{argv[0]} is not supported for agy workers" in capsys.readouterr().err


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
