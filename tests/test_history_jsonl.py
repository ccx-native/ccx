"""History selection parity through the CLI, using synthetic sources only."""

import json
import re
from pathlib import Path

import pytest

from ccx import constants
from ccx.agy import journal
from ccx.agy.client import AgyClient
from ccx.cli import main as cli
from ccx.errors import SessionUnavailable
from ccx.ops import conversation as conv
from ccx.store.store import HISTORY_CHECKPOINT
from ccx.workers import WorkerClient

from test_conversation import _codex_turn, _user_message, build_codex
from test_generation_store import A, B, C, add_worker, short_root  # noqa: F401
from test_history import _assistant, _bash, _result, _user, claude_events, write_jsonl
from test_worker_telemetry import original_sources  # noqa: F401


def _read(capsys, *args):
    cli._main(["history", "--jsonl", *args])
    result = capsys.readouterr()
    return [json.loads(line) for line in result.out.splitlines()], result.err


@pytest.fixture
def workers(original_sources, monkeypatch):
    store, cwd = original_sources
    write_jsonl(Path(store.record(A)["transcript"]), claude_events())
    add_worker(store.root, C, "codex", terminal=True)
    thread = _codex_turn([
        _user_message("u", "start"),
        {"type": "reasoning", "id": "r", "summary": []},
        {"type": "agentMessage", "id": "a", "text": "first", "phase": "commentary"},
        _user_message("s", "more"),
        {"type": "commandExecution", "id": "c", "command": "make", "status": "failed",
         "exitCode": 1, "aggregatedOutput": "failed"},
        {"type": "agentMessage", "id": "b", "text": "last", "phase": "final_answer"},
    ])
    thread["turns"].extend(_codex_turn([_user_message("next", "next")], "t2")["turns"])
    conversation = WorkerClient.conversation

    def read(client, worker, **kwargs):
        if worker == f"codex:{C}":
            assert kwargs["_codex_history_db"]
            return build_codex(thread)
        return conversation(client, worker, **kwargs)

    monkeypatch.setattr(WorkerClient, "conversation", read)
    monkeypatch.setenv("CCX_AGY_BIN", "unused")
    agy = AgyClient(store).create(cwd=str(cwd))["worker"]  # record only, no prompt
    log = journal.Journal(store, store.resolve(agy).worker_id)
    for i, (kind, items) in enumerate([
        ("prompt", [journal.user_item("u", "start", "prompt"),
                    journal.user_item("s", "more", "steer"),
                    journal.tool_item({"name": "run_command", "args": {"CommandLine": "make"},
                                       "status": "failed", "rawOutput": {"output": "failed"}}),
                    journal.assistant_item("a", "done", None)]),
        ("compact", [journal.user_item("k", "/compact", "compact"),
                     journal.assistant_item("b", "internal", None)]),
        ("answer", [journal.user_item("r", "wrapper", "answer", "blue")]),
    ]):
        ts = 1_780_000_000_000 + i * 60_000
        log.record({"type": "turn-start", "turn_id": kind, "kind": kind, "ts_ms": ts})
        log.record(journal.record_line(kind, kind, items))
        log.record({"type": "turn-end", "turn_id": kind, "status": "completed", "ts_ms": ts})
    return f"claude:{A}", f"codex:{C}", agy


def _addresses(text):
    turn = None
    for line in text.splitlines():
        if match := re.match(r"━━ #(\d+)", line):
            turn = match[1]
        elif match := re.match(r"\s*#(\d+\.\d+) ", line):
            yield "#" + match[1]
        elif match := re.match(r"\s*\[?\.(\d+)", line):
            yield f"#{turn}.{match[1]}"


@pytest.mark.parametrize("flags", [
    ["--turns", "1-2"], ["--turns", "-1"], ["--turns", "2,1.0,1.1"],
    ["--role", "user"], ["--role", "assistant,notify"], ["--role", "final"],
    ["--grep", ".", "--limit", "2"], ["--cmd", "python|make"], ["--errors"],
    ["--grep", "failed", "--role", "output"], ["--grep", ".", "-C", "0"],
    ["--errors", "-C", "1", "--role", "user,tool,output"],
    ["--since", "2026-11-02T10:01:00Z", "--until", "2026-11-02T10:04:00Z", "--role", "user"],
    ["--grep", ".", "--since", "2026-11-02T10:01:00Z", "--until", "2026-11-02T10:04:00Z"],
])
def test_same_message_addresses_as_text(workers, capsys, flags):
    for worker in workers:
        cli._main(["history", worker, *flags])
        expected = list(_addresses(capsys.readouterr().out))
        rows, _ = _read(capsys, worker, *flags)
        assert [r["address"] for r in rows] == expected
        for row in rows:
            assert row["worker"] == worker and row["engine"] == worker.split(":")[0]
            assert row["address"] == f"#{row['turn']}.{row['n']}"
            assert None not in row.values()


def test_defaults_and_per_worker_hit_limit(workers, capsys):
    rows, err = _read(capsys, *workers)
    assert not err
    assert list(dict.fromkeys(r["worker"] for r in rows)) == list(workers)
    codex = [r for r in rows if r["engine"] == "codex"]
    assert [r["address"] for r in codex] == ["#1.0", "#1.2", "#1.3", "#1.4", "#1.5", "#2.0"]
    assert codex[1]["kind"] == "commentary" and "final" not in codex[1]
    assert codex[2]["role"] == "steer" and codex[4]["final"] == "final"
    agy = [r for r in rows if r["engine"] == "agy"]
    assert agy[-1]["text"] == "blue" and agy[-2]["role"] == "compact"
    assert agy[-2]["text"] == "" and "out" not in agy[-2]
    tool = next(r for r in rows if r["role"] == "tool")
    assert tool["tool"] == "Bash" and tool["err"] and tool["dur"] == 90
    assert tool["ts"] == "2026-11-02T10:00:30Z" and "out" not in tool
    rows, err = _read(capsys, *workers, "--grep", ".", "--limit", "1")
    assert [r["worker"] for r in rows] == list(workers)
    assert err.count("newest 1 shown") == 3 and "next:" not in err


def test_checkpoint_window_and_whole_tool_output(original_sources, monkeypatch, capsys):
    store, _ = original_sources
    prompts = [_user(f"u{i}", f"prompt {i}", i) for i in range(40)]
    output = "x" * 8000 + "\nend"
    write_jsonl(Path(store.record(A)["transcript"]), [
        *prompts, _assistant("a", 41, _bash("t", "make test", "Run tests")),
        _result("r", "t", output, 42)])
    write_jsonl(Path(store.record(B)["transcript"]), prompts)
    cli._main(["history", A])
    capsys.readouterr()
    sidecar = store.worker_path(A).parent / HISTORY_CHECKPOINT
    offset = json.loads(sidecar.read_bytes())["data"]["offset"]
    offsets = []
    build = conv.build_claude

    def track(*args, **kwargs):
        offsets.append(kwargs["after_offset"])
        return build(*args, **kwargs)

    monkeypatch.setattr(conv, "build_claude", track)
    rows, err = _read(capsys, A)
    assert offsets == [offset] and offset > 0
    assert "last 30 of 40" in err and rows[0]["address"] == "#11.0"
    assert rows[-1]["address"] == "#40.1" and "out" not in rows[-1]
    assert rows[-1]["out_cut"] == {"returned_bytes": 4096, "original_bytes": len(output)}
    rows, err = _read(capsys, A, B, "--full")
    assert offsets == [offset, offset, 0] and err.count("last 10 of 40") == 2
    assert [r["turn"] for r in rows if r["role"] == "user"] == list(range(31, 41)) * 2
    assert rows[10]["out"] == output and "out_cut" not in rows[10]
    rows, _ = _read(capsys, A, "--role", "output", "--max-chars", "4")
    assert rows[0]["out"] == "xxxx" and rows[0]["cmd"] == "make"
    assert rows[0]["cut"] == {"cmd": 9, "desc": 9, "out": len(output)}
    rows, _ = _read(capsys, A, "--turns", "40.1", "--role", "output")
    assert rows[0]["out"] == output and "cut" not in rows[0]


def test_unicode_cuts_compaction_and_notes(original_sources, capsys):
    store, _ = original_sources
    path = Path(store.record(A)["transcript"])
    body = "λ\n" * 2000
    write_jsonl(path, [*claude_events(), _user("last", body, 50)])
    with path.open("ab") as f:
        f.write(b"broken\n")
    rows, err = _read(capsys, A)
    assert rows[-1]["text"] == body[:3000] and rows[-1]["cut"] == {"text": len(body)}
    assert f"claude:{A}" in err and "malformed" in err
    last_address = rows[-1]["address"]
    compact = next(r for r in rows if r["role"] == "compact")
    rows, _ = _read(capsys, A, "--turns", compact["address"], "--max-chars", "20")
    assert rows[0]["cut"]["text"] > 20 and rows[0]["text"].endswith("Run the suite.")
    rows, err = _read(capsys, A, "--turns", "0.0," + last_address)
    assert "no message #0.0" in err and "cut" not in rows[0]
    assert rows[0]["text"] == body


def test_jsonl_view_refusal_and_unreadable_worker(workers, monkeypatch, capsys):
    def fail(*args, **kwargs):
        raise SessionUnavailable("cannot access source")

    monkeypatch.setattr(WorkerClient, "conversation", fail)
    with pytest.raises(SystemExit) as exc:
        cli._main(["history", workers[1], "--jsonl", "--view", "chat"])
    result = capsys.readouterr()
    assert exc.value.code == 1 and not result.out and "--view" in result.err
    with pytest.raises(SystemExit) as exc:
        cli._main(["history", workers[1], workers[0], "--jsonl"])
    result = capsys.readouterr()
    assert exc.value.code == constants.EXIT_UNAVAILABLE and workers[1] in result.err
    assert {json.loads(line)["worker"] for line in result.out.splitlines()} == {workers[0]}


def test_tool_previews_and_output_opt_in(original_sources, capsys):
    store, _ = original_sources
    write_jsonl(Path(store.record(A)["transcript"]), [
        _user("u", "start", 0),
        _assistant("a", 1, _bash("tool", "make", "first line\nmore"),
                   {"type": "tool_use", "name": "Read", "id": "read",
                    "input": {"file_path": "x" * 800}}),
        _result("r", "tool", "result", 2)])
    rows, _ = _read(capsys, A, "--turns", "1.1,1.2")
    assert rows[0]["desc_cut"] and "out" not in rows[0] and "cmd_cut" not in rows[0]
    assert rows[1]["cmd_cut"] and "desc" not in rows[1]
    rows, _ = _read(capsys, A, "--turns", "1.1", "--full", "--max-chars", "2")
    assert rows[0]["out"] == "result" and "cut" not in rows[0]
    assert _read(capsys, A, "--grep", "absent") == ([], "")


def test_addressed_notification_uses_the_whole_result(short_root, monkeypatch, capsys):  # noqa: F811
    add_worker(short_root, C, "codex", terminal=True)
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    report = "x" * 6000 + "end"

    def read(client, worker, *, max_tool_result_bytes, **kwargs):
        return build_codex(_codex_turn([
            {"type": "functionCallOutput", "id": "result", "name": "worker_notification",
             "namespace": "ccx", "output": json.dumps({"report": report})},
        ]), max_tool_result_bytes=max_tool_result_bytes)

    monkeypatch.setattr(WorkerClient, "conversation", read)
    rows, _ = _read(capsys, C, "--turns", "1.0")
    assert rows[0]["role"] == "notify" and rows[0]["text"] == report
