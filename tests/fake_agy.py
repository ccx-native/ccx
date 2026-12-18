"""A scripted stand-in for ``agy`` (``agy models`` and ``agy acp``).

Reproduces what the 2026-12-11 probes observed of agy 1.5.29 over ACP:
- ``session/prompt`` resolves ``end_turn`` with ``usage``; a second prompt
  sent while one runs resolves the first at once *without* usage, and the
  second carries the turn.
- ``session/cancel`` resolves the running prompt ``cancelled``.
- ``session/request_permission`` goes to the client when a prompt asks.
- ``ask_question`` leaves a pending tool and ends the turn with text.
- sessions persist across processes (``FAKE_AGY_STATE`` directory).

Prompts are scripted by their text:
  ``sleep:S``       run a 'tool' for S seconds (cancellable), then answer
  ``permission``    ask the client for permission, answer with the outcome
  ``question``      ask_question tool left pending, turn ends
  ``questions2``    two questions (the second multi-select) left pending
  ``bigtool:N``     a tool whose output is N characters, then answer
  ``env:NAME``      answer with the value of $NAME in this process
  ``crash``         exit mid-turn without answering
  ``history``       answer with this session's earlier prompts, joined by |
  ``two-answers``   answer, run a tool, answer again
  ``orphan-crash``  start a child that keeps stdout open, then exit mid-turn
  ``silent``        end the turn without any text
  ``big:N``         answer with N characters
  ``ignore-cancel:S`` sleep S seconds whatever a cancel says, then answer
  anything else     answer ``echo: <text>``

  ``/compact``       end the turn without text (agy's compact gives no signal)
  ``reject-me``     rejected with a JSON-RPC error; a running turn goes on

``FAKE_AGY_SLOW_INIT`` (seconds) delays ``initialize``; ``FAKE_AGY_SLOW_EXIT``
delays the exit after stdin closes. ``agy usage --json`` reports the remaining
fractions in ``FAKE_AGY_USAGE`` (JSON ``{"<group>": {"weekly"|"5h": f}}``),
read on every call; 1.0 when absent. ``FAKE_AGY_USAGE_FAIL=1`` makes it fail.
"""

import json
import os
import subprocess
import sys
import threading
import time
import uuid

MODELS = [
    ("gemini-4-neon-high", "Gemini 4 Neon (High)"),
    ("gemini-4-neon-low", "Gemini 4 Neon (Low)"),
    ("gemini-4-carbon-medium", "Gemini 4 Carbon (Medium)"),
    ("gemini-4-carbon-high", "Gemini 4 Carbon (High)"),
    ("gemini-pro-orchestrator", "Orchestrator (Carbon)"),
]

STATE = os.environ.get("FAKE_AGY_STATE") or "/tmp/fake-agy-state"
LOG = os.environ.get("FAKE_AGY_LOG")

write_lock = threading.Lock()
next_id = [1000]
pending_client = {}  # id -> (event, holder)


def log(entry):
    if LOG:
        with open(LOG, "a") as handle:
            handle.write(json.dumps({"pid": os.getpid(), **entry}) + "\n")


def send(message):
    with write_lock:
        sys.stdout.write(json.dumps(message) + "\n")
        sys.stdout.flush()


def update(session_id, payload):
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": session_id, "update": payload}})


def session_path(session_id):
    return os.path.join(STATE, session_id + ".json")


def load(session_id):
    try:
        with open(session_path(session_id)) as handle:
            return json.load(handle)
    except OSError:
        return None


def save(session):
    os.makedirs(STATE, exist_ok=True)
    with open(session_path(session["id"]), "w") as handle:
        json.dump(session, handle)


def config(session):
    return [
        {"id": "model", "name": "Model", "type": "select", "currentValue": session["model"],
         "options": [{"value": v} for v in ("gemini-4-neon", "gemini-4-carbon",
                                             "gemini-pro-orchestrator")]},
        {"id": "thought_level", "name": "Thinking Level", "type": "select",
         "currentValue": session["level"],
         "options": [{"value": v} for v in ("low", "medium", "high")]},
    ]


def ask_client(method, params, timeout=60):
    with write_lock:
        request_id = next_id[0]
        next_id[0] += 1
    event, holder = threading.Event(), {}
    pending_client[request_id] = (event, holder)
    send({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
    event.wait(timeout)
    return holder.get("message")


class Turn:
    """The single running turn of this process."""

    def __init__(self):
        self.lock = threading.Lock()
        self.current = None  # {"id", "session", "cancel": Event}

    def start(self, request_id, session, text):
        with self.lock:
            previous = self.current
            entry = {"id": request_id, "session": session, "cancel": threading.Event(),
                     "texts": [text], "superseded": False}
            if previous is not None:
                # Merge: the newer prompt carries the turn; the older resolves now.
                previous["superseded"] = True
                entry["texts"] = previous["texts"] + [text]
                send({"jsonrpc": "2.0", "id": previous["id"],
                      "result": {"stopReason": "end_turn"}})
            self.current = entry
        threading.Thread(target=self.run, args=(entry,), daemon=True).start()

    def cancel(self):
        with self.lock:
            if self.current is not None:
                self.current["cancel"].set()

    def finish(self, entry, result):
        with self.lock:
            if entry["superseded"]:
                return
            if self.current is entry:
                self.current = None
        send({"jsonrpc": "2.0", "id": entry["id"], "result": result})

    def run(self, entry):
        session = entry["session"]
        sid = session["id"]
        text = entry["texts"][-1]
        usage = {"inputTokens": 100, "outputTokens": 7, "totalTokens": 107}
        update(sid, {"sessionUpdate": "usage_update", "used": 1000 + 10 * len(session["history"]),
                     "size": 1048576})
        if text.startswith("sleep:"):
            seconds = float(text.split(":", 1)[1])
            call = "call_" + uuid.uuid4().hex[:8]
            update(sid, {"sessionUpdate": "tool_call", "toolCallId": call, "name": "run_command",
                         "title": f"sleep {seconds}", "status": "in_progress", "kind": "execute"})
            if entry["cancel"].wait(seconds):
                update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": call,
                             "name": "run_command", "status": "failed"})
                self.finish(entry, {"stopReason": "cancelled", "usage": usage})
                return
            update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": call,
                         "name": "run_command", "status": "completed",
                         "rawOutput": {"output": "done", "exit_code": 0}})
            if entry["superseded"]:
                return
            answer = "slept"
        elif text == "permission":
            reply = ask_client("session/request_permission", {
                "sessionId": sid,
                "toolCall": {"toolCallId": "call_perm", "title": "echo hi", "status": "pending"},
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                            {"optionId": "deny", "name": "Deny", "kind": "reject_once"}]})
            outcome = ((reply or {}).get("result") or {}).get("outcome") or {}
            answer = f"permission:{outcome.get('optionId') or outcome.get('outcome')}"
        elif text == "question":
            update(sid, {"sessionUpdate": "tool_call", "toolCallId": "call_q", "name": "ask_question",
                         "args": {"questions": [{"question": "Pick a color", "options": ["red", "blue"],
                                                 "is_multi_select": False}]},
                         "status": "in_progress", "kind": "other"})
            update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "call_q",
                         "name": "ask_question", "status": "pending", "kind": "other"})
            answer = "\nPick a color\n- [1] red\n- [2] blue\n"
        elif text == "questions2":
            asked = {"questions": [
                {"question": "Pick a letter", "options": ["a", "b"], "is_multi_select": False},
                {"question": "Pick sizes", "options": ["x", "y", "z"], "is_multi_select": True}]}
            update(sid, {"sessionUpdate": "tool_call", "toolCallId": "call_q2",
                         "name": "ask_question", "args": asked, "status": "in_progress",
                         "kind": "other"})
            update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "call_q2",
                         "name": "ask_question", "status": "pending", "kind": "other"})
            answer = "two questions"
        elif text.startswith("bigtool:"):
            command = {"CommandLine": "yes | head"}
            update(sid, {"sessionUpdate": "tool_call", "toolCallId": "call_big",
                         "name": "run_command", "args": command, "status": "in_progress"})
            update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "call_big",
                         "name": "run_command", "args": command, "status": "completed",
                         "rawOutput": {"output": "y" * int(text.split(":", 1)[1]),
                                       "exit_code": 0}})
            answer = "big tool done"
        elif text.startswith("env:"):
            answer = "env=" + os.environ.get(text.split(":", 1)[1], "<unset>")
        elif text == "crash":
            log({"event": "crash"})
            os._exit(3)
        elif text == "orphan-crash":
            child = subprocess.Popen(["sleep", "30"], stdin=subprocess.DEVNULL,
                                     stdout=sys.stdout, start_new_session=True)
            log({"event": "orphan", "pid": child.pid})
            os._exit(3)
        elif text in ("silent", "/compact"):
            session["history"].extend(entry["texts"])
            save(session)
            self.finish(entry, {"stopReason": "end_turn", "usage": usage})
            return
        elif text.startswith("big:"):
            answer = "x" * int(text.split(":", 1)[1])
        elif text.startswith("ignore-cancel:"):
            time.sleep(float(text.split(":", 1)[1]))
            answer = "ignored the cancel"
        elif text == "history":
            answer = "|".join(session["history"])
        elif text == "two-answers":
            update(sid, {"sessionUpdate": "agent_message_chunk",
                         "content": {"type": "text", "text": "working on it"}})
            command = {"CommandLine": "echo hi", "toolSummary": "Say hi"}
            update(sid, {"sessionUpdate": "tool_call", "toolCallId": "call_t", "name": "run_command",
                         "args": command, "rawInput": command, "kind": "execute",
                         "status": "in_progress"})
            update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "call_t",
                         "name": "run_command", "args": command, "status": "completed",
                         "rawOutput": {"output": "Command output:\nhi\n", "exit_code": 0}})
            answer = "final answer"
        else:
            answer = "echo: " + " + ".join(entry["texts"])
        session["history"].extend(entry["texts"])
        save(session)
        update(sid, {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}})
        self.finish(entry, {"stopReason": "end_turn", "usage": usage})


def usage_payload():
    try:
        with open(os.environ["FAKE_AGY_USAGE"]) as handle:
            remaining = json.load(handle)
    except (KeyError, OSError, ValueError):
        remaining = {}
    members = {"Gemini Models": "Gemini 4 Neon, Gemini 4 Carbon, Orchestrator (Carbon)",
               "Claude and GPT models": "Claude Opus 5.5"}
    groups = []
    for name, models in members.items():
        groups.append({"name": name, "description": f"Models within this group: {models}",
                       "buckets": [{"id": f"{name[:6].lower()}-{window}", "window": window,
                                    "remaining_fraction": (remaining.get(name) or {}).get(window, 1.0),
                                    "reset_time": "2026-12-18T00:00:00Z"}
                                   for window in ("weekly", "5h")]})
    return {"status": "SUCCESS", "command": {"name": "usage", "data": {"groups": groups}}}


TURN = Turn()
SESSIONS = {}


def handle(message):
    method, params, rid = message.get("method"), message.get("params") or {}, message.get("id")
    log({"method": method, "params": params if method != "session/prompt" else {
        "sessionId": params.get("sessionId")}})

    def reply(result):
        send({"jsonrpc": "2.0", "id": rid, "result": result})

    def error(text):
        send({"jsonrpc": "2.0", "id": rid, "error": {"code": -32000, "message": text}})

    if method == "initialize":
        time.sleep(float(os.environ.get("FAKE_AGY_SLOW_INIT") or 0))
        reply({"protocolVersion": 1, "agentInfo": {"name": "fake-agy", "version": "0"},
               "agentCapabilities": {"loadSession": True,
                                     "sessionCapabilities": {"resume": {}, "close": {},
                                                             **({} if os.getenv("FAKE_AGY_NO_FORK") else {"fork": {}})}}})
    elif method == "session/new":
        session = {"id": str(uuid.uuid4()), "cwd": params.get("cwd"), "history": [],
                   "model": "gemini-4-neon", "level": "high"}
        save(session)
        SESSIONS[session["id"]] = session
        update(session["id"], {"sessionUpdate": "available_commands_update", "availableCommands": []})
        reply({"sessionId": session["id"], "configOptions": config(session),
               "models": {"currentModelId": "gemini-4-neon-high"}})
    elif method == "session/fork":
        source = load(params.get("sessionId", ""))
        if source is None:
            error("session not found")
            return
        session = {**source, "id": str(uuid.uuid4()), "cwd": params.get("cwd")}
        save(session)
        if os.getenv("FAKE_AGY_LOSE_FORK_REPLY"):
            os._exit(0)
        SESSIONS[session["id"]] = session
        reply({"sessionId": session["id"]})
    elif method == "session/resume":
        session = load(params.get("sessionId", ""))
        if session is None:
            error("session not found")
            return
        SESSIONS[session["id"]] = session
        reply({"sessionId": session["id"], "configOptions": config(session)})
    elif method == "session/set_config_option":
        session = SESSIONS.get(params.get("sessionId"))
        if session is None:
            error("unknown session")
            return
        key, value = params.get("configId"), params.get("value")
        if key == "model":
            session["model"] = value
        elif key == "thought_level":
            session["level"] = value
        else:
            error(f"unknown config {key}")
            return
        save(session)
        reply({"configOptions": config(session)})
    elif method == "session/prompt":
        session = SESSIONS.get(params.get("sessionId"))
        if session is None:
            error("unknown session")
            return
        text = "".join(block.get("text", "") for block in params.get("prompt") or [])
        if text == "reject-me":
            error("prompt rejected")
            return
        TURN.start(rid, session, text)
    elif method == "session/cancel":
        TURN.cancel()
    elif method == "session/close":
        reply({})
    elif rid is not None and method is None:
        entry = pending_client.pop(rid, None)
        if entry:
            entry[1]["message"] = message
            entry[0].set()
    elif rid is not None:
        error(f"unsupported {method}")


def main():
    args = sys.argv[1:]
    if args[:1] == ["models"]:
        print("Fetching available models...", file=sys.stderr)
        for model_id, name in MODELS:
            print(f"{model_id}\t{name}")
        return 0
    if args[:2] == ["usage", "--json"] and os.environ.get("FAKE_AGY_USAGE_FAIL"):
        print("usage unavailable", file=sys.stderr)
        return 1
    if args[:2] == ["usage", "--json"]:
        print(json.dumps(usage_payload()))
        return 0
    if args[:1] != ["acp"]:
        print("fake agy: only 'models', 'usage --json' and 'acp'", file=sys.stderr)
        return 2
    log({"event": "start", "argv": args, "cwd": os.getcwd(),
         "self": os.environ.get("CCX_SELF_WORKER_ID"),
         "engine": os.environ.get("CCX_SELF_ENGINE"),
         "bash_env": os.environ.get("BASH_ENV")})
    for line in sys.stdin:
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if "method" not in message and "id" in message:
            entry = pending_client.pop(message["id"], None)
            if entry:
                entry[1]["message"] = message
                entry[0].set()
            continue
        threading.Thread(target=handle, args=(message,), daemon=True).start()
    log({"event": "eof"})
    time.sleep(float(os.environ.get("FAKE_AGY_SLOW_EXIT") or 0))
    return 0


if __name__ == "__main__":
    sys.exit(main())
