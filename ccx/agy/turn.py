"""One agy turn: a detached process that owns the worker until the turn settles.

``python -m ccx.agy.turn --root R --worker W --turn T --lock-fd N``

The launcher (``ccx.agy.worker.start_turn``) takes the worker's ``turn.lock``
flock, records the turn as busy, and hands the locked descriptor to this
process. Holding it for the whole life of this process is what makes this the
worker's single writer. This process checks that it holds that lock, forks
once so it is no child of the sender, binds a small socket for steer, stop,
kill and status, starts its own ``agy acp``, resumes (or creates) the worker's
session, sends the prompt, appends every ``session/update`` to the turn's
JSONL, shuts agy down, writes the settled turn into the record as its last
act, and exits (which releases the lock).
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import Any

from ccx.agy import paths
from ccx.agy.acp import AcpClient, AcpClosed, AcpError

INIT_TIMEOUT_S = 60.0
SESSION_TIMEOUT_S = 90.0
CONFIG_TIMEOUT_S = 30.0
CLOSE_TIMEOUT_S = 5.0
KILL_GRACE_S = 5.0
CONTEXT_PATCH_INTERVAL_S = 2.0
AGENT_EXIT_GRACE_S = 1.0
CAP_POLL_S = float(os.environ.get("CCX_AGY_CAP_POLL_S") or 60.0)
# Text plus earlier answers, as JSON, kept in the record (the full text stays
# in the turn's JSONL). Same budget as Codex reports, well inside the 4 MiB
# record limit.
ANSWERS_MAX_SERIALIZED = 1024 * 1024


class TurnCancelled(Exception):
    """A stop or kill arrived before the prompt reached agy."""


TURN_REF = "ccx-turn:agy:v1:"
# A turn's status as the event feed's outcome (Codex's words).
FEED_OUTCOME = {"completed": "completed", "failed": "failed", "interrupted": "interrupted",
                "cancelled": "interrupted", "budget-stopped": "interrupted"}


def _now_ms() -> int:
    return int(time.time() * 1000)


def _read_json(path) -> dict:
    with open(path, encoding="utf-8") as handle:
        value = json.load(handle)
    if not isinstance(value, dict):
        raise ValueError(f"{path} is not a JSON object")
    return value


def write_json_atomic(path, value: dict) -> None:
    path = os.fspath(path)
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    os.replace(tmp, path)


def choose_permission(options: list) -> dict | None:
    """agy workers run with full permissions: allow, preferring a one-time grant."""
    if not isinstance(options, list):
        return None
    for kind in ("allow_once", "allow_always"):
        for option in options:
            if isinstance(option, dict) and option.get("kind") == kind:
                return option
    return None


class Answers:
    """Split a turn's agent text into answers: text broken by tool work."""

    def __init__(self, on_complete=None):
        self.done: list[str] = []
        self._current: list[str] = []
        self._on_complete = on_complete

    def add(self, text: str) -> None:
        self._current.append(text)

    def boundary(self, **context) -> bool:
        """End the current answer; True when it had text."""
        text = "".join(self._current)
        self._current = []
        if not text.strip():
            return False
        self.done.append(text)
        if self._on_complete is not None:
            self._on_complete(text, **context)
        return True

    def all(self) -> list[str]:
        self.boundary()
        return list(self.done)


def bounded_report(answers: list[str]) -> dict:
    """The record's reply: the last answer, then the newest earlier answers
    that fit with it in :data:`ANSWERS_MAX_SERIALIZED` bytes of JSON."""
    text = answers[-1] if answers else ""
    truncated = False
    size = len(json.dumps(text))
    while size > ANSWERS_MAX_SERIALIZED:
        # Cut in proportion until the JSON fits (escapes make chars uneven).
        text = text[:len(text) * ANSWERS_MAX_SERIALIZED // size - 1]
        size, truncated = len(json.dumps(text)), True
    budget = ANSWERS_MAX_SERIALIZED - len(json.dumps(text))
    kept: list[str] = []
    for answer in reversed(answers[:-1]):
        budget -= len(json.dumps(answer)) + 1
        if budget < 0:
            break
        kept.insert(0, answer)
    return {"text": text, "earlierAnswers": kept, "textTruncated": truncated,
            "answersDropped": max(0, len(answers) - 1 - len(kept))}


class TurnRun:
    def __init__(self, store, owner, turn_id: str, lock_fd: int | None):
        self.store = store
        self.owner = owner
        self.turn_id = turn_id
        self.lock_fd = lock_fd
        self.handle = owner.worker
        self.record = store.record(self.handle)
        self.cwd = self.record["cwd"]
        self.started_ms = _now_ms()
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        # Serializes prompt writes; never held with _lock across a pipe write.
        self._send_lock = threading.Lock()
        from ccx.agy.journal import Journal
        self.journal = Journal(store, owner.worker_id)
        self.answers = Answers(on_complete=self._answer_completed)
        self.answer_count = 0
        self.sent_ids: list[str] = []
        self.tools: dict[str, dict] = {}  # toolCallId -> last known state, in start order
        self.kind = "prompt"
        # A turn that answers a question: the question stays recorded until
        # this turn's prompt is written to agy (``_answer_written``).
        self.start_delivery_id: str | None = None
        self.start_answers: dict | None = None
        self.question_cleared = False
        # requestId -> {"deliveryId", "pending", "kind", "sentAtMs"}
        self.outstanding: dict[int, dict] = {}
        self.deliveries: dict[str, dict] = {}  # deliveryId -> outcome facts
        self.sending = 0  # prompts reserved but not yet registered
        self.first_registered = False  # the turn's own prompt is out
        self.closing = False  # no prompt is out: steers are refused from here
        self.usage_totals = {"inputTokens": 0, "outputTokens": 0}
        self.last_usage: dict | None = None
        self.context: dict | None = None
        self._context_patched_at = 0.0
        self.session_id: str | None = None
        self.resolved_model: str | None = None
        self.client: AcpClient | None = None
        self.process: subprocess.Popen | None = None
        self.agent_closed = False
        self.cancel_requested = False
        self.kill_requested = False
        self.shutdown_requested = False  # ccx shutdown: end the turn, keep the worker
        self.cap_trip: tuple | None = None  # (window, used, cap, group)
        self.cancel_cause: str | None = None  # the first stop/kill/shutdown/cap
        self.terminated = False  # we ended agy ourselves (kill)
        self.settling = False
        self.start_error: str | None = None
        self.server: socket.socket | None = None
        self.socket_path = None
        self.permissions: list[dict] = []
        self.log = open(paths.turn_log_path(owner.worker_id, turn_id, store), "a",
                        encoding="utf-8")

    # --- journal ---------------------------------------------------------

    def mark(self, event_type: str, /, **fields: Any) -> None:
        line = json.dumps({"ts": _now_ms(), "type": event_type, **fields}, ensure_ascii=False)
        with self._lock:
            self.log.write(line + "\n")
            self.log.flush()

    def patch(self, patches: dict | None = None, increments: dict | None = None) -> None:
        self.store.mutate_record(self.handle, patches=patches or None,
                                 increments=increments or None)

    def _delivery_file(self, delivery_id: str):
        return paths.delivery_path(self.owner.worker_id, delivery_id, self.store)

    def _update_delivery(self, delivery_id: str, **changes: Any) -> None:
        path = self._delivery_file(delivery_id)
        try:
            doc = _read_json(path)
        except (OSError, ValueError):
            return
        doc.update(changes)
        doc["updatedAtMs"] = _now_ms()
        write_json_atomic(path, doc)

    # --- agent callbacks ---------------------------------------------------

    def on_update(self, params: dict) -> None:
        update = params.get("update")
        if not isinstance(update, dict):
            return
        kind = update.get("sessionUpdate")
        with self._lock:
            self.mark("update", update=update)
            if kind == "agent_message_chunk":
                content = update.get("content")
                if isinstance(content, dict) and isinstance(content.get("text"), str):
                    self.answers.add(content["text"])
            elif kind in ("tool_call", "tool_call_update"):
                self.answers.boundary()
                self._tool_update(update)
            elif kind in ("agent_thought_chunk", "user_message_chunk"):
                self.answers.boundary()
            elif kind == "usage_update":
                used, size = update.get("used"), update.get("size")
                if type(used) is int and type(size) is int and size > 0:
                    self.context = {
                        "tokens_used": used, "window_size": size,
                        "percent_used": round(100.0 * used / size, 3),
                        "as_of_ms": _now_ms(), "state": "busy",
                    }
        if kind == "usage_update" and self.context is not None:
            now = time.monotonic()
            if now - self._context_patched_at >= CONTEXT_PATCH_INTERVAL_S:
                self._context_patched_at = now
                try:
                    self.patch({"context": dict(self.context)})
                except Exception:
                    pass  # context is advisory; never fail the turn on it
                from ccx.ops.context_events import snapshot
                self.journal.event("context_changed", turn_id=self.turn_id, context=snapshot(
                    {**self.context, "as_of_turn_ref": TURN_REF + self.turn_id,
                     "reason": "usage-update"}))

    def _answer_completed(self, text: str, usage: dict | None = None) -> None:
        """One finished answer: a conversation record and a wake event."""
        from ccx.agy import journal
        self.answer_count += 1
        item_id = f"{self.turn_id}:a{self.answer_count}"
        self.journal.record(journal.record_line(
            self.turn_id, item_id,
            [journal.assistant_item(item_id, text, self.resolved_model)],
            usage=journal.usage_block(usage)))
        self.journal.event("message_completed", turn_id=self.turn_id, item_id=item_id,
                           phase=None, delivery=None, question_count=None)

    def _tool_update(self, update: dict) -> None:
        """Track one tool call (caller holds ``_lock``); journal start and end."""
        from ccx.agy import journal
        from ccx.ops.event_feed import _preview
        call_id = update.get("toolCallId")
        if not isinstance(call_id, str):
            return
        state = self.tools.get(call_id)
        new = state is None
        if new:
            state = self.tools[call_id] = {"toolCallId": call_id, "startedMs": _now_ms()}
        for key in ("name", "title", "kind", "status", "rawOutput", "content"):
            if update.get(key) is not None:
                state[key] = update[key]
        args = update.get("args") if isinstance(update.get("args"), dict) else update.get("rawInput")
        if isinstance(args, dict):
            state["args"] = args
        name = state.get("name") or state.get("title")
        if new:
            self.journal.event("tool_started", turn_id=self.turn_id, tool_use_id=call_id,
                               tool=name, input_preview=_preview(state.get("args")))
        if state.get("status") in ("completed", "failed") and not state.get("finished"):
            state["finished"] = True
            item = journal.tool_item(state)
            raw = state.get("rawOutput")
            self.journal.event(
                "tool_finished", turn_id=self.turn_id, tool_use_id=call_id, tool=name,
                ok=not item["result"]["isError"], status=state.get("status"),
                duration_ms=_now_ms() - state["startedMs"],
                result_preview=_preview(raw.get("output") if isinstance(raw, dict)
                                        and "output" in raw else raw))
            self.journal.record(journal.record_line(
                self.turn_id, call_id, [item], timestamp_ms=state["startedMs"],
                duration_ms=_now_ms() - state["startedMs"]))

    def pending_question(self) -> dict | None:
        """The question a turn ended on: its last tool call, a pending ask_question."""
        if not self.tools:
            return None
        last = self.tools[next(reversed(self.tools))]
        if ((last.get("name") or last.get("title")) != "ask_question"
                or last.get("finished") or last.get("status") not in ("pending", "in_progress")):
            return None
        raw = (last.get("args") or {}).get("questions")
        questions = []
        for entry in raw if isinstance(raw, list) else []:
            if isinstance(entry, dict) and isinstance(entry.get("question"), str):
                options = entry.get("options") if isinstance(entry.get("options"), list) else []
                questions.append({
                    "question": entry["question"],
                    "options": [option for option in options if isinstance(option, str)],
                    "is_multi_select": bool(entry.get("is_multi_select")),
                })
        if not questions:
            return None
        return {"requestId": f"{self.turn_id}:{last['toolCallId']}", "turnId": self.turn_id,
                "toolCallId": last["toolCallId"], "questions": questions,
                "askedAtMs": _now_ms()}

    def on_request(self, method: str, params: dict) -> Any:
        if method == "session/request_permission":
            option = choose_permission(params.get("options"))
            tool = params.get("toolCall") if isinstance(params.get("toolCall"), dict) else {}
            decision = "allow" if option else "cancelled"
            with self._lock:
                self.permissions.append({"toolCallId": tool.get("toolCallId"),
                                         "decision": decision})
            self.mark("permission", decision=decision, option=option,
                      toolCallId=tool.get("toolCallId"), title=tool.get("title"))
            if option is None:
                return {"outcome": {"outcome": "cancelled"}}
            return {"outcome": {"outcome": "selected", "optionId": option["optionId"]}}
        raise NotImplementedError(method)

    def on_response(self, pending) -> None:
        if pending.method == "session/prompt":
            response = getattr(pending, "_response", None) or {}
            result = response.get("result") if isinstance(response, dict) else None
            usage = result.get("usage") if isinstance(result, dict) else None
            with self._lock:
                # A merged turn's answers stay apart; the prompt's usage goes
                # with its last answer, or on its own record if there was none.
                if not self.answers.boundary(usage=usage) and isinstance(usage, dict):
                    from ccx.agy import journal
                    self.journal.record(journal.record_line(
                        self.turn_id, f"{self.turn_id}:usage{pending.id}", [],
                        usage=journal.usage_block(usage)))

    def on_close(self) -> None:
        with self._lock:
            self.agent_closed = True
            self._wake.notify_all()

    # --- agent lifecycle ---------------------------------------------------

    def check_cancel(self) -> None:
        with self._lock:
            if self.cancel_requested:
                raise TurnCancelled()

    def start_agent(self) -> None:
        from ccx.agy.runtime import agy_command, worker_env
        log = open(paths.process_log_path(self.owner.worker_id, self.store), "ab")
        try:
            with self._lock:
                self.check_cancel()
                self.process = subprocess.Popen(
                    agy_command("acp", "--dangerously-skip-permissions"),
                    cwd=self.cwd, env=worker_env(os.environ, worker_id=self.owner.worker_id),
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
                    start_new_session=True, close_fds=True,
                )
        finally:
            log.close()
        self.client = AcpClient(self.process, on_update=self.on_update,
                                on_request=self.on_request, on_close=self.on_close,
                                on_response=self.on_response)
        threading.Thread(target=self._watch_agent, daemon=True).start()
        self.mark("agent-started", pid=self.process.pid)

    def _watch_agent(self) -> None:
        """agy may exit while a command it started still holds its stdout:
        don't wait for an EOF that never comes."""
        self.process.wait()
        time.sleep(AGENT_EXIT_GRACE_S)  # let the reader take what agy wrote
        self.client.abandon()

    def open_session(self) -> dict:
        from ccx.version import ccx_version
        client = self.client
        info = client.initialize(client_name="ccx", client_version=ccx_version(),
                                 timeout=INIT_TIMEOUT_S)
        agent = (info or {}).get("agentInfo") if isinstance(info, dict) else None
        self.mark("initialized", agentInfo=agent,
                  protocolVersion=(info or {}).get("protocolVersion"))
        self.check_cancel()
        binding = self.record.get("agySession")
        session_id = binding.get("sessionId") if isinstance(binding, dict) else None
        if session_id:
            response = client.call("session/resume", {
                "sessionId": session_id, "cwd": self.cwd, "mcpServers": []},
                timeout=SESSION_TIMEOUT_S) or {}
            with self._lock:
                self.session_id = session_id
            self.mark("session-resumed", sessionId=session_id)
        else:
            response = client.call("session/new", {"cwd": self.cwd, "mcpServers": []},
                                   timeout=SESSION_TIMEOUT_S) or {}
            session_id = response.get("sessionId")
            if not isinstance(session_id, str) or not session_id:
                raise AcpError("session/new", {"message": "no sessionId in reply"})
            with self._lock:
                self.session_id = session_id
            self.store.mutate_record(
                self.handle,
                patches={"agySession": {"sessionId": session_id, "boundAtMs": _now_ms(),
                                        "boundByTurn": self.turn_id}},
                expect={"agySession": None})
            self.mark("session-created", sessionId=session_id)
        return response

    def apply_config(self, response: dict) -> None:
        """Ask agy for the recorded model and effort when they differ."""
        args = self.record.get("createArgs") or {}
        options = response.get("configOptions")
        options = options if isinstance(options, list) else []

        def current(config_id):
            for option in options:
                if isinstance(option, dict) and option.get("id") == config_id:
                    return option.get("currentValue")
            return None

        for config_id, wanted in (("model", args.get("model")),
                                  ("thought_level", args.get("effort"))):
            if wanted is None or current(config_id) == wanted:
                continue
            self.check_cancel()
            reply = self.client.call("session/set_config_option", {
                "sessionId": self.session_id, "configId": config_id, "value": wanted,
            }, timeout=CONFIG_TIMEOUT_S) or {}
            if isinstance(reply.get("configOptions"), list):
                options = reply["configOptions"]
            self.mark("config-set", configId=config_id, value=wanted)
        model, level = current("model"), current("thought_level")
        if isinstance(model, str) and model:
            self.resolved_model = f"{model}-{level}" if isinstance(level, str) and level else model
        else:
            models = response.get("models")
            if isinstance(models, dict) and isinstance(models.get("currentModelId"), str):
                self.resolved_model = models["currentModelId"]

    # --- prompts -----------------------------------------------------------

    def _reserve(self, delivery_id: str, kind: str) -> None:
        """Count a prompt as going out (caller holds ``_lock``): the turn
        doesn't settle while it is reserved."""
        self.deliveries[delivery_id] = {"status": "queued", "kind": kind}
        self.sending += 1

    def send_prompt(self, delivery_id: str, text: str, *, kind: str,
                    reserved: bool = False) -> int:
        """Write one prompt to agy. Its delivery reads ``sent`` (may have
        reached agy) before the write starts, and the request is registered
        before it is written, so it can't be answered unseen. A stop that
        arrived first means it is never written."""
        counted = reserved
        with self._send_lock:
            try:
                with self._lock:
                    if self.cancel_requested:
                        raise TurnCancelled()
                    if self.agent_closed or (not reserved and (self.closing or self.settling)):
                        raise AcpClosed("turn is ending")
                    if not reserved:
                        self._reserve(delivery_id, kind)
                        counted = True
                self._update_delivery(delivery_id, status="sent", turnId=self.turn_id)
                with self._lock:
                    self.deliveries[delivery_id]["status"] = "sent"
                    pending = self.client.prepare("session/prompt")
                    self.outstanding[pending.id] = {
                        "deliveryId": delivery_id, "pending": pending, "kind": kind,
                        "sentAtMs": _now_ms(),
                    }
                    self.deliveries[delivery_id]["requestId"] = pending.id
                    if kind != "steer":
                        self.first_registered = True
                    self.sending -= 1
                    counted = False
                    self._wake.notify_all()
                self.mark("prompt-sent", deliveryId=delivery_id, requestId=pending.id,
                          kind=kind)
                self.sent_ids.append(delivery_id)
                try:
                    write_json_atomic(paths.turn_deliveries_path(
                        self.owner.worker_id, self.turn_id, self.store),
                        {"turnId": self.turn_id, "deliveryIds": list(self.sent_ids)})
                except OSError:
                    pass  # the turn log still lists it
                from ccx.agy import journal
                answer = (self.start_answers or {}).get("text") if kind == "answer" else None
                self.journal.record(journal.record_line(
                    self.turn_id, delivery_id,
                    [journal.user_item(delivery_id, text, kind, answer_text=answer)]))
                self.journal.event("delivery_changed", turn_id=self.turn_id,
                                   delivery_id=delivery_id, status="sent")
                self.client.start(pending, {
                    "sessionId": self.session_id,
                    "prompt": [{"type": "text", "text": text}],
                })
            except (TurnCancelled, AcpClosed):
                with self._lock:
                    facts = self.deliveries.get(delivery_id)
                    if facts is not None and facts.get("status") == "queued":
                        facts["status"] = "not-delivered"
                raise
            finally:
                if counted:
                    with self._lock:
                        self.sending -= 1
                        self._wake.notify_all()
        with self._lock:
            cancel = self.cancel_requested
        if cancel:
            self._send_cancel()  # the stop raced the write
        return pending.id

    def _resolve_done(self) -> None:
        """Record every prompt request that has resolved since the last look."""
        with self._lock:
            for request_id, entry in list(self.outstanding.items()):
                pending = entry["pending"]
                if not pending.done():
                    continue
                del self.outstanding[request_id]
                try:
                    result = pending.wait(0) or {}
                    error = None
                    closed = False
                except AcpClosed:
                    result, error, closed = None, "agy exited before the prompt finished", True
                except AcpError as exc:
                    result, error, closed = None, str(exc), False
                usage = result.get("usage") if isinstance(result, dict) else None
                stop = result.get("stopReason") if isinstance(result, dict) else None
                # Resolved while a later prompt is still out: agy merged it
                # into that one. (agy 1.5.29 may or may not report usage here.)
                superseded = (result is not None and stop != "cancelled"
                              and any(other > request_id for other in self.outstanding))
                outcome = ("unknown" if closed else "error" if result is None
                           else "superseded" if superseded else "resolved")
                if isinstance(usage, dict):
                    # Informational: agy may count a superseded prompt's
                    # tokens again in the prompt that carried the turn on.
                    self.last_usage = usage
                    self.usage_totals["inputTokens"] += int(usage.get("inputTokens") or 0)
                    self.usage_totals["outputTokens"] += int(usage.get("outputTokens") or 0)
                self.deliveries[entry["deliveryId"]].update(
                    status=outcome, stopReason=stop, error=error)
                self.mark("prompt-resolved", deliveryId=entry["deliveryId"],
                          requestId=request_id, stopReason=stop, usage=usage,
                          outcome=outcome, error=error)

    def wait_until_settled(self) -> None:
        """Until no prompt is outstanding or reserved; then steers are refused."""
        while True:
            self._resolve_done()
            with self._lock:
                if not self.outstanding and not self.sending:
                    self.closing = True
                    self._wake.notify_all()
                    return
                self._wake.wait(0.1)

    # --- control socket ----------------------------------------------------

    def start_socket(self) -> None:
        from ccx.rpc.transport import ensure_transport_parent, plan_transport
        plan = plan_transport(self.store, target=self.handle)
        ensure_transport_parent(self.store, plan)
        path = os.fspath(plan.final)
        try:
            os.unlink(path)  # we hold the worker lock: any socket here is stale
        except FileNotFoundError:
            pass
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old_umask = os.umask(0o177)
        try:
            server.bind(path)
        finally:
            os.umask(old_umask)
        server.listen(8)
        self.server, self.socket_path = server, path
        threading.Thread(target=self._serve, daemon=True).start()

    def close_socket(self) -> None:
        server, self.server = self.server, None
        if server is None:
            return
        try:
            server.close()
        finally:
            try:
                os.unlink(self.socket_path)
            except OSError:
                pass

    def _serve(self) -> None:
        server = self.server
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            threading.Thread(target=self._serve_one, args=(conn,), daemon=True).start()

    def _serve_one(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(10)
            try:
                data = b""
                while not data.endswith(b"\n") and len(data) < 4 * 1024 * 1024:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                request = json.loads(data.decode("utf-8"))
                reply = self.handle_control(request if isinstance(request, dict) else {})
            except Exception as error:
                reply = {"ok": False, "error": f"{type(error).__name__}: {error}"}
            try:
                conn.sendall((json.dumps(reply) + "\n").encode("utf-8"))
            except OSError:
                pass

    def handle_control(self, request: dict) -> dict:
        op = request.get("op")
        if request.get("workerId") != self.owner.worker_id:
            return {"ok": False, "error": "wrong worker"}
        if op == "status":
            with self._lock:
                return {"ok": True, "turnId": self.turn_id, "settling": self.settling,
                        "outstanding": len(self.outstanding),
                        "deliveries": {key: {k: v for k, v in value.items()}
                                       for key, value in self.deliveries.items()},
                        "sessionId": self.session_id}
        if op == "steer":
            delivery_id, text = request.get("deliveryId"), request.get("text")
            if not isinstance(delivery_id, str) or not isinstance(text, str) or not text.strip():
                return {"ok": False, "error": "steer needs deliveryId and text"}
            wait_s = request.get("waitS")
            deadline = time.monotonic() + (min(float(wait_s), 30.0)
                                           if isinstance(wait_s, (int, float)) else 0.0)
            with self._lock:
                if delivery_id in self.deliveries:
                    status = self.deliveries[delivery_id].get("status")
                    return {"ok": True, "accepted": status not in ("not-delivered", "error"),
                            "duplicate": True, "status": status, "turnId": self.turn_id}
                if self.kind == "compact":
                    # agy would merge it into the compact, whose reply no
                    # reader shows: refuse it, nothing reserved or written.
                    return {"ok": True, "accepted": False, "reason": "the worker is compacting",
                            "turnId": self.turn_id}
                # Starting up: hold the steer until the turn's prompt is out.
                while not (self.first_registered or self.closing or self.settling
                           or self.cancel_requested or self.agent_closed):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return {"ok": True, "accepted": False, "retry": True,
                                "reason": "the turn is starting", "turnId": self.turn_id}
                    self._wake.wait(min(remaining, 0.5))
                if (self.closing or self.settling or self.cancel_requested
                        or self.agent_closed):
                    return {"ok": True, "accepted": False, "reason": "the turn is ending",
                            "turnId": self.turn_id}
                self._reserve(delivery_id, "steer")
            import hashlib
            try:
                write_json_atomic(self._delivery_file(delivery_id), {
                    "deliveryId": delivery_id, "turnId": self.turn_id, "kind": "steer",
                    "text": text,
                    "textSha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                    "status": "queued", "createdAtMs": _now_ms()})
                self.mark("steer-accepted", deliveryId=delivery_id)
            except BaseException:
                with self._lock:
                    self.deliveries[delivery_id]["status"] = "not-delivered"
                    self.sending -= 1
                    self._wake.notify_all()
                raise
            try:
                request_id = self.send_prompt(delivery_id, text, kind="steer", reserved=True)
            except (AcpClosed, TurnCancelled):
                self._update_delivery(delivery_id, status="not-delivered")
                return {"ok": True, "accepted": False, "reason": "the turn is ending",
                        "turnId": self.turn_id}
            return {"ok": True, "accepted": True, "requestId": request_id,
                    "turnId": self.turn_id}
        if op in ("stop", "kill", "shutdown"):
            with self._lock:
                ending = self.settling
                self.cancel_requested = True
                self.cancel_cause = self.cancel_cause or op
                if op == "kill":
                    self.kill_requested = True
                elif op == "shutdown":
                    self.shutdown_requested = True
                self._wake.notify_all()
            self.mark("control", op=op)
            self._send_cancel()
            if op != "stop":
                threading.Thread(target=self._kill_after_grace, daemon=True).start()
            return {"ok": True, "accepted": not ending or op != "stop",
                    "turnId": self.turn_id}
        return {"ok": False, "error": f"unknown op {op!r}"}

    def _watch_caps(self, caps: dict, group_name: str) -> None:
        """Poll agy's usage; cancel the turn when a cap on its group trips.

        A usage read that fails here lets the turn go on (the cap was checked
        before it started); the next poll tries again.
        """
        from ccx.agy import usage
        while True:
            deadline = time.monotonic() + CAP_POLL_S
            while time.monotonic() < deadline:
                with self._lock:
                    if self.settling or self.cancel_requested:
                        return
                time.sleep(min(0.5, CAP_POLL_S))
            try:
                data = usage.read_usage(max_age=CAP_POLL_S / 2)
            except Exception as error:
                self.mark("cap-check-failed", error=str(error))
                continue
            group = next((g for g in usage.groups(data) if g["name"] == group_name), None)
            trip = usage.cap_tripped(group, caps) if group is not None else None
            if trip is None:
                continue
            with self._lock:
                if self.settling or self.cancel_requested:
                    return  # something else already ended the turn
                self.cap_trip = (*trip, group_name)
                self.cancel_requested = True
                self.cancel_cause = "cap"
            self.mark("cap-tripped", window=trip[0], used=trip[1], cap=trip[2],
                      group=group_name)
            self._send_cancel()
            return

    def _send_cancel(self) -> None:
        with self._lock:
            session_id, client = self.session_id, self.client
        if session_id and client is not None and not self.agent_closed:
            try:
                client.notify("session/cancel", {"sessionId": session_id})
            except AcpClosed:
                pass

    def _kill_after_grace(self) -> None:
        deadline = time.monotonic() + KILL_GRACE_S
        while time.monotonic() < deadline:
            with self._lock:
                if (not self.outstanding and not self.sending) or self.agent_closed:
                    break
            time.sleep(0.1)
        self.terminate_agent()

    def terminate_agent(self) -> None:
        with self._lock:
            process = self.process
            if process is None or process.poll() is not None:
                return
            self.terminated = True
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except OSError:
            pass
        try:
            process.wait(2)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except OSError:
                pass

    # --- settle ------------------------------------------------------------

    def outcome(self) -> tuple[str, str | None]:
        """The turn's status, from evidence: what agy answered or what we did.

        A steer agy rejected marks only its own delivery; the turn's status
        comes from the prompts that ran.
        """
        facts = list(self.deliveries.values())
        statuses = [fact.get("status") for fact in facts]
        stops = [fact.get("stopReason") for fact in facts]
        if self.start_error is not None:
            if "sent" in statuses:  # the prompt write itself failed
                return "interrupted", self.start_error
            if self.cancel_requested:
                return "cancelled", None
            return "failed", self.start_error
        if not any(status not in ("queued", "not-delivered") for status in statuses):
            return "cancelled", None  # stopped before the prompt was written
        if "cancelled" in stops or (self.terminated and "unknown" in statuses):
            if self.cancel_cause == "cap" and self.cap_trip is not None:
                window, used, cap, group = self.cap_trip
                return "budget-stopped", (f"usage cap {window} reached for {group}: "
                                          f"{used:g}% used, cap {cap:g}%")
            if self.cancel_cause == "shutdown":
                return "cancelled", "ended by ccx shutdown"
            return "cancelled", None
        if "unknown" in statuses or "sent" in statuses:
            return "interrupted", "agy exited before the turn finished"
        if not any(status in ("resolved", "superseded") for status in statuses):
            errors = [fact.get("error") for fact in facts if fact.get("error")]
            return "failed", errors[-1] if errors else "agy prompt failed"
        return "completed", None

    def settle(self, status: str, error: str | None = None) -> None:
        """Write the settled turn. The caller has already shut agy down."""
        with self._lock:
            self.settling = True
            for facts in self.deliveries.values():
                if facts.get("status") == "queued":
                    facts["status"] = "not-delivered"
                elif facts.get("status") == "sent":
                    facts["status"] = "unknown"
        now = _now_ms()
        delivered = any(facts.get("status") != "not-delivered"
                        for facts in self.deliveries.values())
        answers = self.answers.all()
        report = bounded_report(answers)
        deliveries = [{"deliveryId": key, "status": value.get("status")}
                      for key, value in self.deliveries.items()]
        compact = self.kind == "compact"
        last_turn = {
            "turnId": self.turn_id, "kind": self.kind, "status": status, "error": error,
            "startedAtMs": self.started_ms, "completedAtMs": now,
            "durationMs": now - self.started_ms,
            "stopReason": next((facts.get("stopReason") for facts in
                                reversed(list(self.deliveries.values()))
                                if facts.get("stopReason")), None),
            "usage": self.last_usage, "deliveries": deliveries,
            "sessionId": self.session_id,
            "permissionsGranted": sum(1 for item in self.permissions
                                      if item["decision"] == "allow"),
        }
        question, new_question, resolved = self._settled_question(status, report["text"])
        final_state = ("dead" if self.kill_requested
                       else "waiting" if question is not None else "idle")
        lifecycle = {
            "lifecycle.state": final_state, "lifecycle.since": now,
            "lifecycle.activeTurnId": None, "lifecycle.lastError": error,
            "lifecycle.turnPid": None, "lifecycle.turnStart": None,
            "pendingQuestion": question,
        }
        patches: dict[str, Any] = {**lifecycle, "lastTurn": last_turn}
        if not compact:
            # A conversation turn's reply, even empty: no reader may take an
            # earlier turn's text for this one. A compact is no conversation
            # turn: the last reply and its time stay.
            patches.update({"lastTurnAt": now,
                            "lastReport": {"turnId": self.turn_id, "completedAt": now,
                                           "status": status, **report}})
        if self.context is not None:
            patches["context"] = {**self.context, "state": "idle"}
        if self.resolved_model:
            patches["resolvedModel"] = self.resolved_model
        # Conversation first: a reader of the settled record finds the turn's lines.
        self._record_settle(status, error, now, question if new_question else None)
        increments = {"stats.turns": 1} if delivered and not compact else {}
        for key, value in self.usage_totals.items():
            if value:
                increments[f"stats.{key}"] = value
        self.mark("turn-end", status=status, error=error, answers=len(answers),
                  text="".join(answers[-1:]) if report["textTruncated"] else None)
        try:
            write_json_atomic(paths.turn_report_path(self.owner.worker_id, self.turn_id,
                                                     self.store),
                              {"turnId": self.turn_id, "completedAt": now, "status": status,
                               "error": error, **report})
        except OSError:
            pass  # only older-turn reads lose it
        for delivery_id, facts in self.deliveries.items():
            try:
                self._update_delivery(delivery_id, status=facts.get("status"),
                                      turnId=self.turn_id, settledAtMs=now,
                                      turnStatus=status)
            except OSError:
                pass
        try:
            self.patch(patches, increments)
        except Exception as exc:
            # Leave a settled record whatever happened to the full one.
            self.mark("settle-write-failed", error=repr(exc))
            note = f"the turn's record could not be written in full: {exc}"
            minimal = {
                **lifecycle, "lifecycle.lastError": error or note,
                "lastTurn": {"turnId": self.turn_id, "kind": self.kind, "status": status,
                             "error": error or note, "completedAtMs": now,
                             "deliveries": deliveries},
            }
            if not compact:
                minimal.update({"lastTurnAt": now, "lastReport": {
                    "turnId": self.turn_id, "completedAt": now, "status": status,
                    "text": "", "earlierAnswers": [], "note": note}})
            self.patch(minimal)
        # Events last: whoever reacts to them finds the record settled.
        self._journal_settle(status, error, final_state,
                             question if new_question else None, resolved)

    def _record_identity(self) -> None:
        """Our pid and start time, so kill can end a turn process that hangs."""
        from ccx.store.liveness import proc_start_token
        try:
            self.store.mutate_record(
                self.handle, patches={"lifecycle.turnPid": os.getpid(),
                                      "lifecycle.turnStart": proc_start_token(os.getpid())},
                expect={"lifecycle.activeTurnId": self.turn_id})
        except Exception as exc:  # kill then only asks over the socket
            self.mark("identity-write-failed", error=repr(exc))

    def _answer_written(self) -> None:
        """The answering prompt is in agy: the question is resolved."""
        if self.start_answers is None:
            return
        try:
            self.patch({"pendingQuestion": None})
        except Exception as exc:  # settle clears it instead, as "unknown"
            self.mark("question-clear-failed", error=repr(exc))
            return
        self.question_cleared = True
        self.journal.event("input_resolved", turn_id=self.turn_id,
                           request_id=self.start_answers.get("requestId"),
                           request_kind="question", decision="answered")

    def _settled_question(self, status: str, report_text: str) -> tuple[dict | None, bool, str | None]:
        """(question to record, whether it is new, input_resolved decision or None).

        A new question needs a completed turn that was not killed. The
        question this turn answered stays while its prompt never reached
        agy; a worker that ends dead keeps no question.
        """
        old = None
        if self.start_answers is not None and not self.question_cleared:
            old = self.start_answers.get("question")
        if self.kill_requested:
            return None, False, "cancelled" if old else None
        question = self.pending_question() if status == "completed" else None
        if question is not None:
            question["text"] = report_text
            return question, True, None
        if old:
            start_status = self.deliveries.get(self.start_delivery_id, {}).get("status")
            if start_status in (None, "queued", "not-delivered"):
                return old, False, None
            return None, False, "unknown"  # it may have reached agy
        return None, False, None

    def _record_settle(self, status, error, now, question) -> None:
        """The settled turn's conversation lines, before its record."""
        from ccx.agy import journal
        for tool in self.tools.values():  # calls agy never finished
            if not tool.get("finished"):
                asked = question is not None and tool["toolCallId"] == question["toolCallId"]
                # The question stays pending; anything else ended with the turn.
                tool["status"] = "pending" if asked else "cancelled"
                self.journal.record(journal.record_line(
                    self.turn_id, tool["toolCallId"], [journal.tool_item(tool)],
                    timestamp_ms=tool["startedMs"]))
        if error and status != "completed":
            self.journal.record(journal.record_line(
                self.turn_id, f"{self.turn_id}:error", [journal.error_item(error)]))
        self.journal.record({"type": "turn-end", "turn_id": self.turn_id, "ts_ms": now,
                             "status": status,
                             "usage": journal.usage_block(self.usage_totals or None)})

    def _journal_settle(self, status, error, final_state, question,
                        resolved: str | None = None) -> None:
        """The settled turn's events, after its record."""
        for delivery_id, facts in self.deliveries.items():
            self.journal.event("delivery_changed", turn_id=self.turn_id,
                               delivery_id=delivery_id, status=facts.get("status"))
        if self.kind == "compact":
            self.journal.event("compact_ended", turn_id=self.turn_id,
                               outcome="completed" if status == "completed" else
                               "failed" if status == "failed" else "unknown")
        if resolved is not None:
            self.journal.event("input_resolved", turn_id=self.turn_id,
                               request_id=(self.start_answers or {}).get("requestId"),
                               request_kind="question", decision=resolved)
        if question is not None:
            self.journal.event(
                "input_requested", turn_id=self.turn_id, request_id=question["requestId"],
                native_request_id=question["toolCallId"],
                request={"kind": "question", "turnId": self.turn_id,
                         "questions": question["questions"]})
        if self.kind != "compact":
            # A compact reports only compact_started/compact_ended, as
            # Claude's does: followers must not see a finished user turn.
            self.journal.event("turn_ended", turn_id=self.turn_id,
                               outcome=FEED_OUTCOME.get(status, "unknown"), status=status,
                               error=error)
        self.journal.event("state", **{"from": "busy", "to": final_state})

    def shutdown(self) -> None:
        """End agy; the socket stays up so a kill can still hurry it."""
        client, process = self.client, self.process
        if client is not None and not self.agent_closed and self.session_id:
            try:
                client.call("session/close", {"sessionId": self.session_id},
                            timeout=CLOSE_TIMEOUT_S)
            except (AcpError, AcpClosed, TimeoutError):
                pass
        if client is not None:
            client.close_stdin()
        if process is not None:
            try:
                process.wait(CLOSE_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                self.terminate_agent()

    def release(self) -> None:
        if self.lock_fd is not None:
            try:
                os.close(self.lock_fd)
            finally:
                self.lock_fd = None

    # --- main --------------------------------------------------------------

    def run(self) -> int:
        start_path = paths.turns_dir(self.owner.worker_id, self.store) / f"{self.turn_id}.start.json"
        start = _read_json(start_path)
        delivery_id = start["deliveryId"]
        delivery = _read_json(self._delivery_file(delivery_id))
        text, kind = delivery["text"], start.get("kind", "prompt")
        self.kind = kind
        self._record_identity()
        self.start_socket()
        with self._lock:
            self.deliveries[delivery_id] = {"status": "queued", "kind": kind}
        self.mark("turn-start", turnId=self.turn_id, pid=os.getpid(),
                  deliveryId=delivery_id, kind=kind)
        self.journal.record({"type": "turn-start", "turn_id": self.turn_id,
                             "ts_ms": self.started_ms, "kind": kind})
        self.journal.event("state", **{"from": start.get("fromState") or "idle", "to": "busy"})
        if kind != "compact":
            self.journal.event("turn_started", turn_id=self.turn_id, kind=kind)
        self.start_delivery_id = delivery_id
        self.start_answers = start.get("answers") if isinstance(start.get("answers"), dict) else None
        if kind == "compact":
            self.journal.event("compact_started", turn_id=self.turn_id,
                               operation_id=delivery_id)
        from ccx.agy.runtime import session_open_in_agy
        binding = self.record.get("agySession")
        session_id = binding.get("sessionId") if isinstance(binding, dict) else None
        try:
            if session_id and session_open_in_agy(session_id):
                self.start_error = (
                    f"agy session {session_id} is open in another agy process "
                    "(TUI or CLI); close it there, then send again")
            else:
                self.start_agent()
                response = self.open_session()
                self.apply_config(response)
                self.send_prompt(delivery_id, text, kind=kind)
                self._answer_written()
                caps, group = start.get("caps"), start.get("capGroup")
                if isinstance(caps, dict) and caps and isinstance(group, str):
                    threading.Thread(target=self._watch_caps, args=(caps, group),
                                     daemon=True).start()
                self.wait_until_settled()
        except TurnCancelled:
            pass
        except (AcpError, AcpClosed, TimeoutError, OSError) as exc:
            self.start_error = f"agy turn could not start: {exc}"
        with self._lock:
            self.closing = True  # a steer still waiting for startup is refused
            self._wake.notify_all()
        status, error = self.outcome()
        self.shutdown()
        self.close_socket()
        self.settle(status, error)
        self.release()
        return 0


def holds_worker_lock(store, owner, lock_fd: int | None) -> str | None:
    """None when ``lock_fd`` is this worker's turn.lock and holds its flock."""
    if lock_fd is None:
        return "no lock descriptor was passed"
    try:
        held = os.fstat(lock_fd)
        on_disk = os.stat(paths.turn_lock_path(owner.worker_id, store), follow_symlinks=False)
    except OSError as exc:
        return f"lock check failed: {exc}"
    if (held.st_dev, held.st_ino) != (on_disk.st_dev, on_disk.st_ino):
        return "the passed descriptor is not this worker's turn.lock"
    try:
        # Succeeds on our own lock; fails if another process holds it.
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        return f"the worker's turn lock is held elsewhere: {exc}"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ccx.agy.turn")
    parser.add_argument("--root", required=True)
    parser.add_argument("--worker", required=True)
    parser.add_argument("--turn", required=True)
    parser.add_argument("--lock-fd", type=int, default=None)
    args = parser.parse_args(argv)
    from ccx import constants
    constants.select_root(args.root)
    from ccx.store.root import require_ccx_active
    store = require_ccx_active(constants.CCX_ROOT)
    owner = store.resolve(f"agy:{args.worker}")
    problem = holds_worker_lock(store, owner, args.lock_fd)
    if problem is None:
        lifecycle = store.record(owner.worker).get("lifecycle") or {}
        if lifecycle.get("activeTurnId") != args.turn:
            problem = f"the worker's active turn is {lifecycle.get('activeTurnId')}, not {args.turn}"
    if problem is not None:
        print(f"[agy turn {args.turn}] {problem}", file=sys.stderr, flush=True)
        return 3
    # Fork once: the sender reaps this first process at once, and the turn
    # (reparented to init) keeps the lock descriptor.
    if os.fork() > 0:
        os._exit(0)
    run = TurnRun(store, owner, args.turn, args.lock_fd)
    try:
        return run.run()
    except BaseException as error:
        # Last resort: never leave the record busy behind a dead process.
        try:
            run.mark("turn-process-error", error=repr(error))
        except Exception:
            pass
        try:
            run.terminate_agent()
            run.close_socket()
        except Exception:
            pass
        try:
            if not run.settling:
                run.settle("interrupted", f"turn process failed: {error!r}")
        except Exception:
            pass
        run.release()
        raise


if __name__ == "__main__":
    sys.exit(main())
