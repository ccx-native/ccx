"""One agy turn: a detached process that owns the worker until the turn settles.

``python -m ccx.agy.turn --root R --worker W --turn T --lock-fd N``

The launcher (``ccx.agy.worker.start_turn``) takes the worker's ``turn.lock``
flock, records the turn as busy, and hands the locked descriptor to this
process. Holding it for the whole life of this process is what makes this the
worker's single writer. This process starts its own ``agy acp``, resumes (or
creates) the worker's session, sends the prompt, appends every
``session/update`` to the turn's JSONL, serves a small socket for steer, stop,
kill and status, writes the settled turn into the record, and exits.
"""

from __future__ import annotations

import argparse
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

    def __init__(self):
        self.done: list[str] = []
        self._current: list[str] = []

    def add(self, text: str) -> None:
        self._current.append(text)

    def boundary(self) -> None:
        text = "".join(self._current)
        self._current = []
        if text.strip():
            self.done.append(text)

    def all(self) -> list[str]:
        self.boundary()
        return list(self.done)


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
        self.answers = Answers()
        # requestId -> {"deliveryId", "pending", "sentAtMs"}
        self.outstanding: dict[int, dict] = {}
        self.deliveries: dict[str, dict] = {}  # deliveryId -> outcome facts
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
        self.settling = False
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
            elif kind in ("tool_call", "tool_call_update", "agent_thought_chunk",
                          "user_message_chunk"):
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

    def on_request(self, method: str, params: dict) -> Any:
        if method == "session/request_permission":
            option = choose_permission(params.get("options"))
            tool = params.get("toolCall") if isinstance(params.get("toolCall"), dict) else {}
            self.mark("permission", decision="allow" if option else "cancelled",
                      option=option, toolCallId=tool.get("toolCallId"),
                      title=tool.get("title"))
            if option is None:
                return {"outcome": {"outcome": "cancelled"}}
            return {"outcome": {"outcome": "selected", "optionId": option["optionId"]}}
        raise NotImplementedError(method)

    def on_close(self) -> None:
        with self._lock:
            self.agent_closed = True
            self._wake.notify_all()

    # --- agent lifecycle ---------------------------------------------------

    def start_agent(self) -> None:
        from ccx.agy.runtime import agy_command, worker_env
        log = open(paths.process_log_path(self.owner.worker_id, self.store), "ab")
        try:
            self.process = subprocess.Popen(
                agy_command("acp", "--dangerously-skip-permissions"),
                cwd=self.cwd, env=worker_env(os.environ, worker_id=self.owner.worker_id),
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
                start_new_session=True, close_fds=True,
            )
        finally:
            log.close()
        self.client = AcpClient(self.process, on_update=self.on_update,
                                on_request=self.on_request, on_close=self.on_close)
        self.mark("agent-started", pid=self.process.pid)

    def open_session(self) -> dict:
        from ccx.version import ccx_version
        client = self.client
        info = client.initialize(client_name="ccx", client_version=ccx_version(),
                                 timeout=INIT_TIMEOUT_S)
        agent = (info or {}).get("agentInfo") if isinstance(info, dict) else None
        self.mark("initialized", agentInfo=agent,
                  protocolVersion=(info or {}).get("protocolVersion"))
        binding = self.record.get("agySession")
        session_id = binding.get("sessionId") if isinstance(binding, dict) else None
        if session_id:
            response = client.call("session/resume", {
                "sessionId": session_id, "cwd": self.cwd, "mcpServers": []},
                timeout=SESSION_TIMEOUT_S) or {}
            self.session_id = session_id
            self.mark("session-resumed", sessionId=session_id)
        else:
            response = client.call("session/new", {"cwd": self.cwd, "mcpServers": []},
                                   timeout=SESSION_TIMEOUT_S) or {}
            session_id = response.get("sessionId")
            if not isinstance(session_id, str) or not session_id:
                raise AcpError("session/new", {"message": "no sessionId in reply"})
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

    def send_prompt(self, delivery_id: str, text: str, *, kind: str) -> int:
        with self._lock:
            if self.settling or self.agent_closed:
                raise AcpClosed("turn is settling")
            pending = self.client.request("session/prompt", {
                "sessionId": self.session_id,
                "prompt": [{"type": "text", "text": text}],
            })
            self.outstanding[pending.id] = {
                "deliveryId": delivery_id, "pending": pending, "kind": kind,
                "sentAtMs": _now_ms(),
            }
            self.deliveries[delivery_id] = {"requestId": pending.id, "status": "sent"}
            self.mark("prompt-sent", deliveryId=delivery_id, requestId=pending.id, kind=kind)
        self._update_delivery(delivery_id, status="sent", turnId=self.turn_id)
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
                except AcpClosed:
                    result, error = None, "agy exited before the prompt finished"
                except AcpError as exc:
                    result, error = None, str(exc)
                usage = result.get("usage") if isinstance(result, dict) else None
                stop = result.get("stopReason") if isinstance(result, dict) else None
                superseded = (result is not None and usage is None
                              and bool(self.outstanding))
                outcome = ("superseded" if superseded else
                           "error" if result is None else "resolved")
                if isinstance(usage, dict):
                    self.last_usage = usage
                    self.usage_totals["inputTokens"] += int(usage.get("inputTokens") or 0)
                    self.usage_totals["outputTokens"] += int(usage.get("outputTokens") or 0)
                self.deliveries[entry["deliveryId"]].update(
                    status=outcome, stopReason=stop, error=error)
                self.mark("prompt-resolved", deliveryId=entry["deliveryId"],
                          requestId=request_id, stopReason=stop, usage=usage,
                          outcome=outcome, error=error)

    def wait_until_settled(self) -> None:
        while True:
            self._resolve_done()
            with self._lock:
                if not self.outstanding:
                    return
                if self.agent_closed:
                    # The reader closed every pending request; record them.
                    continue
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

    def _serve(self) -> None:
        while True:
            try:
                conn, _ = self.server.accept()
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
                        "deliveries": dict(self.deliveries),
                        "sessionId": self.session_id}
        if op == "steer":
            delivery_id, text = request.get("deliveryId"), request.get("text")
            if not isinstance(delivery_id, str) or not isinstance(text, str) or not text.strip():
                return {"ok": False, "error": "steer needs deliveryId and text"}
            with self._lock:
                if delivery_id in self.deliveries:
                    return {"ok": True, "accepted": True, "duplicate": True,
                            "turnId": self.turn_id}
                if (self.settling or self.agent_closed or self.cancel_requested
                        or self.session_id is None or not self.outstanding):
                    return {"ok": True, "accepted": False, "reason": "turn is ending",
                            "turnId": self.turn_id}
                try:
                    request_id = self.send_prompt(delivery_id, text, kind="steer")
                except AcpClosed:
                    return {"ok": True, "accepted": False, "reason": "turn is ending",
                            "turnId": self.turn_id}
            return {"ok": True, "accepted": True, "requestId": request_id,
                    "turnId": self.turn_id}
        if op in ("stop", "kill"):
            with self._lock:
                self.cancel_requested = True
                if op == "kill":
                    self.kill_requested = True
                session_id = self.session_id
                self._wake.notify_all()
            if session_id and self.client is not None and not self.agent_closed:
                try:
                    self.client.notify("session/cancel", {"sessionId": session_id})
                except AcpClosed:
                    pass
            self.mark("control", op=op)
            if op == "kill":
                threading.Thread(target=self._kill_after_grace, daemon=True).start()
            return {"ok": True, "accepted": True, "turnId": self.turn_id}
        return {"ok": False, "error": f"unknown op {op!r}"}

    def _kill_after_grace(self) -> None:
        deadline = time.monotonic() + KILL_GRACE_S
        while time.monotonic() < deadline:
            with self._lock:
                if not self.outstanding or self.agent_closed:
                    break
            time.sleep(0.1)
        self.terminate_agent()

    def terminate_agent(self) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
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

    def settle(self, status: str, *, error: str | None = None,
               delivery_status: str | None = None) -> None:
        with self._lock:
            self.settling = True
        answers = self.answers.all()
        now = _now_ms()
        for delivery_id, facts in self.deliveries.items():
            if delivery_status is not None and facts.get("status") in ("queued", "sent"):
                facts["status"] = delivery_status
        last_turn = {
            "turnId": self.turn_id, "status": status, "error": error,
            "startedAtMs": self.started_ms, "completedAtMs": now,
            "durationMs": now - self.started_ms,
            "stopReason": next((facts.get("stopReason") for facts in
                                reversed(list(self.deliveries.values()))
                                if facts.get("stopReason")), None),
            "usage": self.last_usage,
            "deliveries": [
                {"deliveryId": key, "status": value.get("status")}
                for key, value in self.deliveries.items()
            ],
            "sessionId": self.session_id,
            "permissionsGranted": len(self.permissions),
        }
        final_state = "dead" if self.kill_requested else "idle"
        patches: dict[str, Any] = {
            "lifecycle.state": final_state, "lifecycle.since": now,
            "lifecycle.activeTurnId": None, "lifecycle.turnPid": None,
            "lifecycle.lastError": error,
            "lastTurn": last_turn, "lastTurnAt": now,
        }
        if answers:
            patches["lastReport"] = {
                "turnId": self.turn_id, "text": answers[-1],
                "earlierAnswers": answers[:-1], "completedAt": now,
                "status": status,
            }
        if self.context is not None:
            patches["context"] = {**self.context, "state": "idle"}
        if self.resolved_model:
            patches["resolvedModel"] = self.resolved_model
        increments = {"stats.turns": 1} if self.deliveries else {}
        for key, value in self.usage_totals.items():
            if value:
                increments[f"stats.{key}"] = value
        self.mark("turn-end", status=status, error=error, answers=len(answers))
        self.patch(patches, increments)
        for delivery_id, facts in self.deliveries.items():
            self._update_delivery(delivery_id, status=facts.get("status"),
                                  turnId=self.turn_id, settledAtMs=now)

    def shutdown(self) -> None:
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
        if self.server is not None:
            try:
                self.server.close()
            finally:
                try:
                    os.unlink(self.socket_path)
                except OSError:
                    pass

    # --- main --------------------------------------------------------------

    def run(self) -> int:
        start_path = paths.turns_dir(self.owner.worker_id, self.store) / f"{self.turn_id}.start.json"
        start = _read_json(start_path)
        delivery_id = start["deliveryId"]
        delivery = _read_json(self._delivery_file(delivery_id))
        text, kind = delivery["text"], start.get("kind", "prompt")
        self.deliveries[delivery_id] = {"status": "queued"}
        self.mark("turn-start", turnId=self.turn_id, pid=os.getpid(),
                  deliveryId=delivery_id, kind=kind)
        try:
            self.patch({"lifecycle.turnPid": os.getpid()})
        except Exception:
            pass
        from ccx.agy.runtime import session_open_in_agy
        binding = self.record.get("agySession")
        session_id = binding.get("sessionId") if isinstance(binding, dict) else None
        if session_id and session_open_in_agy(session_id):
            self.settle("failed", delivery_status="not-delivered", error=(
                f"agy session {session_id} is open in another agy process "
                "(TUI or CLI); close it there, then send again"))
            return 0
        try:
            self.start_agent()
            response = self.open_session()
            self.apply_config(response)
            self.start_socket()
            self.send_prompt(delivery_id, text, kind=kind)
        except (AcpError, AcpClosed, TimeoutError, OSError) as exc:
            sent = self.deliveries[delivery_id].get("status") == "sent"
            self.settle("failed", error=f"agy turn could not start: {exc}",
                        delivery_status="unknown" if sent else "not-delivered")
            if not sent:
                self.deliveries[delivery_id]["status"] = "not-delivered"
            self.shutdown()
            return 0
        self.wait_until_settled()
        statuses = [facts.get("status") for facts in self.deliveries.values()]
        stops = [facts.get("stopReason") for facts in self.deliveries.values()]
        if self.cancel_requested or "cancelled" in stops:
            # A kill may end agy before it answers the cancel: still cancelled.
            self.settle("cancelled", delivery_status="unknown")
        elif self.agent_closed and "error" in statuses:
            self.settle("interrupted", error="agy exited before the turn finished",
                        delivery_status="unknown")
        elif "error" in statuses:
            errors = [facts.get("error") for facts in self.deliveries.values()
                      if facts.get("error")]
            self.settle("failed", error=errors[-1] if errors else "agy prompt failed")
        else:
            self.settle("completed")
        self.shutdown()
        return 0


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
    run = TurnRun(store, owner, args.turn, args.lock_fd)
    try:
        return run.run()
    except BaseException as error:
        # Last resort: never leave the record busy behind a dead process.
        try:
            if not run.settling:
                run.settle("interrupted", error=f"turn process failed: {error!r}",
                           delivery_status="unknown")
        except Exception:
            pass
        try:
            run.shutdown()
        except Exception:
            pass
        raise


if __name__ == "__main__":
    sys.exit(main())
