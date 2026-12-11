"""A small Agent Client Protocol (ACP v1) client over a child's stdio.

Agent-agnostic: JSON-RPC 2.0 framing, one line per message. Requests the agent
sends to the client go to ``on_request``; ``session/update`` notifications go
to ``on_update``. Nothing here knows about agy or ccx records.
"""

from __future__ import annotations

import json
import subprocess
import threading
from typing import Any, Callable

PROTOCOL_VERSION = 1

# A turn can emit very large tool output in one update; bound one line so a
# runaway agent cannot exhaust memory.
MAX_LINE_BYTES = 64 * 1024 * 1024


class AcpError(Exception):
    """The agent answered a request with a JSON-RPC error."""

    def __init__(self, method: str, error: Any):
        message = error.get("message") if isinstance(error, dict) else str(error)
        super().__init__(f"{method}: {message}")
        self.method = method
        self.error = error


class AcpClosed(Exception):
    """The agent's stdout ended (it exited) before a reply arrived."""


class Pending:
    """One outstanding request; ``wait`` returns its result or raises."""

    def __init__(self, method: str, request_id: int):
        self.method = method
        self.id = request_id
        self._event = threading.Event()
        self._response: dict | None = None
        self._closed = False

    def _resolve(self, response: dict) -> None:
        self._response = response
        self._event.set()

    def _close(self) -> None:
        self._closed = True
        self._event.set()

    def done(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout: float | None = None) -> Any:
        if not self._event.wait(timeout):
            raise TimeoutError(f"{self.method}: no reply within {timeout}s")
        if self._response is None:
            raise AcpClosed(f"{self.method}: agent exited before replying")
        if "error" in self._response:
            raise AcpError(self.method, self._response["error"])
        return self._response.get("result")


class AcpClient:
    """Drive one ACP agent process. Thread-safe writes; one reader thread."""

    def __init__(self, process: subprocess.Popen, *,
                 on_update: Callable[[dict], None] | None = None,
                 on_request: Callable[[str, dict], Any] | None = None,
                 on_close: Callable[[], None] | None = None,
                 on_response: Callable[[Pending], None] | None = None):
        self.process = process
        self._on_update = on_update or (lambda params: None)
        self._on_request = on_request
        self._on_close = on_close or (lambda: None)
        # Called on the reader thread as each response arrives, so it is
        # ordered with the session/update notifications around it.
        self._on_response = on_response or (lambda pending: None)
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._next_id = 1
        self._pending: dict[int, Pending] = {}
        self._closed = False
        self._abandoned = False
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()

    @property
    def closed(self) -> bool:
        return self._closed

    def _write(self, message: dict) -> None:
        data = (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")
        with self._write_lock:
            stdin = self.process.stdin
            if stdin is None or stdin.closed:
                raise AcpClosed("agent stdin is closed")
            try:
                stdin.write(data)
                stdin.flush()
            except (BrokenPipeError, ValueError, OSError) as error:
                raise AcpClosed(f"agent stdin write failed: {error}") from error

    def prepare(self, method: str) -> Pending:
        """Allocate and register a request without writing it (see ``start``),
        so a caller can record the id before the request can be answered."""
        with self._state_lock:
            if self._closed:
                raise AcpClosed(f"{method}: agent already exited")
            request_id = self._next_id
            self._next_id += 1
            pending = Pending(method, request_id)
            self._pending[request_id] = pending
        return pending

    def start(self, pending: Pending, params: dict) -> None:
        """Write a prepared request. If the write fails, ``pending`` closes."""
        try:
            self._write({"jsonrpc": "2.0", "id": pending.id,
                         "method": pending.method, "params": params})
        except AcpClosed:
            with self._state_lock:
                self._pending.pop(pending.id, None)
            pending._close()
            raise

    def request(self, method: str, params: dict) -> Pending:
        pending = self.prepare(method)
        self.start(pending, params)
        return pending

    def call(self, method: str, params: dict, *, timeout: float | None = None) -> Any:
        return self.request(method, params).wait(timeout)

    def notify(self, method: str, params: dict) -> None:
        self._write({"jsonrpc": "2.0", "method": method, "params": params})

    def initialize(self, *, client_name: str, client_version: str,
                   timeout: float = 60) -> dict:
        return self.call("initialize", {
            "protocolVersion": PROTOCOL_VERSION,
            "clientCapabilities": {
                "fs": {"readTextFile": False, "writeTextFile": False},
                "terminal": False,
            },
            "clientInfo": {"name": client_name, "version": client_version},
        }, timeout=timeout)

    def close_stdin(self) -> None:
        with self._write_lock:
            try:
                if self.process.stdin is not None:
                    self.process.stdin.close()
            except OSError:
                pass

    def _respond(self, request_id: Any, *, result: Any = None,
                 error: dict | None = None) -> None:
        message: dict = {"jsonrpc": "2.0", "id": request_id}
        if error is not None:
            message["error"] = error
        else:
            message["result"] = result
        try:
            self._write(message)
        except AcpClosed:
            pass

    def _handle_request(self, message: dict) -> None:
        method = message.get("method")
        params = message.get("params") if isinstance(message.get("params"), dict) else {}
        if self._on_request is None:
            self._respond(message["id"], error={
                "code": -32601, "message": f"client does not support {method}"})
            return
        try:
            result = self._on_request(method, params)
        except NotImplementedError:
            self._respond(message["id"], error={
                "code": -32601, "message": f"client does not support {method}"})
            return
        except Exception as error:  # never let a handler bug kill the reader
            self._respond(message["id"], error={"code": -32603, "message": str(error)})
            return
        self._respond(message["id"], result=result)

    def _read_loop(self) -> None:
        stdout = self.process.stdout
        try:
            while stdout is not None:
                line = stdout.readline(MAX_LINE_BYTES)
                if not line:
                    break
                try:
                    message = json.loads(line)
                except (ValueError, UnicodeDecodeError):
                    continue
                if not isinstance(message, dict):
                    continue
                if "method" in message and "id" in message:
                    self._handle_request(message)
                elif "method" in message:
                    if message["method"] == "session/update":
                        params = message.get("params")
                        if isinstance(params, dict):
                            self._on_update(params)
                elif "id" in message:
                    with self._state_lock:
                        pending = self._pending.pop(message["id"], None)
                    if pending is not None:
                        pending._resolve(message)
                        self._on_response(pending)
        finally:
            self.abandon()

    def abandon(self) -> None:
        """Treat the agent as gone: fail every pending request, once.

        The reader calls this at EOF. Call it directly when the agent process
        has exited but its stdout stays open (a child it left behind holds
        the pipe), so nothing waits for an EOF that may never come.
        """
        with self._state_lock:
            if self._abandoned:
                return
            self._abandoned = True
            self._closed = True
            pending_all = list(self._pending.values())
            self._pending.clear()
        for pending in pending_all:
            pending._close()
        self._on_close()
