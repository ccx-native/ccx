"""Announce a completed Codex message only once a reader can see it.

When codexd hears ``item/completed`` for an ``agentMessage``, the item may not
be in app-server's ``thread/items/list`` yet, which is what
``conversation.page`` reads. This queue reads each one back off the shared
notification thread and calls ``emit`` only for messages it found, so a
``message.completed`` event never sends a reader to a page that lacks it.

Per worker, messages are announced in completion order. A message still
unreadable after ``DEADLINE_S`` is dropped without an event; the turn's end
remains the backstop. Pending messages die with codexd.
"""
from __future__ import annotations

import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Hashable

DEADLINE_S = 30.0
FIRST_DELAY_S = 0.05
MAX_DELAY_S = 1.0


@dataclass
class Message:
    turn_id: str
    item_id: str
    fields: dict[str, Any]
    queued_at: float
    next_at: float
    delay: float = FIRST_DELAY_S


@dataclass
class _Worker:
    key: Hashable
    reader: Callable[[str], set[str] | None]
    emit: Callable[[list[Message]], None]
    alive: Callable[[], bool]
    pending: deque = field(default_factory=deque)


class MessageReadback:
    """One daemon thread confirming completed messages for every worker."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic,
                 deadline_s: float = DEADLINE_S) -> None:
        self._clock = clock
        self._deadline_s = deadline_s
        self._cond = threading.Condition()
        self._workers: dict[Hashable, _Worker] = {}
        self._thread: threading.Thread | None = None

    def queue(self, key: Hashable, turn_id: str, item_id: str,
              fields: dict[str, Any], *,
              reader: Callable[[str], set[str] | None],
              emit: Callable[[list[Message]], None],
              alive: Callable[[], bool] = lambda: True) -> None:
        """Queue one message; ``reader(turn_id)`` lists the turn's readable ids.

        Once ``alive()`` is false (the worker was unloaded or torn down), the
        worker's pending messages are dropped without an event.
        """
        now = self._clock()
        with self._cond:
            worker = self._workers.get(key)
            if worker is None:
                worker = self._workers[key] = _Worker(key, reader, emit, alive)
            worker.reader, worker.emit, worker.alive = reader, emit, alive
            worker.pending.append(Message(turn_id, item_id, dict(fields), now, now))
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, daemon=True, name="ccx-codex-message-readback")
                self._thread.start()
            self._cond.notify()

    def forget(self, key: Hashable) -> None:
        """Drop a worker's pending messages (unloaded or torn down)."""
        with self._cond:
            self._workers.pop(key, None)

    def _run(self) -> None:
        while True:
            with self._cond:
                due = self._next_due()
                while due is None or due[1] > self._clock():
                    self._cond.wait(None if due is None else due[1] - self._clock())
                    due = self._next_due()
                worker = due[0]
            try:
                self.step(worker)
            except Exception as error:  # never let one worker stop the rest
                sys.stderr.write(f"ccx codexd: message read-back failed: {error}\n")
                with self._cond:
                    if worker.pending:
                        self._retry(worker.pending[0])

    def _next_due(self) -> tuple[_Worker, float] | None:
        best = None
        for worker in self._workers.values():
            if worker.pending and (best is None or worker.pending[0].next_at < best[1]):
                best = (worker, worker.pending[0].next_at)
        return best

    def _retry(self, message: Message) -> None:
        message.next_at = self._clock() + message.delay
        message.delay = min(message.delay * 2, MAX_DELAY_S)

    def step(self, worker: _Worker) -> None:
        """Read the head message's turn once; announce what became readable."""
        with self._cond:
            if not worker.pending or self._workers.get(worker.key) is not worker:
                return
            if not worker.alive():
                self._workers.pop(worker.key, None)
                return
            turn_id = worker.pending[0].turn_id
        readable = worker.reader(turn_id)
        ready: list[Message] = []
        with self._cond:
            if self._workers.get(worker.key) is not worker:
                return
            now = self._clock()
            while worker.pending:
                head = worker.pending[0]
                if readable is not None and head.item_id in readable:
                    ready.append(worker.pending.popleft())
                    continue
                if now - head.queued_at >= self._deadline_s:
                    worker.pending.popleft()
                    sys.stderr.write(
                        f"ccx codexd: message {head.item_id} not readable after "
                        f"{self._deadline_s:g}s; no message.completed event\n")
                    continue
                if head.turn_id == turn_id:
                    self._retry(head)  # read this turn, not there yet
                break  # a later turn's head is read on the next step
            if not worker.pending:
                self._workers.pop(worker.key, None)
        if ready:
            worker.emit(ready)
