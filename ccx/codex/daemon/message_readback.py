"""Announce a completed Codex message only once a reader can see it.

When codexd hears ``item/completed`` for an ``agentMessage``, the item may not
be in app-server's ``thread/items/list`` yet, which is what
``conversation.page`` reads. This queue reads each one back off the shared
notification thread and calls ``emit`` only for messages it found, so a
``message.completed`` event never sends a reader to a page that lacks it.

Per worker instance, messages are announced once each, in completion order.
A message not confirmed within ``DEADLINE_S`` is dropped without an event and
the queue moves on; the turn's end remains the backstop. Pending messages die
with codexd or with their worker instance.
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
READ_TIMEOUT_S = 5.0
_SEEN_MAX = 4096

# reader(turn_id, wanted_item_ids, timeout) -> the wanted ids readable now.
Reader = Callable[[str, set, float], set]


@dataclass
class Message:
    turn_id: str
    item_id: str
    fields: dict[str, Any]
    expires_at: float
    next_at: float
    delay: float = FIRST_DELAY_S


@dataclass
class _Worker:
    key: Hashable
    reader: Reader
    emit: Callable[[list[Message]], None]
    alive: Callable[[], bool]
    pending: deque = field(default_factory=deque)
    seen: set = field(default_factory=set)
    seen_order: deque = field(default_factory=deque)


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
              fields: dict[str, Any], *, reader: Reader,
              emit: Callable[[list[Message]], None],
              alive: Callable[[], bool] = lambda: True) -> None:
        """Queue one message of the worker instance ``key``, once.

        A repeated completion of the same turn and item is ignored. Once
        ``alive()`` is false (the worker was unloaded or torn down), its
        pending messages are dropped without an event.
        """
        now = self._clock()
        with self._cond:
            # An instance's entry outlives its queue so repeats stay ignored;
            # entries of instances that are gone are pruned here.
            for gone in [k for k, w in self._workers.items()
                         if k != key and not w.pending and not w.alive()]:
                del self._workers[gone]
            worker = self._workers.get(key)
            if worker is None:
                worker = self._workers[key] = _Worker(key, reader, emit, alive)
            if (turn_id, item_id) in worker.seen:
                return
            worker.seen.add((turn_id, item_id))
            worker.seen_order.append((turn_id, item_id))
            while len(worker.seen_order) > _SEEN_MAX:
                worker.seen.discard(worker.seen_order.popleft())
            worker.pending.append(Message(
                turn_id, item_id, dict(fields), now + self._deadline_s, now))
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, daemon=True, name="ccx-codex-message-readback")
                self._thread.start()
            self._cond.notify()

    def forget(self, key: Hashable) -> None:
        """Drop a worker instance's pending messages."""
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
            self.step(worker)

    def _next_due(self) -> tuple[_Worker, float] | None:
        best = None
        for worker in self._workers.values():
            if worker.pending and (best is None or worker.pending[0].next_at < best[1]):
                best = (worker, worker.pending[0].next_at)
        return best

    def step(self, worker: _Worker) -> None:
        """Read the head message's turn once; announce what became readable."""
        notes: list[str] = []
        with self._cond:
            if self._workers.get(worker.key) is not worker:
                return
            if not worker.alive():
                self._workers.pop(worker.key, None)
                return
            self._expire(worker, notes)
            if not worker.pending:
                head = None
            else:
                head = worker.pending[0]
                wanted = {m.item_id for m in worker.pending if m.turn_id == head.turn_id}
                timeout = min(READ_TIMEOUT_S, max(0.0, head.expires_at - self._clock()))
        found: set = set()
        if head is not None and timeout > 0:
            try:
                found = set(worker.reader(head.turn_id, wanted, timeout) or ())
            except Exception as error:  # a failed read is a read that found nothing
                notes.append(f"message read-back failed: {error}")
        ready: list[Message] = []
        with self._cond:
            if head is not None and self._workers.get(worker.key) is worker:
                self._expire(worker, notes)  # a late result never revives one
                while worker.pending and worker.pending[0].turn_id == head.turn_id \
                        and worker.pending[0].item_id in found:
                    ready.append(worker.pending.popleft())
                if worker.pending and worker.pending[0] is head:
                    head.next_at = self._clock() + head.delay
                    head.delay = min(head.delay * 2, MAX_DELAY_S)
        for note in notes:
            sys.stderr.write(f"ccx codexd: {note}\n")
        if ready:
            worker.emit(ready)

    def _expire(self, worker: _Worker, notes: list[str]) -> None:
        now = self._clock()
        while worker.pending and worker.pending[0].expires_at <= now:
            lost = worker.pending.popleft()
            notes.append(f"message {lost.item_id} not confirmed readable within "
                         f"{self._deadline_s:g}s; no message.completed event")
