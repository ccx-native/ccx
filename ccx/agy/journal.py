"""agy workers' append-only journals, in the worker's store directory.

- ``events.ndjson``: lifecycle events (``epoch``/``seq`` lines, as Claude's
  journal), read by the shared event feed (``ccx.ops.worker_events``).
- ``conversation.jsonl``: one normalized conversation record per line, in
  the shape ``conversation_page`` returns, plus turn start/end markers.

Only a process holding the worker's turn lock appends (the launcher, the
turn process, kill, revive), so each file has one writer at a time. Readers
take bounded slices: a tail, or the bytes before a cursor.
"""

from __future__ import annotations

import base64
import binascii
import json
import os
import threading
import time
import uuid
from typing import Any

from ccx.agy import paths
from ccx.errors import InvalidRequest

EVENTS = "events.ndjson"
CONVERSATION = "conversation.jsonl"
TAIL_PROBE_BYTES = 64 * 1024
PAGE_SCAN_BYTES = 4 * 1024 * 1024  # most bytes one conversation page reads
# Tool output is stored cut to this; any conversation line still over
# STORED_LINE_BYTES has its fields cut (with truncation markers), so every
# line fits well inside one page's scan. Prompts stay whole in their
# delivery files.
STORED_RESULT_BYTES = 256 * 1024
STORED_LINE_BYTES = 1024 * 1024
TRUNCATION_SOURCE = "ccx-agy-journal"
TURN_TAIL_BYTES = 512 * 1024  # most bytes peek reads of a turn's log
PAGE_CURSOR_PREFIX = "agycp1."
ORIGINS = {"prompt": "ccx-start", "compact": "ccx-start", "answer": "ccx-start",
           "steer": "ccx-steer"}


def _now_ms() -> int:
    return int(time.time() * 1000)


def _path(store, worker_id: str, name: str):
    return paths.worker_dir(worker_id, store) / name


def _tail(path, size_limit: int) -> tuple[bytes, int]:
    """The last ``size_limit`` bytes of ``path`` and where they start."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return b"", 0
    try:
        size = os.fstat(fd).st_size
        start = max(0, size - size_limit)
        return os.pread(fd, size - start, start), start
    finally:
        os.close(fd)


def _complete_lines(raw: bytes, *, from_start: bool) -> list[bytes]:
    """Whole lines of a slice: drop a cut first line and an unfinished last."""
    lines = raw.split(b"\n")
    lines.pop()  # after the last newline: empty or an unfinished line
    if not from_start and lines:
        lines.pop(0)
    return lines


def _loads(line: bytes):
    try:
        value = json.loads(line)
    except (ValueError, UnicodeError):
        return None
    return value if isinstance(value, dict) else None


class Journal:
    """Appends for one worker, by a process that holds its turn lock."""

    def __init__(self, store, worker_id: str):
        self.events_path = _path(store, worker_id, EVENTS)
        self.conversation_path = _path(store, worker_id, CONVERSATION)
        self._lock = threading.Lock()
        self._epoch: str | None = None
        self._seq: int | None = None

    @staticmethod
    def _append(path, line: dict) -> None:
        data = (json.dumps(line, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        fd = os.open(path, os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW
                     | os.O_CLOEXEC, 0o600)
        try:
            size = os.fstat(fd).st_size
            if size and os.pread(fd, 1, size - 1) != b"\n":
                data = b"\n" + data  # a writer died mid-line: start a fresh one
            os.write(fd, data)
        finally:
            os.close(fd)

    def event(self, event_type: str, /, **fields: Any) -> None:
        """One lifecycle event; never fails the caller."""
        try:
            with self._lock:
                if self._seq is None:
                    last = None
                    raw, start = _tail(self.events_path, TAIL_PROBE_BYTES)
                    for line in reversed(_complete_lines(raw, from_start=start == 0)):
                        last = _loads(line)
                        if last is not None:
                            break
                    self._epoch = (last or {}).get("epoch") or uuid.uuid4().hex
                    self._seq = int((last or {}).get("seq") or 0)
                self._seq += 1
                self._append(self.events_path, {
                    "epoch": self._epoch, "seq": self._seq, "type": event_type,
                    "ts": round(time.time(), 3), **fields})
        except (OSError, ValueError, TypeError):
            pass

    def record(self, line: dict) -> None:
        """One conversation line, bounded; never fails the caller."""
        try:
            line = bounded_line(line)
            with self._lock:
                self._append(self.conversation_path, line)
        except (OSError, ValueError, TypeError):
            pass


def bounded_line(line: dict, max_bytes: int = STORED_LINE_BYTES) -> dict:
    """``line`` with its items' fields cut until it fits ``max_bytes``."""
    items = line.get("items")
    if not items or len(json.dumps(line, ensure_ascii=False).encode()) <= max_bytes:
        return line
    from ccx.ops.conversation_paging import _public_item
    budget = max(2048, (max_bytes - 64 * 1024) // len(items))
    stored = []
    for item in items:
        value = _public_item(item, item_budget=budget)
        for mark in value.get("truncations") or []:
            mark["source"] = TRUNCATION_SOURCE
        stored.append(value)
    return {**line, "items": stored}


# --- normalized conversation items ------------------------------------------

_STATUS = {"in_progress": "in-progress", "completed": "completed", "failed": "failed",
           "pending": "pending", "cancelled": "cancelled"}


def user_item(delivery_id: str, text: str, prompt_kind: str,
              answer_text: str | None = None) -> dict:
    """A prompt as sent. A turn's own prompt (not a steer) also carries
    ``turnKind`` (prompt, answer or compact) and, for an answer, the answer
    alone in ``answerText``: its prompt names each question for agy."""
    from ccx.ops.conversation import _item
    extra: dict[str, Any] = {}
    if ORIGINS.get(prompt_kind) == "ccx-start":
        extra["turnKind"] = prompt_kind
        if isinstance(answer_text, str):
            extra["answerText"] = answer_text
    return _item("user-text", "session/prompt", delivery_id, text=text,
                 clientId=delivery_id, origin=ORIGINS.get(prompt_kind), **extra)


def assistant_item(item_id: str, text: str, model: str | None) -> dict:
    from ccx.ops.conversation import _item
    return _item("assistant-text", "agent_message_chunk", item_id, text=text,
                 model=model, phase=None)


def tool_item(tool: dict, limit: int | None = STORED_RESULT_BYTES) -> dict:
    """A tool call from its last ``tool_call``/``tool_call_update`` state."""
    from ccx.ops import conversation as conv
    name = tool.get("name") or tool.get("title")
    args = tool.get("args") if isinstance(tool.get("args"), dict) else {}
    status = _STATUS.get(tool.get("status"), tool.get("status"))
    raw = tool.get("rawOutput")
    if isinstance(raw, dict) and ("output" in raw or "exit_code" in raw):
        exit_code = raw.get("exit_code")
        result = conv._result_payload(
            raw.get("output") if raw.get("output") is not None else "",
            status == "failed" or exit_code not in (0, None), limit, conv._Counters())
    elif raw is not None:
        result = conv._result_payload(raw, status == "failed", limit, conv._Counters())
    else:
        result = conv._no_result()
    if name == "run_command":
        # Named "shell" to line up with Codex command execution and Claude's Bash.
        fields = {"name": "shell",
                  "arguments": {"command": args.get("CommandLine"), "cwd": args.get("Cwd")},
                  **conv._summary_field("Ran", args.get("CommandLine"))}
    else:
        fields = {"name": name, "arguments": args, **conv._called_summary(name)}
    fields = conv._summary_with_description(fields, args.get("toolSummary"))
    data = {key: tool[key] for key in ("kind", "title") if tool.get(key) is not None}
    if isinstance(raw, dict) and "exit_code" in raw:
        data["exitCode"] = raw.get("exit_code")
    return conv._item("tool-call", "tool_call", tool.get("toolCallId"),
                      callId=tool.get("toolCallId"), status=status, result=result,
                      **fields, **({"data": data} if data else {}))


def error_item(message: str) -> dict:
    from ccx.ops.conversation import _item
    return _item("error", "turnError", None, message=message, data=None)


def usage_block(usage: dict | None) -> dict | None:
    if not isinstance(usage, dict):
        return None
    return {"inputTokens": usage.get("inputTokens"), "outputTokens": usage.get("outputTokens"),
            "cachedInputTokens": usage.get("cachedReadTokens"),
            "cacheCreationTokens": usage.get("cachedWriteTokens"),
            "reasoningTokens": usage.get("thoughtTokens")}


def record_line(turn_id: str, source_record_id, items: list[dict], *,
                usage: dict | None = None, timestamp_ms: int | None = None,
                duration_ms: int | None = None) -> dict:
    return {"type": "record", "turn_id": turn_id, "source_record_id": source_record_id,
            "timestamp_ms": timestamp_ms if timestamp_ms is not None else _now_ms(),
            "duration_ms": duration_ms, "usage": usage, "items": items}


# --- readers -----------------------------------------------------------------

def turn_tail(store, owner, turn_id: str, *, max_bytes: int = TURN_TAIL_BYTES,
              with_skipped: bool = False):
    """The last whole lines of a turn's log, at most ``max_bytes`` of it.

    With ``with_skipped``, also the bytes before the first returned line.
    """
    raw, start = _tail(paths.turn_log_path(owner.worker_id, turn_id, store), max_bytes)
    skipped = start
    if start:  # the slice starts mid-line: begin after its first newline
        cut = raw.find(b"\n") + 1
        skipped, raw = (start + cut, raw[cut:]) if cut else (start + len(raw), b"")
    events = []
    for line in _complete_lines(raw, from_start=True):
        value = _loads(line)
        if value is not None:
            events.append(value)
    return (events, skipped) if with_skipped else events


def _page_cursor(worker_id: str, offset: int, inode: int) -> str:
    raw = json.dumps({"w": worker_id, "o": offset, "i": inode}, separators=(",", ":"))
    return PAGE_CURSOR_PREFIX + base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def _read_page_cursor(cursor: str, worker_id: str) -> tuple[int, int]:
    from ccx.errors import CursorInvalidated
    if not isinstance(cursor, str) or not cursor.startswith(PAGE_CURSOR_PREFIX):
        raise InvalidRequest("invalid conversation page cursor")
    token = cursor[len(PAGE_CURSOR_PREFIX):]
    try:
        value = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
    except (ValueError, UnicodeDecodeError, binascii.Error) as exc:
        raise InvalidRequest("invalid conversation page cursor") from exc
    if not isinstance(value, dict) or value.get("w") != worker_id:
        raise InvalidRequest("conversation page cursor belongs to another worker")
    offset, inode = value.get("o"), value.get("i")
    if type(offset) is not int or offset < 0 or type(inode) is not int:
        raise CursorInvalidated("conversation page cursor is no longer valid",
                                short=worker_id[:8])
    return offset, inode


def conversation_page(store, owner, *, cursor: str | None, target: int,
                      max_tool_result_bytes: int | None) -> dict:
    """Up to ``target`` records ending before ``cursor`` (newest first page).

    Reads backward from the cursor in one bounded slice; never the whole file.
    """
    from ccx.errors import CursorInvalidated
    from ccx.ops import conversation as conv
    from ccx.ops import conversation_paging as paging
    path = _path(store, owner.worker_id, CONVERSATION)
    counters = conv._Counters()
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        if cursor is not None:
            raise CursorInvalidated("conversation changed; restart paging",
                                    short=owner.short) from None
        return paging._page_result(owner.worker, [], None, counters,
                                   requested_source_record_target=target,
                                   response_budget_limited=False)
    try:
        info = os.fstat(fd)
        end = info.st_size
        if cursor is not None:
            end, inode = _read_page_cursor(cursor, owner.worker_id)
            if inode != info.st_ino or end > info.st_size or (
                    end and os.pread(fd, 1, end - 1) != b"\n"):
                raise CursorInvalidated("conversation changed; restart paging",
                                        short=owner.short)
        start = max(0, end - PAGE_SCAN_BYTES)
        raw = os.pread(fd, end - start, start)
    finally:
        os.close(fd)
    if not raw.endswith(b"\n"):  # an unfinished last line is not readable yet
        cut = raw.rfind(b"\n") + 1
        end -= len(raw) - cut
        raw = raw[:cut]
    lines = raw.split(b"\n")[:-1]
    if start > 0 and lines:
        start += len(lines[0]) + 1  # a cut first line belongs to the next page
        lines = lines[1:]
    offsets, position = [], start
    for line in lines:
        offsets.append(position)
        position += len(line) + 1
    records: list[dict] = []
    oldest = end
    size = 0
    budget_limited = False
    for line, offset in zip(reversed(lines), reversed(offsets)):
        value = _loads(line)
        if value is None:
            counters.malformed += 1
            oldest = offset
            continue
        if value.get("type") != "record":
            oldest = offset
            continue
        items = [item for item in value.get("items") or [] if isinstance(item, dict)]
        if max_tool_result_bytes is not None:
            items = [_bounded_item(item, max_tool_result_bytes, counters) for item in items]
        stored_marks = [item.pop("truncations", None) for item in items]
        public = paging._public_record({**value, "items": items}, counters)
        if public is None:
            oldest = offset
            continue
        for item, marks in zip(public["items"], stored_marks):
            if marks:
                item["truncations"] = [*marks, *(item.get("truncations") or [])]
        encoded = len(json.dumps(public, ensure_ascii=False).encode())
        if records and size + encoded > paging.PAGE_RESULT_MAX_BYTES - 256 * 1024:
            budget_limited = True
            break
        records.append(public)
        size += encoded
        oldest = offset
        if len(records) >= target:
            break
    records.reverse()
    if not records and oldest == end and start > 0:
        # One line longer than a page's scan (never written by ccx): stop
        # here rather than return the same empty page forever.
        counters.omitted += 1
        counters.warn("a conversation line is too large to read; older history is skipped")
        oldest = 0
    older = _page_cursor(owner.worker_id, oldest, info.st_ino) if oldest > 0 else None
    return paging._page_result(owner.worker, records, older, counters,
                               requested_source_record_target=target,
                               response_budget_limited=budget_limited)


def _bounded_item(item: dict, limit: int, counters) -> dict:
    """Cut a stored tool result to the caller's ``max_tool_result_bytes``.

    A result already cut at storage keeps its original size and digest.
    """
    from ccx.ops import conversation as conv
    from ccx.system.bounded import bound_value
    result = item.get("result") if isinstance(item, dict) else None
    if not isinstance(result, dict) or not isinstance(result.get("content"), str):
        return item
    if not result.get("truncated"):
        return {**item, "result": conv._result_payload(
            result["content"], bool(result.get("isError")), limit, counters)}
    bounded = bound_value(result["content"], limit)
    if not bounded.truncated:
        return item
    counters.truncated += 1
    return {**item, "result": {**result, "content": bounded.value,
                               "returnedByteCount": bounded.returned_byte_count}}


def conversation_document(store, owner, record: dict, *, state: str | None,
                          max_tool_result_bytes: int | None) -> dict:
    """The whole history as one document (its contract: the whole file)."""
    from ccx.ops import conversation as conv
    requested = conv._requested_label(max_tool_result_bytes)
    counters = conv._Counters()
    turns: dict[str, dict] = {}

    path = _path(store, owner.worker_id, CONVERSATION)
    try:
        handle = open(path, "rb")
    except FileNotFoundError:
        handle = None
    if handle is not None:
        with handle:
            for line in handle:
                if not line.endswith(b"\n"):
                    break
                value = _loads(line) or {}
                turn_id, kind = value.get("turn_id"), value.get("type")
                if (not isinstance(turn_id, str) or not turn_id
                        or kind not in ("turn-start", "record", "turn-end")):
                    counters.malformed += 1
                    continue
                # Appends can fail independently. Number each turn at its first
                # surviving line, even if only its turn-end made it to disk.
                if turn_id not in turns:
                    turns[turn_id] = conv._turn(len(turns) + 1, turn_id)
                    turns[turn_id]["status"] = None
                turn = turns[turn_id]
                if kind == "turn-start":
                    turn["startedAt"] = conv._iso_ms(value.get("ts_ms"))
                    turn["kind"] = value.get("kind") or "prompt"  # agy only
                elif kind == "turn-end":
                    turn["status"] = value.get("status")
                    turn["completedAt"] = conv._iso_ms(value.get("ts_ms"))
                    usage = value.get("usage")
                    if isinstance(usage, dict):
                        turn["usage"] = {**conv._empty_usage(), **usage}
                elif kind == "record":
                    for item in value.get("items") or []:
                        if max_tool_result_bytes is not None:
                            item = _bounded_item(item, max_tool_result_bytes, counters)
                        if item.get("truncations"):
                            counters.truncated += 1  # cut when it was stored
                        bucket = "input" if item.get("kind") == "user-text" else "output"
                        if bucket == "input" and item.get("turnKind"):
                            turn.setdefault("kind", item["turnKind"])
                        conv._place(turn, bucket, dict(item))
    binding = record.get("agySession") if isinstance(record.get("agySession"), dict) else {}
    return conv._document(
        worker={"handle": owner.worker, "engine": "agy", "short": owner.short,
                "nativeSessionId": binding.get("sessionId"), "cwd": record.get("cwd"),
                "requestedModel": (record.get("createArgs") or {}).get("model"),
                "observedModel": record.get("resolvedModel")},
        state=state, turns=list(turns.values()),
        requested=requested, counters=counters, artifacts=[])
