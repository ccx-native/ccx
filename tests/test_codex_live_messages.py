"""Live Codex messages: async questions, report rank and message.completed."""
from __future__ import annotations

import json
import time

import pytest

from ccx.codex import reports
from ccx.codex.daemon.message_readback import MessageReadback
from ccx.codex.evidence import MESSAGE_COMPLETED_METHOD, read_journal
from ccx.ops import conversation as conv
from ccx.ops.conversation_paging import _public_item
from test_generation_store import short_root  # noqa: F401 - fixture
from test_worker_telemetry import original_codex, original_sources  # noqa: F401 - fixtures


def _assistant(entry: dict) -> dict:
    counters = conv._Counters()
    [item] = conv._codex_item(entry, counters, 16_384, "gpt-test")
    return item


def _question_message(**extra) -> dict:
    return {"type": "agentMessage", "id": "call_q1", "phase": "final_answer",
            "text": "Which region?\n- us-east-1\n- eu-west-1", **extra}


# ---- converter ---------------------------------------------------------------

def test_async_question_keeps_delivery_and_questions():
    item = _assistant(_question_message(
        delivery="async",
        questions=[{"title": "Which region?", "options": ["us-east-1", "eu-west-1"]},
                   {"title": "Anything else?", "options": None}]))
    assert item["kind"] == "assistant-text" and item["id"] == "call_q1"
    assert item["delivery"] == "async"
    assert item["questions"] == [
        {"index": 0, "title": "Which region?", "options": ["us-east-1", "eu-west-1"]},
        {"index": 1, "title": "Anything else?", "options": []},
    ]
    assert item["text"].startswith("Which region?")


def test_ordinary_messages_gain_no_fields():
    for entry in ({"type": "agentMessage", "id": "a", "text": "x", "phase": "commentary"},
                  {"type": "agentMessage", "id": "b", "text": "y", "phase": "final_answer",
                   "delivery": None, "questions": None}):
        item = _assistant(entry)
        assert "delivery" not in item and "questions" not in item


def test_async_message_without_questions_has_only_delivery():
    item = _assistant(_question_message(delivery="async", questions=[]))
    assert item["delivery"] == "async" and "questions" not in item


@pytest.mark.parametrize("questions, expected", [
    ("not a list", None),
    ([{"options": ["a"]}, {"title": "  "}, {"title": 3}, "x"], None),
    ([{"title": "ok", "options": "a,b"}], None),
    ([{"title": "ok", "options": ["a", "", 4, " ", "b"]}],
     [{"index": 0, "title": "ok", "options": ["a", "b"]}]),
    ([{"title": "t" * 4001}, {"title": "kept"}], [{"index": 1, "title": "kept", "options": []}]),
    ([{"title": "ok", "options": ["o" * 501, "fine"]}],
     [{"index": 0, "title": "ok", "options": ["fine"]}]),
])
def test_malformed_questions_are_dropped_never_cut(questions, expected):
    assert conv._codex_questions(questions) == expected


def test_question_bounds():
    many = [{"title": f"q{i}", "options": [f"o{j}" for j in range(30)]} for i in range(15)]
    kept = conv._codex_questions(many)
    assert len(kept) == conv._QUESTIONS_MAX
    assert all(len(q["options"]) == conv._QUESTION_OPTIONS_MAX for q in kept)
    big = [{"title": "t" * 3900, "options": ["o" * 400] * 20} for _ in range(10)]
    kept = conv._codex_questions(big)
    assert 0 < len(kept) < 10
    assert len(json.dumps(kept).encode()) <= conv._QUESTIONS_MAX_BYTES


def test_page_projection_keeps_questions_whole_beside_a_long_text():
    item = _assistant(_question_message(
        text="x" * 200_000, delivery="async",
        questions=conv._codex_questions(
            [{"title": "t" * 3000, "options": ["o" * 400] * 5} for _ in range(8)])))
    public = _public_item(item)
    assert public["delivery"] == "async"
    assert public["questions"] == item["questions"]


# ---- report rank -------------------------------------------------------------

def _turn(*items):
    return {"id": "turn-1", "items": list(items)}


def _message(item_id, text, phase="final_answer", **extra):
    return {"type": "agentMessage", "id": item_id, "text": text, "phase": phase, **extra}


def test_real_final_answer_outranks_a_later_async_message():
    turn = _turn(_message("f", "answer"),
                 _message("q", "question?", delivery="async"))
    assert reports.report_from_turn(turn)["text"] == "answer"


def test_async_message_is_the_report_only_without_a_real_answer():
    turn = _turn(_message("c", "working", phase="commentary"),
                 _message("q", "question?", delivery="async"))
    report = reports.report_from_turn(turn)
    assert report["text"] == "question?" and report["delivery"] == "async"
    assert not reports.is_final_answer(report)


def test_live_async_message_never_replaces_a_real_answer():
    final = reports.report_from_item(_message("f", "answer"), turn_id="turn-1")
    question = reports.report_from_item(
        _message("q", "question?", delivery="async"), turn_id="turn-1")
    assert reports.should_replace_live_report(None, question)
    assert not reports.should_replace_live_report(final, question)
    assert reports.should_replace_live_report(question, final)
    selected = reports.select_report_for_turn(
        _turn(_message("q", "question?", delivery="async")), live_report=final)
    assert selected["text"] == "answer"


def test_history_marks_the_real_answer_not_the_async_message():
    from ccx.ops.history import Message, Turn, _label_turn
    question = Message(1, 1, "assistant", "question?", kind="async")
    answer = Message(1, 2, "assistant", "answer", kind="final_answer")
    _label_turn(Turn(1, None, None, "completed", [question, answer]), "codex")
    assert (question.final, answer.final) == (None, "final")
    only = Message(1, 1, "assistant", "question?", kind="async")
    _label_turn(Turn(1, None, None, "completed", [only]), "codex")
    assert only.final == "final"


# ---- read-back queue ----------------------------------------------------------

class _Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def _manual(monkeypatch, **kw):
    readback = MessageReadback(clock=_Clock(), **kw)
    monkeypatch.setattr(readback, "_thread", object())  # drive steps by hand
    return readback


def _queue_all(readback, key, items, reader, emitted, **kw):
    for turn_id, item_id in items:
        readback.queue(key, turn_id, item_id, {"phase": "commentary"},
                       reader=reader, emit=emitted.extend, **kw)


def _step(readback, key):
    readback.step(readback._workers[key])


def test_readback_announces_in_order_once_readable(monkeypatch):
    readback = _manual(monkeypatch)
    readable: set[str] = set()
    emitted: list = []
    asked = []

    def reader(turn, wanted, timeout):
        asked.append(set(wanted))
        return readable & wanted

    _queue_all(readback, "w", [("t1", "a"), ("t1", "b")], reader, emitted)
    _step(readback, "w")
    assert emitted == [] and asked == [{"a", "b"}]
    head = readback._workers["w"].pending[0]
    assert head.next_at > readback._clock.now  # backed off, not spinning
    readable.add("b")  # a later message alone never jumps the queue
    readback._clock.now = head.next_at
    _step(readback, "w")
    assert emitted == []
    readable.add("a")
    readback._clock.now += 1
    _step(readback, "w")
    assert [m.item_id for m in emitted] == ["a", "b"]
    assert not readback._workers["w"].pending


def test_readback_moves_on_after_the_deadline_even_when_reads_fail(monkeypatch, capsys):
    readback = _manual(monkeypatch, deadline_s=5)
    emitted: list = []
    calls = []

    def reader(turn, wanted, timeout):
        calls.append(timeout)
        if "lost" in wanted:
            raise TimeoutError("app-server timeout")
        return {"next"}

    _queue_all(readback, "w", [("t1", "lost")], reader, emitted)
    _step(readback, "w")
    assert emitted == [] and calls[0] <= 5
    readback._clock.now = 3
    _queue_all(readback, "w", [("t2", "next")], reader, emitted)  # expires at 8
    readback._clock.now = 5  # the head's deadline
    _step(readback, "w")
    _step(readback, "w")
    assert [m.item_id for m in emitted] == ["next"]
    err = capsys.readouterr().err
    assert "app-server timeout" in err and "lost" in err


def test_readback_never_announces_an_expired_message(monkeypatch):
    readback = _manual(monkeypatch, deadline_s=5)
    emitted: list = []
    _queue_all(readback, "w", [("t1", "a")], lambda turn, wanted, timeout: wanted, emitted)
    readback._clock.now = 6
    _step(readback, "w") if "w" in readback._workers else None
    assert emitted == []


def test_readback_reads_a_later_turn_after_the_earlier_one(monkeypatch):
    readback = _manual(monkeypatch)
    reads: list[str] = []
    emitted: list = []

    def reader(turn, wanted, timeout):
        reads.append(turn)
        return set(wanted)

    _queue_all(readback, "w", [("t1", "a"), ("t2", "b")], reader, emitted)
    _step(readback, "w")
    _step(readback, "w")
    assert reads == ["t1", "t2"]
    assert [m.item_id for m in emitted] == ["a", "b"]


def test_a_repeated_completion_is_announced_once(monkeypatch):
    readback = _manual(monkeypatch)
    emitted: list = []
    reader = lambda turn, wanted, timeout: set(wanted)  # noqa: E731
    _queue_all(readback, "w", [("t1", "a"), ("t1", "a")], reader, emitted)
    _step(readback, "w")
    _queue_all(readback, "w", [("t1", "a")], reader, emitted)
    assert [m.item_id for m in emitted] == ["a"]


def test_pending_messages_belong_to_the_worker_instance(monkeypatch):
    readback = _manual(monkeypatch)
    old, new = object(), object()
    emitted_old: list = []
    emitted_new: list = []
    _queue_all(readback, old, [("t1", "a")], lambda turn, wanted, timeout: set(wanted),
               emitted_old, alive=lambda: False)
    _queue_all(readback, new, [("t1", "b")], lambda turn, wanted, timeout: set(wanted),
               emitted_new)
    _step(readback, old)
    _step(readback, new)
    assert emitted_old == [] and [m.item_id for m in emitted_new] == ["b"]


def test_a_gone_worker_drops_pending_messages_quietly(monkeypatch, capsys):
    readback = _manual(monkeypatch)
    emitted: list = []
    alive = {"v": True}
    readback.queue("w", "t1", "a", {}, reader=lambda turn, wanted, timeout: wanted,
                   emit=emitted.extend, alive=lambda: alive["v"])
    alive["v"] = False
    readback.step(readback._workers["w"])
    assert emitted == [] and "w" not in readback._workers
    assert capsys.readouterr().err == ""


def test_readback_thread_announces_without_manual_steps():
    readback = MessageReadback()
    emitted: list = []
    calls = {"n": 0}

    def reader(turn, wanted, timeout):
        calls["n"] += 1
        return set(wanted) if calls["n"] >= 3 else set()

    readback.queue("w", "t1", "a", {}, reader=reader, emit=emitted.extend)
    deadline = time.monotonic() + 5
    while not emitted and time.monotonic() < deadline:
        time.sleep(0.02)
    assert [m.item_id for m in emitted] == ["a"] and calls["n"] >= 3


# ---- codexd end to end -----------------------------------------------------------

class _Client:
    """thread/items/list over ``visible`` plus 150 filler items, newest first."""

    def __init__(self, visible: set[str]):
        self.visible = visible
        self.requests: list[tuple[str, dict]] = []

    def request(self, method, params, timeout=None):
        self.requests.append((method, params))
        assert method == "thread/items/list"
        # Newest first: 150 newer items push the message onto the second page.
        items = [f"filler-{i}" for i in range(150)] + sorted(self.visible)
        start = int(params.get("cursor") or 0)
        page = items[start:start + params["limit"]]
        more = start + params["limit"] < len(items)
        return {"data": [{"turnId": params["turnId"], "item": {"id": i}} for i in page],
                "nextCursor": str(start + params["limit"]) if more else None}


def _completed_messages(owner):
    return [row for row in read_journal(owner).events
            if row.get("method") == MESSAGE_COMPLETED_METHOD]


def test_codexd_journals_message_completed_only_once_readable(original_codex):
    from ccx.codex.daemon.daemon import CodexDaemon
    from ccx.codex.daemon.worker import Worker
    from ccx.ops.event_feed import _codex_project

    store, _, owner, tid = original_codex
    daemon = CodexDaemon()
    daemon._uuid_store = store
    client = _Client(set())
    daemon.client = client
    worker = Worker(daemon, store.record(owner))
    turn = "live-turn"
    question = {"type": "agentMessage", "id": "call_q1", "phase": "final_answer",
                "delivery": "async", "text": "Which region?",
                "questions": [{"title": "Which region?", "options": ["a", "b"]}]}
    try:
        worker.on_notification("turn/started", {"threadId": tid, "turn": {"id": turn}})
        worker.on_notification("item/completed", {
            "threadId": tid, "turnId": turn, "item": question})
        time.sleep(0.3)
        assert _completed_messages(owner) == []  # not readable yet: no event
        assert client.requests and client.requests[0][1] == {
            "threadId": tid, "turnId": turn, "sortDirection": "desc", "limit": 100}
        client.requests.clear()
        client.visible.add("call_q1")
        deadline = time.monotonic() + 5
        while not _completed_messages(owner) and time.monotonic() < deadline:
            time.sleep(0.02)
        [row] = _completed_messages(owner)
        assert row["params"] == {"turnId": turn, "itemId": "call_q1",
                                 "phase": "final_answer", "delivery": "async",
                                 "questionCount": 1}
        event = _codex_project(row)
        assert event["kind"] == "message.completed"
        assert (event["turn_id"], event["item_id"], event["question_count"]) == (
            turn, "call_q1", 1)
        assert event["turn_ref"] and "text" not in event
        assert any(params.get("cursor") for _m, params in client.requests)  # paged
    finally:
        daemon.message_readback.forget(worker.worker_id)
        worker.evidence.close()


# ---- native question replies ------------------------------------------------------

from ccx.codex import question_reply as qr  # noqa: E402
from ccx.errors import InvalidRequest  # noqa: E402

_ASKED = {"type": "agentMessage", "id": "call_q1", "phase": "final_answer",
          "delivery": "async", "text": "Two questions",
          "questions": [{"title": "Which región?", "options": ["us-east-1"]},
                        {"title": "Budget?", "options": None}]}


def test_reply_text_is_codex_apps_exact_format():
    text = qr.reply_text(_ASKED, [{"index": 1, "answer": "10k"},
                                  {"index": 0, "answer": "eu-west-1"}])
    assert text == (
        "<send_user_message_question_reply>\n"
        '[{"questionItemId":"[\\"request_user_input_async\\",\\"call_q1\\",0]",'
        '"question":"Which región?","answer":"eu-west-1"},'
        '{"questionItemId":"[\\"request_user_input_async\\",\\"call_q1\\",1]",'
        '"question":"Budget?","answer":"10k"}]\n'
        "</send_user_message_question_reply>")
    assert qr.parse_reply(text) == [
        {"itemId": "call_q1", "index": 0, "question": "Which región?", "answer": "eu-west-1"},
        {"itemId": "call_q1", "index": 1, "question": "Budget?", "answer": "10k"},
    ]


@pytest.mark.parametrize("item, answers", [
    ({**_ASKED, "delivery": None}, [{"index": 0, "answer": "a"}]),
    ({**_ASKED, "questions": []}, [{"index": 0, "answer": "a"}]),
    ({**_ASKED, "type": "userMessage"}, [{"index": 0, "answer": "a"}]),
    (_ASKED, []),
    (_ASKED, [{"index": 2, "answer": "a"}]),
    (_ASKED, [{"index": True, "answer": "a"}]),
    (_ASKED, [{"index": 0, "answer": " "}]),
    (_ASKED, [{"index": 0, "answer": "a"}, {"index": 0, "answer": "b"}]),
    (_ASKED, [{"index": 0, "answer": "a", "extra": 1}]),
    (_ASKED, [{"index": 0, "answer": "x" * (qr.ANSWER_MAX_CHARS + 1)}]),
])
def test_reply_text_refuses_what_is_not_an_answer_to_this_item(item, answers):
    with pytest.raises(InvalidRequest):
        qr.reply_text(item, answers)


@pytest.mark.parametrize("text", [
    "plain text", "<send_user_message_question_reply>[]</send_user_message_question_reply>",
    "say <send_user_message_question_reply>\n[]\n</send_user_message_question_reply>",
    '<send_user_message_question_reply>\n[{"questionItemId":"[\\"other_tool\\",\\"c\\",0]",'
    '"question":"q","answer":"a"}]\n</send_user_message_question_reply>',
])
def test_parse_reply_accepts_only_the_exact_wrapper(text):
    assert qr.parse_reply(text) is None


def test_converter_marks_a_native_answer_on_the_user_message():
    text = qr.reply_text(_ASKED, [{"index": 0, "answer": "eu-west-1"}])
    counters = conv._Counters()
    [item] = conv._codex_item({"type": "userMessage", "id": "u1",
                               "content": [{"type": "text", "text": text}]},
                              counters, 16_384, None)
    assert item["kind"] == "user-text" and item["text"] == text
    assert item["questionReply"] == [{"itemId": "call_q1", "index": 0,
                                      "question": "Which región?", "answer": "eu-west-1"}]
    [plain] = conv._codex_item({"type": "userMessage", "id": "u2",
                                "content": [{"type": "text", "text": "hi"}]},
                               counters, 16_384, None)
    assert "questionReply" not in plain


def test_turn_deliver_builds_the_native_answer(monkeypatch):
    from ccx.rpc import local_rpc
    from ccx.workers import WorkerClient
    seen = {}
    monkeypatch.setattr(WorkerClient, "__init__", lambda self: None)
    monkeypatch.setattr(WorkerClient, "codex_question_item",
                        lambda self, target, item_id, turn_id=None, timeout=30:
                        seen.update(lookup=(target, item_id, turn_id)) or _ASKED)
    import ccx.ops.deliver as deliver_ops
    monkeypatch.setattr(deliver_ops, "deliver_turn",
                        lambda target, text, **kw: seen.update(text=text, **kw) or {"ok": True})
    params = {"target": "codex:abc", "delivery_id": "d1", "mode": "auto",
              "question_reply": {"item_id": "call_q1", "turn_id": "t1",
                                 "answers": [{"index": 0, "answer": "eu-west-1"}]}}
    local_rpc._op_turn_deliver(params, 30)
    assert seen["lookup"] == ("codex:abc", "call_q1", "t1")
    assert seen["literal_text"] is True and seen["mode"] == "auto"
    assert 0 < seen["timeout"] <= 30
    assert qr.parse_reply(seen["text"])[0]["answer"] == "eu-west-1"
    for bad in ({**params, "text": "also text"},
                {**params, "question_reply": {**params["question_reply"], "x": 1}}):
        with pytest.raises(InvalidRequest):
            local_rpc._op_turn_deliver(bad, 30)


def test_question_lookup_pages_back_and_refuses_unknown_ids(monkeypatch):
    from types import SimpleNamespace
    from ccx.codex import runtime as codex_runtime
    from ccx.codex import telemetry as codex_telemetry
    from ccx.workers import WorkerClient
    client = WorkerClient.__new__(WorkerClient)
    owner = SimpleNamespace(engine="codex", worker_id="w" * 36, short="wwwwwwww", worker="codex:w")
    monkeypatch.setattr(WorkerClient, "_uuid_owner", lambda self, worker: owner)
    client._uuid_store = SimpleNamespace(codex_source=lambda w: "src")
    monkeypatch.setattr(codex_telemetry, "_original_source",
                        lambda store, o: ({"cwd": "/w"}, "thread-1", None, None, {}))
    pages = {None: ({"data": [{"turnId": "t2", "item": {"id": "newer"}}], "nextCursor": "c1"}),
             "c1": ({"data": [{"turnId": "t1", "item": _ASKED}], "nextCursor": None})}
    calls = []

    def list_items(thread_id, **kw):
        calls.append((thread_id, kw["cursor"], kw["turn_id"], kw["sort_direction"]))
        return pages[kw["cursor"]]

    monkeypatch.setattr(codex_runtime, "list_thread_items", list_items)
    import ccx.codex.history_store as history_store
    older = {**_ASKED, "id": "call_old"}
    monkeypatch.setattr(history_store, "read_thread_db", lambda thread_id: {
        "turns": [{"id": "t0", "items": [older]}]} if thread_id == "thread-1" else None)
    assert client.codex_question_item("codex:w", "call_q1") is _ASKED
    assert calls == [("thread-1", None, None, "desc"), ("thread-1", "c1", None, "desc")]
    assert client.codex_question_item("codex:w", "call_old") is older  # full history
    with pytest.raises(InvalidRequest, match="not a message of this worker"):
        client.codex_question_item("codex:w", "call_old", turn_id="t9")
    with pytest.raises(InvalidRequest, match="not a message of this worker"):
        client.codex_question_item("codex:w", "call_missing")


def test_answers_name_the_native_index_even_when_a_question_was_dropped():
    asked = {**_ASKED, "questions": [{"title": ""}, {"title": "Budget?"}]}
    [shown] = conv._codex_questions(asked["questions"])
    assert shown["index"] == 1
    text = qr.reply_text(asked, [{"index": shown["index"], "answer": "10k"}])
    assert qr.parse_reply(text)[0]["question"] == "Budget?"
    with pytest.raises(InvalidRequest):
        qr.reply_text(asked, [{"index": 0, "answer": "10k"}])  # the dropped one


def test_history_falls_back_like_the_report():
    from ccx.ops.history import Message, Turn, _label_turn
    question = Message(1, 1, "assistant", "question?", kind="async")
    reply = Message(1, 2, "assistant", "phase-less reply", kind=None)
    _label_turn(Turn(1, None, None, "completed", [question, reply]), "codex")
    assert (question.final, reply.final) == (None, "final")
    report = reports.report_from_turn(_turn(
        _message("q", "question?", delivery="async"),
        {"type": "agentMessage", "id": "r", "text": "phase-less reply"}))
    assert report["text"] == "phase-less reply"


def test_a_result_arriving_after_the_deadline_is_not_announced(monkeypatch):
    readback = _manual(monkeypatch, deadline_s=5)
    emitted: list = []

    def slow_reader(turn, wanted, timeout):
        readback._clock.now = 6  # the read returns after the deadline
        return set(wanted)

    _queue_all(readback, "w", [("t1", "a")], slow_reader, emitted)
    _step(readback, "w")
    assert emitted == [] and not readback._workers["w"].pending


def test_question_lookup_uses_the_history_db_when_app_server_fails(monkeypatch):
    from types import SimpleNamespace
    from ccx.codex import runtime as codex_runtime
    from ccx.codex import telemetry as codex_telemetry
    import ccx.codex.history_store as history_store
    from ccx.workers import WorkerClient
    client = WorkerClient.__new__(WorkerClient)
    client._uuid_store = SimpleNamespace(codex_source=lambda w: "src")
    monkeypatch.setattr(WorkerClient, "_uuid_owner", lambda self, worker: SimpleNamespace(
        engine="codex", worker_id="w" * 36, short="wwwwwwww", worker="codex:w"))
    monkeypatch.setattr(codex_telemetry, "_original_source",
                        lambda store, o: ({"cwd": "/w"}, "thread-1", None, None, {}))

    def broken(*a, **k):
        raise RuntimeError("app-server unavailable")

    monkeypatch.setattr(codex_runtime, "list_thread_items", broken)
    monkeypatch.setattr(history_store, "read_thread_db",
                        lambda thread_id: {"turns": [{"id": "t1", "items": [_ASKED]}]})
    assert client.codex_question_item("codex:w", "call_q1") is _ASKED
    with pytest.raises(RuntimeError, match="app-server unavailable"):
        client.codex_question_item("codex:w", "call_missing")  # the real cause


# ---- a steer after the answer: every final answer in `answers` -----------------

def test_report_lists_the_final_answers_of_a_steered_turn():
    turn = _turn(_message("f1", "answer to the prompt"),
                 {"type": "userMessage", "id": "u-steer", "content": []},
                 _message("c", "working", phase="commentary"),
                 _message("q", "question?", delivery="async"),
                 _message("f2", "answer to the steer"))
    report = reports.report_from_turn(turn)
    assert report["text"] == "answer to the steer" and report["itemId"] == "f2"
    assert reports.report_answers(report) == ["answer to the prompt", "answer to the steer"]
    assert report["itemIds"] == ["f1", "f2"]
    single = reports.report_from_turn(_turn(_message("f", "only")))
    assert reports.report_answers(single) == ["only"] and "itemIds" not in single
    fallback = reports.report_from_turn(_turn(_message("q", "question?", delivery="async")))
    assert reports.report_answers(fallback) == ["question?"]
    assert reports.report_answers(None) == []


def test_live_report_lists_once_and_matches_the_settled_report():
    first = reports.report_from_item(_message("f1", "one"), turn_id="turn-1")
    second = reports.report_from_item(_message("f2", "two"), turn_id="turn-1")
    live = reports.next_live_report(reports.next_live_report(None, first), second)
    assert live["text"] == "two" and reports.report_answers(live) == ["one", "two"]
    assert reports.next_live_report(live, second) == live  # repeated completion
    question = reports.report_from_item(
        _message("q", "question?", delivery="async"), turn_id="turn-1")
    assert reports.next_live_report(live, question) is None
    other = reports.report_from_item(_message("g", "next turn"), turn_id="turn-2")
    assert reports.report_answers(reports.next_live_report(live, other)) == ["next turn"]
    turn = _turn(_message("f1", "one"), _message("f2", "two"))
    chosen = reports.select_report_for_turn(turn, live_report=live)
    assert reports.report_answers(chosen) == ["one", "two"]


def test_public_earlier_answers_clip_like_text():
    from ccx.ops.report import _answers
    assert _answers(["one"], "two", None) == (["one"], False)
    assert _answers(["one!"], "tw", 2) == (["on"], True)  # an earlier one clipped
    assert _answers(["on"], "two", 2) == (["on"], True)  # text clipped
    assert _answers(None, "only", None) == ([], False)  # a record without them
    assert _answers("junk", "only", None) == ([], False)
    assert _answers(["one"], "", None) == ([], False)


def test_a_large_answer_with_earlier_answers_fits_an_rpc_response():
    import json
    from ccx.codex.completion import _earlier
    from ccx.ops.report import _answer_fields
    from ccx.rpc import local_rpc
    mib = 1024 * 1024
    # CJK text is 6 bytes per character as escaped JSON.
    for sizes in ([int(mib * 0.4 / 6)] * 6, [int(mib * 0.9 / 6), 10, int(mib * 0.95 / 6)],
                  [10, int(mib * 1.2 / 6)]):
        live = None
        for n, size in enumerate(sizes):
            live = reports.next_live_report(live, reports.report_from_item(
                _message(f"f{n}", chr(0x4e00) * size), turn_id="turn-1"))
        settlement = {"text": live["text"], **_earlier(live)}
        view = local_rpc._report_view("codex:w", {
            "text": live["text"], "status": "completed", "has_final_message": True,
            **_answer_fields(settlement.get("earlierAnswers"), live["text"], None),
            "delivery": {"settlement": settlement}})
        kept = settlement.get("earlierAnswers", [])
        assert not kept or len(json.dumps([*kept, live["text"]])) <= mib
        assert kept or len(json.dumps(live["text"])) > mib - 13  # text alone too big
        without = {**view, "earlier_answers": [],
                   "delivery": {"settlement": {"text": live["text"]}}}
        assert len(json.dumps(view)) - len(json.dumps(without)) <= 2 * mib


def test_earlier_answers_fit_with_the_text_in_the_budget(monkeypatch):
    from ccx.codex.completion import _earlier
    monkeypatch.setattr(reports, "ANSWERS_MAX_SERIALIZED", 100)
    live = None
    for n, text in enumerate(["a" * 40, "b" * 30, "c" * 10, "d" * 20]):
        live = reports.next_live_report(live, reports.report_from_item(
            _message(f"f{n}", text), turn_id="turn-1"))
    # text once (22 bytes as JSON) + the newest earlier answers that fit
    assert live["text"] == "d" * 20 and "answers" not in live
    assert live["earlierAnswers"] == ["b" * 30, "c" * 10]
    assert live["itemIds"] == ["f0", "f1", "f2", "f3"]
    assert _earlier(live) == {"earlierAnswers": ["b" * 30, "c" * 10]}
    assert _earlier({"text": "only"}) == {}
    huge = reports.next_live_report(live, reports.report_from_item(
        _message("f4", "e" * 200), turn_id="turn-1"))
    assert reports.report_answers(huge) == ["e" * 200]  # text alone is over: none kept


def test_rpc_reports_carry_answers():
    from ccx.rpc import local_rpc
    view = local_rpc._report_view("codex:w", {
        "text": "two", "earlier_answers": ["one"], "truncated": False,
        "has_final_message": True, "status": "completed"})
    assert view["earlier_answers"] == ["one"] and view["text"] == "two"
