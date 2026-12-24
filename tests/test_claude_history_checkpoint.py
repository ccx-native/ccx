"""Replay checks for Claude history. Only synthetic JSONL is written here."""

import io
import json
import os

import pytest

from ccx.claude.transcript import (
    PinnedNativeSource, _complete_line_end, _iter_transcript, _parse_event_ts_ms,
)
from ccx.ops import conversation as conv, conversation_paging as paging, history as hist

from test_history import _assistant, _bash, _queued, _result, _text, _user


def _boundary(uid):
    return {"type": "system", "subtype": "compact_boundary", "uuid": uid}


def _summary(uid, parent):
    return _user(uid, "summary", 5, isCompactSummary=True, parentUuid=parent)


def _anchor(uid, summary):
    return {**_boundary(uid), "compactMetadata": {"preservedSegment": {"anchorUuid": summary}}}


def _wrapped(uid, args="one"):
    return _user(uid, f"<command-name>/test</command-name><command-args>{args}</command-args>",
                 6, promptId="p")


def _lines(rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in rows)


def _snapshot(path):
    with path.open("rb") as f:
        st = os.fstat(f.fileno())
        return dict(dev=st.st_dev, ino=st.st_ino, size=st.st_size, mtime_ns=st.st_mtime_ns,
                    eof=_complete_line_end(f.fileno(), st.st_size))


def _read(path, eof, offset=0, state="idle"):
    with path.open("rb") as f:
        return conv.build_claude(
            {"transcript": PinnedNativeSource(f.fileno()), "short": "synthetic"},
            state=state, worker="claude:synthetic", max_tool_result_bytes=4096,
            after_offset=offset, before_offset=eof,
        )


def _observe(path, eof):
    events = list(_iter_transcript(path, before_offset=eof))
    starts = []
    observed = conv._normalize_claude_events(
        events, conv._Counters(), 4096, fingerprints=False, on_turn=starts.append)
    assert observed == conv._normalize_claude_events(
        events, conv._Counters(), 4096, fingerprints=False)
    assert [s.sequence for s in starts] == [t["sequence"] for t in observed[0]]
    by_offset = {e["_ccx_start_offset"]: e for e in events}
    for s in starts:
        row = by_offset[s.offset]
        assert s.uuid == row.get("uuid")
        assert s.fingerprint == paging._event_fingerprint(row)
    return starts


def _render(history, **options):
    out = io.StringIO()
    hist.render_history(history, hist.options(**options), out, many=False, zone="local")
    return out.getvalue()


def _restore_header(history, cut):
    # Test-only empty turns supply exactly the aggregates read by header/idle_gaps.
    prefix = [hist.Turn(i, None, None, None) for i in range(1, cut.sequence)]
    if not prefix:
        return
    prefix[0].start = hist._epoch_iso(cut.min_start)
    prefix[0].end = hist._epoch_iso(cut.max_end)
    prefix[-1].end = hist._epoch_iso(cut.last_gap_time)
    if cut.latest_compact:
        turn, ordinal = cut.latest_compact
        prefix[turn - 1].messages.append(hist.Message(turn, ordinal, "compact"))
    history.turns[:0] = prefix


def _parity(path, eof, full, cut):
    assert cut.safe
    base = cut.sequence - 1
    tail = _read(path, eof, cut.offset, full["state"])
    for turn in tail["turns"]:
        turn["sequence"] += base
    assert tail["turns"] == full["turns"][base:]
    expected = hist.project(full)
    actual = hist.project(tail)
    assert actual.turns == expected.turns[base:]
    assert actual.notes == expected.notes
    n = len(actual.turns)
    _restore_header(actual, cut)
    for view in ("trace", "outline"):
        opts = dict(view=view, turns=f"-{n}")
        assert _render(actual, **opts) == _render(expected, **opts)
    if n >= hist.DEFAULT_WINDOW or not base:
        assert _render(actual) == _render(expected)


def _all_cuts(path, state="idle"):
    eof = _snapshot(path)["eof"]
    full = _read(path, eof, state=state)
    starts = _observe(path, eof)
    assert len(starts) == len(full["turns"])
    events = list(_iter_transcript(path, before_offset=eof))
    for cut in starts:
        if not cut.safe:
            continue
        times = [_parse_event_ts_ms(e) for e in events if e["_ccx_start_offset"] < cut.offset]
        assert cut.prefix_max_ms == max((t for t in times if t is not None), default=None)
        _parity(path, eof, full, cut)
    return starts


def _mixed():
    result = _result("r", "x", "done", 2)["message"]["content"][0]
    media = {"type": "image", "source": {"type": "base64", "data": "YQ=="}}
    return [
        _user("double", [result, _text("second opening")], 0),
        _user("start", "prompt", 1),
        _assistant("a1", 2, _bash("x", "ls", "list")),
        _user("mixed", [result, _text("prompt after result")], 3),
        _user("other", [{"type": "future"}, _text("next")], 4),
        _assistant("a2", 5, _bash("x", "pwd", "path")),
        _user("pending", "new", 6),
        _assistant("a3", 7, _bash("x", "ls", "list")),
        _result("r3", "x", "failed", 8, is_error=True),
        _user("interrupt", "[Request interrupted by user]", 9),
        {**_assistant("error", 10, _text("failure")), "isApiErrorMessage": True},
        _queued("steer", "still running", 11),
        {"type": "system", "subtype": "turn_duration"},
        _queued("queue", "after duration", 12),
        _user("meta", "hidden", 13, isMeta=True),
        _user("media", [media], 14, isMeta=True),
        _user("document", [{"type": "document"}], 15),
        {"type": "system", "subtype": "scheduled_task_fire"},
        _user("cron", "scheduled", 16),
        _user("ok", "ordinary", 17),
        _assistant("a4", 18, _text("answer"), mid="shared"),
        _user("last", "final", 19),
        _assistant("a5", 20, _text("running"), _bash("z", "pwd", "path"), mid="shared"),
    ]


@pytest.mark.parametrize("state", ["idle", "busy"])
def test_openings_and_replay(tmp_path, state):
    path = tmp_path / "session.jsonl"
    rows = _mixed()
    for row in (rows[-3], rows[-1]):
        row["message"]["usage"] = {"output_tokens": 1}
    path.write_bytes(_lines(rows))
    starts = _all_cuts(path, state)
    assert [s.uuid for s in starts] == [
        "double", "double", "start", "mixed", "other", "pending", "interrupt",
        "queue", "media", "document", "cron", "ok", "last"]
    assert starts[0].offset == starts[1].offset == 0
    assert [s.uuid for s in starts if s.safe] == ["start", "interrupt", "ok", "last"]
    assert [s.uuid for s in starts if s.pending_cron] == ["cron"]


def test_exact_link_groups_and_prefix_keys(tmp_path):
    path = tmp_path / "session.jsonl"
    path.write_bytes(_lines([
        _user("first", "start", 0), _boundary("b"), _user("between", "turn", 1),
        _summary("s", "b"), _user("plain", "/test one", 2, promptId="p"),
        _wrapped("different", "two"), _user("split", "turn", 3), _wrapped("duplicate"),
        _user("free", "next", 4), _summary("orphan", "o"), _boundary("d"),
        _summary("s1", "d"), _user("ambiguous", "turn", 5), _summary("s2", "d"),
        _summary("reverse", "later"), _user("before", "turn", 6), _boundary("later"),
        _boundary("twice"), _user("inside", "turn", 7), _boundary("twice"),
        _summary("s3", "twice"), _user("last", "end", 8),
    ]))
    starts = _all_cuts(path)
    assert [s.uuid for s in starts if s.safe] == ["first", "plain", "free", "last"]
    assert starts[0].prefix_keys == set()
    assert starts[-1].prefix_keys == {
        ("boundary", "b"), ("summary", "b"), ("summary", "o"),
        ("boundary", "d"), ("summary", "d"), ("plain", "p", "/test", "one"),
        ("summary", "later"), ("boundary", "later"),
        ("boundary", "twice"), ("summary", "twice"),
        *(("summary-id", uid) for uid in ("s", "orphan", "s1", "s2", "reverse", "s3")),
    }
    assert not {"duplicate", "s", "reverse"} & {s.uuid for s in starts}


def test_an_anchor_group_blocks_the_cut_between_its_rows(tmp_path):
    path = tmp_path / "session.jsonl"
    path.write_bytes(_lines([
        _user("first", "start", 0), _anchor("b", "s"), _user("between", "turn", 1),
        _summary("s", "att-1"), _user("free", "next", 2), _summary("r", "att-2"),
        _user("reverse", "turn", 3), _anchor("c", "r"), _user("last", "end", 4),
    ]))
    starts = _all_cuts(path)
    assert [s.uuid for s in starts if s.safe] == ["first", "free", "last"]
    assert not {"s", "r"} & {s.uuid for s in starts}


def test_default_window_with_prefix_compaction_and_idle_gap(tmp_path):
    path = tmp_path / "session.jsonl"
    path.write_bytes(_lines([
        _user("initial", "start", 0), _boundary("b"), _summary("s", "b"),
        _user("prior", "before gap", 1),
        *[{**_user(str(i), "recent", i), "timestamp": f"2026-11-03T10:{i:02d}:00Z"}
          for i in range(hist.DEFAULT_WINDOW)],
    ]))
    starts = _all_cuts(path)
    assert starts[2].safe and starts[2].latest_compact == (1, 1)
    events = list(_iter_transcript(path))
    with_fingerprints = []
    actual = conv._normalize_claude_events(
        events, conv._Counters(), 4096, on_turn=with_fingerprints.append)
    assert actual == conv._normalize_claude_events(events, conv._Counters(), 4096)
    assert starts == with_fingerprints


def test_complete_fence_malformed_sidechain_and_time(tmp_path):
    path = tmp_path / "session.jsonl"
    end = _lines([_user("partial", "new", 30)])
    path.write_bytes(_lines([
        _user("a", "first", 30), _assistant("aa", 40, _text("old")),
        _user("b", "earlier", 5), _boundary("compact"), _assistant("ab", 4, _text("back")),
        _user("excluded", "side", 59, isSidechain=True),
        {"type": "last-prompt", "timestamp": "2026-11-02T10:52:00.999Z"},
        {"type": "user", "message": {"content": "undated"}},
        {"type": "user", "timestamp": 0, "message": {"content": "epoch"}},
        {**_user("c", "gap", 45), "timestamp": "2026-11-03T10:00:00Z"},
    ]) + b"broken\n" + end[:-1])
    starts = _all_cuts(path)
    assert [s.uuid for s in starts if s.safe] == ["a", "b", "c"]
    cut = starts[-1]
    assert cut.min_start == "2026-11-02T10:05:00Z"
    assert cut.max_end == "2026-11-02T10:40:00Z"
    assert cut.last_gap_time == "2026-11-02T10:04:00Z"
    assert cut.latest_compact == (2, 1)
    assert cut.prefix_max_ms % 1000 == 999
    before = _snapshot(path)
    assert _read(path, before["eof"])["completeness"]["status"] == "partial"
    with path.open("ab") as f:
        f.write(b"\n")
    after = _snapshot(path)
    assert paging._source_transition_is_append_only(before, after)
    assert _observe(path, after["eof"])[-1].uuid == "partial"
    # A structurally safe cut cannot by itself preserve prefix warnings.
    assert _read(path, after["eof"], before["eof"])["completeness"]["status"] == "complete"


def _overlap(path, eof, cut):
    rows = []
    conv._claude_structural_links(
        list(_iter_transcript(path, after_offset=cut.offset, before_offset=eof)), rows)
    prefix = {key[1:] for key in cut.prefix_keys}
    return any(key[1:] in prefix for _, key in rows)


def test_replay_during_growth(tmp_path):
    path = tmp_path / "session.jsonl"
    path.write_bytes(_lines([_user("seed", "start", 0), _user("cut", "next", 1)]))
    before = _snapshot(path)
    cut = _observe(path, before["eof"])[-1]
    # Cycle through open and settled calls, then through an unlinked and linked boundary.
    cycle = _mixed() + [_result("rz", "z", "done", 21)]
    for i in range(200):
        phase = i % (len(cycle) + 3)
        if phase < len(cycle):
            row = dict(cycle[phase], uuid=f"row-{i}")
        elif phase == len(cycle):
            row = _boundary(f"b-{i}")
        elif phase == len(cycle) + 1:
            row = _summary(f"s-{i}", f"b-{i - 1}")
        else:
            row = _user(f"settled-{i}", "next", 22)
        with path.open("ab") as f:
            f.write(_lines([row]))
        after = _snapshot(path)
        assert paging._source_transition_is_append_only(before, after)
        eof = after["eof"]
        assert not _overlap(path, eof, cut)
        _parity(path, eof, _read(path, eof), cut)
        if phase == len(cycle) + 2:
            candidates = [s for s in _observe(path, eof) if s.safe and s.offset > cut.offset]
            cut = candidates[-1]
            assert cut.uuid == f"settled-{i}"
        before = after
    assert cut.sequence > 30


@pytest.mark.parametrize("prefix,appended", [
    ([_boundary("c")], _summary("s", "c")),
    ([_summary("s", "c")], _boundary("c")),
    ([_boundary("c"), _summary("s", "c")], _summary("again", "c")),
    ([_boundary("c"), _summary("s", "c")], _boundary("c")),
    ([_anchor("c", "s")], _summary("s", "attachment")),
    ([_summary("s", "attachment")], _anchor("c", "s")),
    ([_anchor("c", "s"), _summary("s", "attachment")], _anchor("again", "s")),
    ([_user("plain", "/test one", 1, promptId="p")], _wrapped("wrapper")),
])
def test_growth_can_invalidate_a_previously_safe_cut(tmp_path, prefix, appended):
    path = tmp_path / "session.jsonl"
    path.write_bytes(_lines([_user("a", "start", 0), *prefix, _user("cut", "next", 2),
                             _wrapped("unrelated", "two")]))
    cut = next(s for s in _all_cuts(path) if s.uuid == "cut")
    assert cut.safe and not _overlap(path, _snapshot(path)["eof"], cut)
    with path.open("ab") as f:
        f.write(_lines([appended]))
    assert _overlap(path, _snapshot(path)["eof"], cut)
    assert not next(s for s in _all_cuts(path) if s.uuid == "cut").safe


@pytest.mark.parametrize("change", ["replace", "shrink", "rewrite"])
def test_source_change_invalidates_saved_cut(tmp_path, change):
    path = tmp_path / "session.jsonl"
    rows = [_user("a", "start", 0), _user("b", "second", 1), _user("c", "third", 2)]
    path.write_bytes(_lines(rows))
    cut = _all_cuts(path)[1]
    before = _snapshot(path)
    if change == "replace":
        new = tmp_path / "replacement"
        new.write_bytes(_lines(rows))
        new.replace(path)
    elif change == "shrink":
        path.write_bytes(_lines(rows[:-1]))
    else:
        rows[0] = _user("a", "     ", 0)
        path.write_bytes(_lines(rows))
        stamp = before["mtime_ns"] + 2_000_000_000
        os.utime(path, ns=(stamp, stamp))
    after = _snapshot(path)
    assert not paging._source_transition_is_append_only(before, after)
    opener = next(s for s in _all_cuts(path) if s.uuid == "b")
    assert (opener.offset, opener.fingerprint) == (cut.offset, cut.fingerprint)
    if change == "rewrite":
        assert after["size"] == before["size"]
        assert opener.sequence != cut.sequence
