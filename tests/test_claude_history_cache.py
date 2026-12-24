"""CLI-private history checkpoint on original, synthetic Claude sources."""

import io
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from ccx.cli import main as cli
from ccx.ops import claude_history as cache, conversation as conv, history as hist
from ccx.store.store import HISTORY_CHECKPOINT
from ccx.workers import WorkerClient

from test_claude_history_checkpoint import _boundary, _lines, _summary, _wrapped
from test_generation_store import A, B, short_root  # noqa: F401
from test_history import _assistant, _bash, _result, _text, _user
from test_worker_telemetry import original_sources  # noqa: F401


def _rows(n=40, start=1):
    return [_user(f"u{i}", f"prompt {i}", i % 60) for i in range(start, start + n)]


def _append(path, *rows):
    with path.open("ab") as f:
        f.write(_lines(rows))


def _render(history, opts, many=False):
    out = io.StringIO()
    hint = hist.render_history(history, opts, out, many=many, zone=hist.zone_name())
    if hint:
        print("\n" + hist.hint_line(hint), file=out)
    return out.getvalue()


@pytest.fixture
def source(original_sources, monkeypatch):
    store, _ = original_sources
    owner = store.resolve(A)
    rec = store.record(A)
    path = Path(rec["transcript"])
    sidecar = store.worker_path(A).parent / HISTORY_CHECKPOINT
    offsets = []
    build = conv.build_claude

    def track(*args, **kwargs):
        offsets.append(kwargs.get("after_offset", 0))
        return build(*args, **kwargs)

    monkeypatch.setattr(conv, "build_claude", track)

    def check(*, many=False, **kwargs):
        opts = hist.options(**kwargs)
        doc = WorkerClient().conversation(
            A, max_tool_result_bytes=None if opts.needs_full_results() else 4096)
        expected = hist.project(doc, name=rec.get("name"))
        offsets.clear()
        actual = cache.read_claude_history(store, owner, rec, opts)
        assert _render(actual, opts, many) == _render(expected, opts, many)
        assert actual.turns == expected.turns[actual.prefix.count:]
        assert actual.notes == expected.notes
        return offsets.copy()

    return store, path, sidecar, check


def _data(sidecar):
    envelope = json.loads(sidecar.read_bytes())
    assert envelope["sha256"] == cache._checksum(envelope["data"])
    return envelope["data"]


def test_selectors_and_full_output(source):
    store, path, sidecar, check = source
    _append(path, *_rows(9), _boundary("b"), _summary("s", "b"),
            _user("u10", "previous", 10),
            {"type": "last-prompt", "timestamp": "2026-11-02T10:13:00.123Z"},
            *_rows(30, 11), _assistant("a", 41, _bash("x", "pwd", "path")),
            _result("r", "x", "z" * 8000, 42), _assistant("final", 43, _text("answer")))
    assert check() == [0]
    saved = _data(sidecar)
    off = saved["offset"]
    assert off > 0 and saved["prefix"]["count"] == 10
    assert saved["prefix"]["latest_compact"] == [9, 1]
    assert not sidecar.stat().st_mode & 0o077
    stamp = sidecar.stat()
    for opts in ({}, dict(many=True), dict(turns="-1"), dict(turns="-30"),
                 dict(turns="11-13,35-"), dict(turns="40.1", full=True),
                 dict(turns="11.0,12-14"), dict(turns="11-", view="map"),
                 dict(turns="-5", grep="prompt"), dict(view="trace", role="output"),
                 dict(since="2026-11-02T10:13:00.124Z")):
        assert check(**opts) == [off]
    for opts in (dict(turns="10"), dict(turns="10.0,11-"), dict(turns="1-"),
                 dict(grep="prompt"), dict(cmd="pwd"), dict(errors=True),
                 dict(view="map"), dict(until="2026-11-03"),
                 dict(since="2026-11-02T10:13:00.123Z"),
                 dict(since="2026-11-02T10:14:00Z", context=3)):
        assert check(**opts) == [0]
    assert check(turns="-31")[-1] == 0
    assert (sidecar.stat().st_ino, sidecar.stat().st_mtime_ns) == (stamp.st_ino, stamp.st_mtime_ns)
    assert not (store.worker_path(B).parent / HISTORY_CHECKPOINT).exists()


def test_only_history_cli_uses_checkpoint(source, monkeypatch, capsys, tmp_path):
    store, path, sidecar, check = source
    _append(path, *_rows(), _assistant("a", 41, _bash("x", "pwd", "path")),
            _result("r", "x", "z" * 8000, 42))
    client = WorkerClient()
    expected = hist.project(client.conversation(A), name=store.record(A).get("name"))
    assert not sidecar.exists()
    cli._main(["history", A])
    assert capsys.readouterr().out == _render(expected, hist.options())
    assert _data(sidecar)["prefix"]["count"] == 10
    with monkeypatch.context() as patch:
        patch.setattr(WorkerClient, "conversation", lambda *a, **k: pytest.fail("public path"))
        cli._main(["history", A, "--turns", "40.1", "--full"])
        assert capsys.readouterr().out == _render(expected, hist.options(turns="40.1", full=True))
    monkeypatch.setattr(cache, "_load", lambda *a: pytest.fail("history-only sidecar"))
    assert len(client.conversation(A)["turns"]) == 40
    cli._main(["logs", A])
    assert len(json.loads(capsys.readouterr().out)["turns"]) == 40
    exported = client.export_conversation(A, tmp_path / "export", include_native=False)
    assert exported["turn_count"] == 40
    assert client.conversation_page(A)["records"]


def test_sidecar_hashes_private_link_groups(source):
    _, path, sidecar, check = source
    boundary = "11111111-2222-4333-8444-555555555555"
    _append(path, _user("cmd", "/private-command private-argument", 1, promptId="private-prompt"),
            _boundary(boundary), _summary("child", boundary), *_rows())
    assert check() == [0]
    data = _data(sidecar)
    assert data["version"] == 3
    assert len(data["keys"]) == 3  # command, boundary, summary
    raw = sidecar.read_text()
    for value in ("private-command", "private-argument", "private-prompt", boundary):
        assert value not in raw
    assert check() == [data["offset"]]


def test_advance_after_200_turns_merges_prefix(source):
    _, path, sidecar, check = source
    _append(path, _user("cmd", "/test one", 1, promptId="p"), _boundary("first"),
            {"type": "last-prompt", "timestamp": "2026-11-04T10:13:00.123Z"},
            *_rows(39, 2))
    assert check() == [0]
    saved = _data(sidecar)
    _append(path, _boundary("second"), _summary("child", "second"), *_rows(169, 41))
    assert check() == [saved["offset"]]
    assert _data(sidecar) == saved
    _append(path, *_rows(1, 210))
    assert check() == [saved["offset"]]
    new = _data(sidecar)
    assert new["offset"] > saved["offset"]
    assert new["prefix"]["count"] == 180
    assert new["prefix"]["latest_compact"] == [40, 1]
    assert new["prefix_max_ms"] == saved["prefix_max_ms"]
    assert set(new["keys"]) == {
        cache._checksum(("p", "/test", "one")), cache._checksum(("first",)),
        cache._checksum(("second",)), cache._checksum(("child",))}
    assert check() == [new["offset"]]
    _append(path, _wrapped("crossing"))
    assert check() == [new["offset"], 0]


def test_byte_threshold_needs_forward_progress(source, monkeypatch):
    _, path, sidecar, check = source
    _append(path, *_rows())
    check()
    saved = _data(sidecar)
    monkeypatch.setattr(cache, "_ADVANCE_BYTES", 1)
    _append(path, _assistant("a", 42, _text("still running")))
    assert check() == [saved["offset"]]
    assert _data(sidecar) == saved
    _append(path, *_rows(1, 41))
    assert check() == [saved["offset"]]
    assert _data(sidecar)["prefix"]["count"] == 11


@pytest.mark.parametrize("prefix,appended", [
    ([_boundary("c")], _summary("s", "c")),
    ([_summary("s", "c")], _boundary("c")),
    ([_boundary("c"), _summary("s", "c")], _summary("again", "c")),
    ([_boundary("c"), _summary("s", "c")], _boundary("c")),
    ([_user("plain", "/test one", 1, promptId="p")], _wrapped("match")),
])
def test_appended_structural_overlap(source, prefix, appended):
    _, path, sidecar, check = source
    _append(path, _user("a", "start", 0), _user("b", "before group", 1), *prefix, *_rows())
    check()
    off = _data(sidecar)["offset"]
    _append(path, _wrapped("unrelated", "two"))
    assert check() == [off]
    _append(path, appended)
    assert check() == [off, 0]
    assert check() == [_data(sidecar)["offset"]]


@pytest.mark.parametrize("bad", [
    b"broken\n", _lines([_result("unknown", "missing", "no call", 1)]),
    _lines([_user("omitted", [None], 1)]),
])
def test_unclean_prefix_never_cached(source, bad):
    _, path, sidecar, check = source
    path.write_bytes(bad + _lines(_rows()))
    assert check() == [0]
    assert not sidecar.exists()


def test_pending_and_partial_suffix(source, monkeypatch):
    _, path, sidecar, check = source
    _append(path, *_rows())
    check()
    saved = _data(sidecar)
    off = saved["offset"]
    monkeypatch.setattr(cache, "_ADVANCE_BYTES", 1)
    _append(path, _result("unpaired", "unknown", "warning", 42), *_rows(50, 41))
    assert check() == [off]
    # The warning must stay in the suffix, even after rolling forward.
    new = _data(sidecar)
    assert new["prefix"]["count"] == 39
    off = new["offset"]
    with path.open("ab") as f:
        f.write(b"broken")
    assert check() == [off]
    with path.open("ab") as f:
        f.write(b"\n")
    assert check() == [off, 0]
    assert _data(sidecar) == new


def test_native_shape_guard():
    state = conv._ClaudeObservations([])
    for value in (None, 42, ["unexpected"]):
        state.item({}, {"kind": "other", "native": value})
    assert not state.pending_cron


@pytest.mark.parametrize("damage", ["json", "checksum", "version", "scope", "keys",
                                    "offset", "pending_cron", "fingerprint", "uuid"])
def test_corrupt_or_unverifiable_sidecar(source, damage):
    _, path, sidecar, check = source
    _append(path, *_rows())
    check()
    data = _data(sidecar)
    off = data["offset"]
    if damage == "json":
        sidecar.write_bytes(b"broken")
    else:
        if damage == "version":
            data["version"] = 2  # turns counted before anchors paired summaries
        elif damage == "scope":
            data["scope"]["session_id"] = B
        elif damage == "offset":
            data["offset"] = -1
        elif damage == "keys":
            data["keys"] = [["plain", "p"]]
        elif damage == "pending_cron":
            data["pending_cron"] = True
        elif damage in ("fingerprint", "uuid"):
            data[damage] = "0" * 64
        envelope = dict(data=data, sha256=cache._checksum(data))
        if damage == "checksum":
            data["prefix"]["count"] -= 1
        sidecar.write_text(json.dumps(envelope))
    offsets = check()
    assert offsets[-1] == 0
    assert check() == [off]


@pytest.mark.parametrize("change", ["replace", "shrink", "rewrite", "edited-opener"])
def test_source_revalidation(source, change):
    _, path, sidecar, check = source
    rows = _rows()
    _append(path, *rows)
    check()
    data = _data(sidecar)
    if change == "replace":
        other = path.with_suffix(".new")
        other.write_bytes(_lines(rows))
        other.chmod(0o600)
        other.replace(path)
    elif change == "shrink":
        path.write_bytes(_lines(rows[:-1]))
    elif change == "rewrite":
        rows[0]["message"]["content"] = " " * len("prompt 1")
        path.write_bytes(_lines(rows))
        t = data["source"]["mtime_ns"] + 2_000_000_000
        os.utime(path, ns=(t, t))
    else:
        rows[10]["message"]["content"] = "edited opener, same uuid"
        path.write_bytes(_lines(rows))
    assert check() == ([data["offset"], 0] if change == "edited-opener" else [0])
    assert check() == [_data(sidecar)["offset"]]


def test_short_or_unsafe_suffix_does_not_publish(source):
    _, path, sidecar, check = source
    _append(path, *_rows(30))
    assert check() == [0]
    assert not sidecar.exists()
    # Make the only cut with a prefix unsafe by keeping a call outstanding.
    path.write_bytes(_lines([_user("start", "prompt", 0),
                             _assistant("call", 1, _bash("x", "pwd", "path")), *_rows()]))
    assert check() == [0]
    assert not sidecar.exists()


def test_failed_write_and_no_fsync(source, monkeypatch):
    _, path, sidecar, check = source
    _append(path, *_rows())
    prior = set(sidecar.parent.iterdir())
    with monkeypatch.context() as patch:
        def fail(*args, **kwargs):
            raise OSError("read-only cache")

        patch.setattr(os, "replace", fail)
        assert check() == [0]
        assert set(sidecar.parent.iterdir()) == prior
    monkeypatch.setattr(os, "fsync", lambda *a: pytest.fail("cache should not fsync"))
    assert check() == [0]
    assert check() == [_data(sidecar)["offset"]]


def test_sidecar_symlink_never_followed_or_replaced(source, tmp_path):
    _, path, sidecar, check = source
    _append(path, *_rows())
    target = tmp_path / "outside"
    target.write_bytes(b"unchanged")
    sidecar.symlink_to(target)
    assert check() == [0]
    assert sidecar.is_symlink() and target.read_bytes() == b"unchanged"


def test_competing_publishers_leave_one_valid_checkpoint(source):
    store, path, sidecar, check = source
    _append(path, *_rows())
    owner = store.resolve(A)
    rec = store.record(A)
    prior = set(sidecar.parent.iterdir())

    def read(_):
        history = cache.read_claude_history(store, owner, rec, hist.options())
        return _render(history, hist.options())

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert len(set(pool.map(read, range(8)))) == 1
    assert set(sidecar.parent.iterdir()) == prior | {sidecar}
    assert check() == [_data(sidecar)["offset"]]


def test_change_during_replay_cannot_publish(source, monkeypatch):
    store, path, sidecar, check = source
    _append(path, *_rows())
    check()
    saved = _data(sidecar)
    build = conv.build_claude

    def change(*args, **kwargs):
        doc = build(*args, **kwargs)
        if kwargs["after_offset"]:
            path.write_bytes(b"")
        return doc

    monkeypatch.setattr(conv, "build_claude", change)
    history = cache.read_claude_history(store, store.resolve(A), store.record(A), hist.options())
    assert not history.turns and not history.prefix.count
    assert _data(sidecar) == saved


def test_bad_fingerprint_field_skips_cut_without_breaking_history(source):
    _, path, sidecar, check = source
    rows = _rows()
    rows[10]["unused"] = "\ud800"
    _append(path, *rows)
    assert check() == [0]
    saved = _data(sidecar)
    assert saved["uuid"] == "u10"
    assert check() == [saved["offset"]]


def test_checkpoint_uses_complete_eof_and_same_size_change_falls_back(source):
    _, path, sidecar, check = source
    _append(path, *_rows())
    eof = path.stat().st_size
    with path.open("ab") as f:
        f.write(_lines(_rows(1, 41))[:-1] + b" ")
    check()
    saved = _data(sidecar)
    assert saved["source"]["eof"] == eof
    assert check() == [saved["offset"]]
    with path.open("r+b") as f:
        f.seek(-1, os.SEEK_END)
        f.write(b"\n")
    stamp = saved["source"]["mtime_ns"] + 2_000_000_000
    os.utime(path, ns=(stamp, stamp))
    assert check() == [0]


def test_prefix_cron_and_calls_force_an_earlier_safe_opener(source):
    _, path, sidecar, check = source
    _append(path, *_rows(8), {"type": "system", "subtype": "scheduled_task_fire"},
            _user("cron", "scheduled", 9), _assistant("call", 9, _bash("x", "pwd", "path")),
            _user("pending", "next", 10), _result("r", "x", "done", 11), *_rows(29, 11))
    check()
    saved = _data(sidecar)
    assert saved["uuid"] == "u8"
    assert check(turns="-31", view="trace", role="user,tool,notify") == [saved["offset"]]
