"""Private rolling checkpoint for the Claude history text renderer."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass, fields, replace

from ccx.claude.transcript import _complete_line_end, open_original_claude_source
from ccx.errors import SessionNotFound, SessionUnavailable
from ccx.ops import conversation as conv, history as hist
from ccx.ops.conversation_paging import _source_transition_is_append_only
from ccx.store.store import HISTORY_CHECKPOINT
from ccx.store.worker_state import normalize_native_state

_VERSION = 1
_ADVANCE_BYTES = 64 * 1024 * 1024
_ADVANCE_TURNS = 200


def _source(st, eof):
    return dict(dev=st.st_dev, ino=st.st_ino, size=st.st_size, mtime_ns=st.st_mtime_ns, eof=eof)


def _consistent(saved, current):
    if saved["size"] == current["size"] and saved["mtime_ns"] != current["mtime_ns"]:
        return False
    return _source_transition_is_append_only(saved, current)


def _checksum(data):
    raw = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode()).hexdigest()


@dataclass(frozen=True)
class _Checkpoint:
    offset: int
    uuid: str
    fingerprint: str
    prefix: hist.HistoryPrefix
    prefix_max_ms: int | None
    keys: frozenset[conv._ClaudeLink]

    def accepts(self, opts: hist.Options) -> bool:
        # Missing timestamps fall back to the turn span, or zero. A message
        # exactly at the lower bound is included.
        if opts.since is not None and (opts.since <= 0 or self.prefix_max_ms is None
                                       or opts.since <= self.prefix_max_ms / 1000):
            return False
        if opts.turns:
            # Relative ranges are checked again once we know the actual last turn.
            for part in opts.turns.replace("#", "").split(","):
                first = part.strip().partition("-")[0].partition(".")[0]
                if first and int(first) <= self.prefix.count:
                    return False
            return True
        if opts.search:
            return False
        if opts.since:
            # Context around the first hit could reach back into the prefix.
            return not opts.context
        return not opts.until and opts.view != "map"

    def matches(self, starts: list[conv._ClaudeTurnStart]) -> bool:
        if not starts:
            return False
        first = starts[0]
        if (not first.safe or first.offset != self.offset or first.uuid != self.uuid
                or first.fingerprint != self.fingerprint):
            return False
        # The structural prepass sees even suppressed rows and rows after the last opener.
        groups = {conv._link_group(key) for key in self.keys}
        return not any(conv._link_group(key) in groups for _, key in first._links)


def _valid_key(key):
    if not isinstance(key, list) or not key:
        return False
    if key[0] in ("boundary", "summary"):
        return len(key) == 2 and isinstance(key[1], str) and bool(key[1])
    return (key[0] == "plain" and len(key) == 4
            and all(isinstance(s, str) and s for s in key[1:3])
            and (key[3] is None or isinstance(key[3], str)))


def _load(store, scope, source):
    try:
        envelope = store.read_worker_sidecar(scope["worker"], HISTORY_CHECKPOINT)
        if not envelope:
            return None
        data = envelope["data"]
        if (envelope["sha256"] != _checksum(data) or data["scope"] != scope
                or data["version"] != _VERSION or data["pending_cron"] is not False):
            return None
        saved = data["source"]
        offset = data["offset"]
        if (any(type(saved[k]) is not int for k in source)
                or type(offset) is not int or not 0 < offset < saved["eof"] <= saved["size"]
                or not _consistent(saved, source)
                or set(data["prefix"]) != {f.name for f in fields(hist.HistoryPrefix)}):
            return None
        prefix = hist.HistoryPrefix(**data["prefix"])
        if type(prefix.count) is not int or not 0 < prefix.count <= offset:
            return None
        for t in (prefix.min_start, prefix.max_end, prefix.last_gap_time):
            if t is not None and (type(t) not in (int, float) or not -62135596800 <= t < 253402300800):
                return None
        compact = prefix.latest_compact
        if compact is not None and not (
            isinstance(compact, list) and len(compact) == 2
            and all(type(n) is int for n in compact) and 0 < compact[0] <= prefix.count
            and compact[1] >= 0
        ):
            return None
        if compact is not None:
            prefix = replace(prefix, latest_compact=tuple(compact))
        high = data["prefix_max_ms"]
        keys = data["keys"]
        if ((high is not None and (type(high) is not int or high.bit_length() > 63))
                or not isinstance(keys, list) or not all(map(_valid_key, keys))):
            return None
        return _Checkpoint(offset, data["uuid"], data["fingerprint"], prefix, high,
                           frozenset(map(tuple, keys)))
    except (OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
        return None


def _advance(store, scope, source, starts, previous, replayed):
    prefix = replayed.prefix if replayed else hist.HistoryPrefix()
    if previous:
        turns_since = prefix.count + len(starts) - previous.prefix.count
        if source["eof"] - previous.offset < _ADVANCE_BYTES and turns_since < _ADVANCE_TURNS:
            return
    # Retain the entire default window. A full pass after a cache miss builds
    # the first checkpoint even if it hasn't crossed an advancement threshold.
    cut = next((s for s in reversed(starts[:len(starts) - hist.DEFAULT_WINDOW + 1])
                if s.safe and s.prefix_clean and s.sequence > 1), None)
    if cut is None or (previous and cut.offset <= previous.offset):
        return

    compact = prefix.latest_compact
    if cut.latest_compact:
        seq, n = cut.latest_compact
        compact = (prefix.count + seq, n)
    starts_at = (prefix.min_start, hist._epoch_iso(cut.min_start))
    ends_at = (prefix.max_end, hist._epoch_iso(cut.max_end))
    times = (replayed.prefix_max_ms if replayed else None, cut.prefix_max_ms)
    header = hist.HistoryPrefix(
        count=prefix.count + cut.sequence - 1,
        min_start=min((t for t in starts_at if t is not None), default=None),
        max_end=max((t for t in ends_at if t is not None), default=None),
        last_gap_time=hist._epoch_iso(cut.last_gap_time) or prefix.last_gap_time,
        latest_compact=compact,
    )
    keys = cut.prefix_keys
    if replayed:
        keys.update(replayed.keys)
    data = dict(scope=scope, version=_VERSION, source=source, offset=cut.offset, uuid=cut.uuid,
                fingerprint=cut.fingerprint, prefix=asdict(header), pending_cron=cut.pending_cron,
                prefix_max_ms=max((t for t in times if t is not None), default=None),
                keys=sorted(keys, key=repr))
    store.write_history_checkpoint(scope["worker"], {"data": data, "sha256": _checksum(data)})


def _read_pinned(store, owner, rec, opts, pinned, st, eof):
    scope = dict(generation=store.generation, worker=owner.worker, session_id=rec["native"]["sessionId"])
    source = _source(st, eof)
    saved = _load(store, scope, source)
    replay = saved if saved and saved.accepts(opts) else None
    while True:
        starts = []
        doc = conv.build_claude(
            {**rec, "transcript": pinned, "short": owner.short, "sessionId": scope["session_id"]},
            worker=owner.worker, state=normalize_native_state((rec.get("lifecycle") or {}).get("state")),
            max_tool_result_bytes=None if opts.needs_full_results() else 4096,
            after_offset=replay.offset if replay else 0, before_offset=eof, on_turn=starts.append,
        )
        after = os.fstat(pinned.fd)
        if after.st_size != st.st_size or after.st_mtime_ns != st.st_mtime_ns:
            current = _source(after, _complete_line_end(pinned.fd, after.st_size))
            if not _consistent(source, current):
                if not replay:
                    raise SessionUnavailable("Claude transcript changed during history read")
                # Retry once from zero, still on the same verified descriptor.
                st, eof, source = after, current["eof"], current
                replay = saved = None
                del doc
                continue
        partial = doc["completeness"]["status"] == "partial"
        if not replay:
            break
        if not replay.matches(starts):
            saved = None  # Invalid even before the next advancement threshold.
        elif not partial and len(starts) >= hist.DEFAULT_WINDOW:
            last = replay.prefix.count + len(starts)
            sel = hist.parse_turns(opts.turns, last)
            if not sel.turns or min(sel.turns) > replay.prefix.count:
                break
        # Release the suffix before materializing the full document.
        replay = None
        del doc

    if not partial and len(starts) > hist.DEFAULT_WINDOW:
        try:
            _advance(store, scope, source, starts, saved, replay)
        except (OSError, ValueError, TypeError, OverflowError, RecursionError):
            pass  # The cache is disposable. The caller still revalidates the store.
    if replay:
        for turn in doc["turns"]:
            turn["sequence"] += replay.prefix.count
    result = hist.project(doc, name=rec.get("name"))
    if replay:
        result.prefix = replay.prefix
    return result


def read_claude_history(store, owner, rec, opts: hist.Options) -> hist.History:
    with open_original_claude_source(store, owner, rec) as source:
        if source is None:
            raise SessionNotFound(f"no original Claude transcript available for {owner.worker}",
                                  short=owner.short)
        pinned, st, eof, _, _ = source
        return _read_pinned(store, owner, rec, opts, pinned, st, eof)
