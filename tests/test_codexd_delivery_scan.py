"""codexd rereads only new or changed delivery receipts, not a worker's history."""
from __future__ import annotations

import os
from types import SimpleNamespace

from ccx.codex import delivery as codex_delivery
from ccx.codex.daemon.daemon import CodexDaemon
from ccx.store.store import _digest
from test_codex_delivery_recovery_reconcile import ack_digest, bound  # noqa: F401
from test_generation_store import B, short_root  # noqa: F401


def _settled(store, index):
    token, turn = f"settled-{index}", f"turn-{index}"
    row, _ = codex_delivery.prepare(B, token, "input", mode="new_turn_only")
    intent = store.begin_native_intent(
        B, family="codex-send", action="send", operation_id=token,
        intent_sha256=_digest(codex_delivery.intent_spec(row)))
    row = codex_delivery.mark_submitted(B, token)
    store.dispatch_native_intent_once(intent, bounded_submit=lambda _b: {"accepted": True})
    digest = ack_digest(store, row, turn)
    codex_delivery.mark_accepted(B, token, turn_id=turn, evidence=digest)
    store.settle_native_intent(intent, state="accepted", native_evidence_sha256=digest)


def _touch_dir(store):
    # Receipt writes are atomic renames, which bump the directory mtime; make
    # sure a fast test still sees a new stamp.
    with store.lease(), store._gen("semantic-deliveries", "codex", B) as fd:
        st = os.stat(fd)
        os.utime(fd, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))


def test_scan_reads_only_new_receipts(bound, monkeypatch):  # noqa: F811
    store, _thread, _calls = bound
    tracked, effects = [], []
    daemon = SimpleNamespace(
        _uuid_store=store, _delivery_dirs_seen={}, _delivery_files_done={},
        track_delivery=lambda *args: tracked.append(args[1]))
    daemon._delivery_file_marks = lambda wid: CodexDaemon._delivery_file_marks(daemon, wid)
    real = store.read_receipt
    monkeypatch.setattr(store, "read_receipt", lambda handle, family, token: (
        effects.append(token), real(handle, family, token))[1])

    def scan():
        effects.clear()
        tracked.clear()
        CodexDaemon._scan_delivery_receipts(daemon)
        return sorted(effects), sorted(tracked)

    for index in range(20):
        _settled(store, index)
    assert len(scan()[0]) == 20
    assert scan() == ([], [])                       # directory unchanged
    _touch_dir(store)
    assert scan() == ([], [])                       # nothing new in it
    _settled(store, 20)
    _touch_dir(store)
    assert scan() == (["settled-20"], [])
    codex_delivery.prepare(B, "pending", "input", mode="new_turn_only")
    _touch_dir(store)
    assert scan() == ([], ["pending"])              # unresolved: tracked
    _touch_dir(store)
    assert scan() == ([], ["pending"])              # and rechecked until it resolves
