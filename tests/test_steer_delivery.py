"""Native placement evidence and pure once-only host write decisions."""
from __future__ import annotations

import json

from ccx.ops import steer_ops as SO
from ccx.claude.transcript import queued_prompt_accepted, steer_evidence_events
from test_generation_store import short_root


def _transcript(tmp_path, events):
    path = tmp_path / "transcript.jsonl"
    with path.open("w") as f:
        for evt in events:
            f.write(json.dumps(evt) + "\n")
    return path


def _append(path, events):
    with open(path, "a") as f:
        for evt in events:
            f.write(json.dumps(evt) + "\n")


def _enqueue(text):
    return {"type": "queue-operation", "operation": "enqueue", "content": text,
            "uuid": f"enq-{text}"}


def _user(text, *, queued=False):
    content = ([{"type": "queued_command", "text": text}] if queued
               else [{"type": "text", "text": text}])
    return {"type": "user", "message": {"content": content}, "uuid": f"usr-{text}"}


def test_evidence_kinds_are_ranked_by_placement_strength(tmp_path):
    path = _transcript(tmp_path, [
        _enqueue("do the thing"),
        _user("do the thing", queued=True),
    ])
    kinds = [e["kind"] for e in steer_evidence_events(path, "do the thing")]
    assert kinds == ["enqueued", "consumed"]


def test_attachment_queued_command_is_consumed_evidence(tmp_path):
    text = "live queued instruction"
    path = _transcript(tmp_path, [
        {"type": "attachment",
         "uuid": "att-live",
         "attachment": {
             "type": "queued_command",
             "prompt": (
                 '<pasted_content id="abcd">\\n'
                 + text
                 + '\\n</pasted_content id="abcd">'
             ),
         }},
    ])
    events = list(steer_evidence_events(path, text))
    assert [e["kind"] for e in events] == ["consumed"]
    assert events[0]["uuid"] == "att-live"


def test_plain_user_event_is_started_not_consumed(tmp_path):
    path = _transcript(tmp_path, [_user("next turn please")])
    events = list(steer_evidence_events(path, "next turn please"))
    assert [e["kind"] for e in events] == ["started"]


def test_evidence_matches_claudes_tab_and_crlf_paste_normalization(tmp_path):
    # Claude expands tabs and normalizes CR/CRLF in every paste it inserts.
    path = _transcript(tmp_path, [
        _enqueue("step:\n    indented\nend"),
        _user("step:\n    indented\nend", queued=True),
    ])
    sent = "step:\r\n\tindented\rend\n"
    kinds = [e["kind"] for e in steer_evidence_events(path, sent)]
    assert kinds == ["enqueued", "consumed"]
    assert queued_prompt_accepted(path, sent)


def test_dequeue_is_only_a_queue_hint(tmp_path):
    path = _transcript(tmp_path, [
        {"type": "queue-operation", "operation": "dequeue", "content": "later"},
    ])
    assert [e["kind"] for e in steer_evidence_events(path, "later")] == ["dequeued"]


def test_evidence_is_fenced_by_byte_offset_not_text_containment(tmp_path):
    path = _transcript(tmp_path, [_enqueue("same words")])
    fence = path.stat().st_size
    # Nothing new after the fence: the identical older event must not count.
    assert list(steer_evidence_events(path, "same words", after_offset=fence)) == []
    _append(path, [_user("same words")])
    assert [e["kind"] for e in
            steer_evidence_events(path, "same words", after_offset=fence)] == ["started"]


def test_public_projection_speaks_only_the_placement_vocabulary():
    approved = {SO.PUBLIC_ACCEPTED_PENDING, SO.PUBLIC_CONSUMED,
                SO.PUBLIC_STARTED, SO.PUBLIC_UNKNOWN}
    for internal in SO.ALL_STATUSES:
        assert SO.public_status(internal) in approved
    assert SO.public_status("accepted") == SO.PUBLIC_ACCEPTED_PENDING
    assert SO.public_status("pasted") == SO.PUBLIC_ACCEPTED_PENDING
    assert SO.public_status("enqueued") == SO.PUBLIC_ACCEPTED_PENDING
    assert SO.public_status("consumed") == SO.PUBLIC_CONSUMED
    assert SO.public_status("started") == SO.PUBLIC_STARTED
    assert SO.public_status("unknown") == SO.PUBLIC_UNKNOWN


def test_journal_busy_is_a_typed_refusal():
    import ccx
    from ccx.constants import EXIT_REJECTED

    assert ccx.SteerJournalBusy is SO.SteerJournalBusy
    busy = SO.SteerJournalBusy("journal lock busy", short="abcd1234")
    assert isinstance(busy, ccx.CcxError)
    assert isinstance(busy, SO.SteerJournalError)
    assert busy.exit_code == EXIT_REJECTED
    assert busy.short == "abcd1234"
    assert str(busy) == "journal lock busy"


def test_identical_steers_need_distinct_native_events(short_root, tmp_path, monkeypatch):
    from ccx import constants
    from ccx.claude import delivery as cd
    from test_generation_store import A, add_worker

    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    add_worker(short_root, A, "claude")
    transcript = _transcript(tmp_path, [])
    st = transcript.stat()
    boundary = {"sessionId": "session", "transcript": str(transcript),
                "device": st.st_dev, "inode": st.st_ino, "offset": 0,
                "hostEpoch": "epoch-1", "matchText": "same text", "imageCount": 0,
                "targetTurnRef": "original"}
    for token in ("first", "second"):
        cd.prepare(A, token, "same text", mode="steer_only")
        cd.mark_owned(A, token, route="steer", target_turn_ref="original")
        cd.mark_attempt(A, token, boundary=boundary, expected_attempts=0)

    _append(transcript, [_enqueue("same text")])
    event, queued = cd.scan_placement(cd.read_receipt(A, "first"),
                                      str(transcript), "session", set())
    assert event is None and queued
    _append(transcript, [_user("same text", queued=True)])
    event, _ = cd.scan_placement(cd.read_receipt(A, "first"),
                                 str(transcript), "session", set())
    assert event["kind"] == "consumed"
    cd.mark_accepted(A, "first", placement="current_turn", turn_ref="original",
                     evidence_uuid=event["uuid"], evidence_offset=event["offset"],
                     evidence_boundary=event["boundary"])
    # Reconstruct the claim from the persisted first receipt, as on restart.
    claimed = cd.receipt_claims(cd.read_receipt(A, "first"))
    assert claimed
    event, _ = cd.scan_placement(cd.read_receipt(A, "second"),
                                 str(transcript), "session", claimed)
    assert event is None
    _append(transcript, [{**_user("same text"), "uuid": "second-native-row"}])
    event, _ = cd.scan_placement(cd.read_receipt(A, "second"),
                                 str(transcript), "session", claimed)
    assert event["kind"] == "started"


def test_failed_operation_cannot_be_reopened_by_late_evidence(
    short_root, tmp_path, monkeypatch,
):
    from ccx import constants
    from ccx.claude import delivery as cd
    from test_generation_store import A, add_worker

    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    add_worker(short_root, A, "claude")
    transcript = _transcript(tmp_path, [])
    cd.prepare(A, "unconfirmed", "maybe delivered", mode="steer_only")
    cd.mark_owned(A, "unconfirmed", route="steer", target_turn_ref="original")
    cd.mark_attempt(A, "unconfirmed")
    result = cd.mark_failed(A, "unconfirmed", reason="deadline")
    _append(transcript, [_user("maybe delivered")])
    assert cd.mark_accepted(A, "unconfirmed", placement="new_turn",
                            turn_ref="late-ref") == result
    assert cd.public_receipt(result)["status"] == "rejected"
    assert cd.public_receipt(result)["may_have_run"]


def test_bare_dequeue_is_a_hint_and_newer_enqueue_remains_pending(tmp_path):
    from ccx.claude import delivery as cd

    path = _transcript(tmp_path, [])
    st = path.stat()
    fence = {"sessionId": "session", "transcript": str(path),
             "device": st.st_dev, "inode": st.st_ino, "offset": 0,
             "hostEpoch": "epoch-1", "matchText": "queued input",
             "imageCount": 0, "targetTurnRef": "original"}
    receipt = {"attemptFences": [fence]}
    def scan():
        return cd.scan_placement(receipt, str(path), "session", set())

    bare = {"type": "queue-operation", "operation": "dequeue"}
    _append(path, [bare, {**_enqueue("queued input"), "promptId": "ours"}])
    assert scan() == (None, True)
    # An explicit different native identity cannot retire our queue hint.
    _append(path, [{**bare, "promptId": "different"}])
    assert scan() == (None, True)
    _append(path, [bare])
    assert scan() == (None, False)
    _append(path, [_enqueue("queued input")])
    assert scan() == (None, True)
