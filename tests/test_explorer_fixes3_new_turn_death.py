"""Original receipt scan and attempt identity across host lifetimes."""
from __future__ import annotations

import json
from test_generation_store import A
from test_notify_claude import owners  # noqa: F401


def test_simple_receipt_scans_original_boundary_before_remaining_attempt(owners, tmp_path):
    import os
    from ccx.claude import delivery as delivery
    path = tmp_path / "simple.jsonl"
    path.write_text(json.dumps({"type": "user", "message": {"content": "old"}}) + "\n")
    token = "simple-restart"
    prompt = "original message"
    delivery.prepare(A, token, prompt, mode="auto")
    delivery.mark_owned(A, token, route="new_turn")
    st = path.stat()
    boundary = {"sessionId": "session", "transcript": str(path),
                "device": st.st_dev, "inode": st.st_ino, "offset": st.st_size,
                "hostEpoch": "before-crash", "matchText": prompt, "imageCount": 0}
    delivery.mark_attempt(A, token, boundary=boundary, expected_attempts=0)
    # Restart after charging but before physical placement: no false proof.
    receipt = delivery.read_receipt(A, token)
    assert delivery.scan_placement(receipt, str(path), "session", set()) == (None, False)
    with path.open("a") as out:
        out.write(json.dumps({"type": "user", "uuid": "placed",
                              "message": {"content": prompt}}) + "\n")
    event, queued = delivery.scan_placement(receipt, str(path), "session", set())
    assert event["uuid"] == "placed" and not queued
    assert receipt["attempts"] == 1  # scan never consumes the retry budget
    claim = delivery.evidence_keys(event["boundary"], event)
    assert delivery.scan_placement(receipt, str(path), "session", claim) == (None, False)
    assert delivery.scan_placement(receipt, str(path), "another-session", set()) == (None, False)
    replacement = tmp_path / "different.jsonl"
    replacement.write_bytes(path.read_bytes())
    os.replace(replacement, path)
    assert delivery.scan_placement(receipt, str(path), "session", set()) == (None, False)


def test_retry_row_binds_to_latest_eligible_attempt_but_first_row_wins(owners, tmp_path):
    from ccx.claude import delivery as delivery
    path = tmp_path / "simple.jsonl"
    path.write_text("")
    token, prompt = "retry-epoch", "same original message"
    delivery.prepare(A, token, prompt, mode="auto")
    delivery.mark_owned(A, token, route="new_turn")
    st = path.stat()
    boundary = {"sessionId": "session", "transcript": str(path),
                "device": st.st_dev, "inode": st.st_ino, "offset": 0,
                "hostEpoch": "before-crash", "matchText": prompt, "imageCount": 0}
    delivery.mark_attempt(A, token, boundary=boundary, expected_attempts=0)
    with path.open("a") as out:
        out.write(json.dumps({"type": "user", "uuid": "earlier",
                              "message": {"content": prompt}}) + "\n")
    second = {**boundary, "hostEpoch": "replacement", "offset": path.stat().st_size}
    delivery.mark_attempt(A, token, boundary=second, expected_attempts=1)
    with path.open("a") as out:
        out.write(json.dumps({"type": "user", "uuid": "later",
                              "message": {"content": prompt}}) + "\n")
    receipt = delivery.read_receipt(A, token)
    event, _ = delivery.scan_placement(receipt, str(path), "session", set())
    assert event["uuid"] == "earlier" and event["boundary"]["hostEpoch"] == "before-crash"
    claimed = delivery.evidence_keys(event["boundary"], event)
    event, _ = delivery.scan_placement(receipt, str(path), "session", claimed)
    assert event["uuid"] == "later" and event["boundary"]["hostEpoch"] == "replacement"
