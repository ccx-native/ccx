"""Exercise actual host closures with a deterministic, fixture-only PTY."""
from __future__ import annotations

import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccx.claude.host import pty as P
from ccx.claude.host import session as H


class FakePTY:
    def __init__(self, monkeypatch, *, convert=True):
        self.now = 100.0
        self.convert = convert
        self.writes = []
        self.pending = []
        self.count = 7
        self.output = bytearray(b'old [Image #7]')
        self.state = {'pty_buf': self.output, 'current': H.S.IDLE,
                      'last_pty_read': self.now, 'active_turn_ref': None,
                      'gate_release': {'pending': {}, 'collected_at': 0.0}}
        self.clock = SimpleNamespace(monotonic=lambda: self.now, time=lambda: self.now,
                                     sleep=self.advance)
        monkeypatch.setattr(P, 'time', self.clock)
        monkeypatch.setattr(P.select, 'select', self.select)

    def advance(self, seconds):
        self.now += seconds

    def select(self, readers, writers, errors, timeout):
        if self.pending and self.pending[0][0] <= self.now + timeout:
            self.now = max(self.now, self.pending[0][0])
            return readers, [], []
        self.advance(timeout)
        return [], [], []

    def read(self):
        _, data = self.pending.pop(0)
        self.output.extend(data)
        self.state['last_pty_read'] = self.now
        return True

    def write(self, data):
        self.writes.append((self.now, data))
        if data.startswith(b'\x1b[200~/'):
            self.pending.append((self.now + .1, b'Pasting... old [Image #7]'))
            if self.convert:
                self.count += 1
                self.pending.extend([
                    (self.now + 1, b'\x1b[32m[Image #'),
                    (self.now + 2, str(self.count).encode() + b']\x1b[0m'),
                ])
        return True


def make_slot(text="", *, route="new_turn", attempts=0):
    return {"text": text, "delivery_id": "fixture-delivery",
            "phase": "await_evidence" if attempts else (
                "steer_boundary" if route == "steer" else "new_turn"),
            "route": route, "target_turn_ref": "target" if route == "steer" else None,
            "literal_text": False, "cap": None, "attempts": attempts,
            "maybe_written": bool(attempts), "deadline_at_ms": 1_300_000}


def host_env(fake, *, native_reconcile=False):
    """Load real host closures with a deterministic clock and receipt writer."""
    tree = ast.parse(Path(H.__file__).read_text())
    runner = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_host")
    names = {"stage_paste", "write_paste", "semantic_stage", "semantic_fail",
             "semantic_delivery_pump", "semantic_user_prompt", "semantic_target_completed",
             "semantic_foreign_turn_start", "semantic_cancel_pending", "reclaim_missed_turn",
             "handle_client_msg", "current_semantic_slot", "gate_release_settling"}
    if native_reconcile:
        names.update({"reconcile_semantic_delivery", "semantic_new_turn_ref"})
    bodies = [n for n in runner.body if isinstance(n, ast.FunctionDef) and n.name in names]
    assert len(bodies) == len(names)
    events, failures, charges = [], [], []
    slot = make_slot()
    fake.state.update(semantic_delivery=slot, semantic_queue=[], turn_prompt_ids=[])
    def charge(_worker, _token, *, expected_attempts, boundary, **_kw):
        charges.append(boundary)
        return {"state": "owned", "attempts": expected_attempts + 1}
    def fail(_worker, _token, *, reason, code, **_kw):
        active = fake.state["semantic_delivery"]
        result = {"state": "failed", "attempts": active["attempts"],
                  "rejectionMessage": reason, "rejectionCode": code,
                  "maybeWritten": bool(active["attempts"])}
        failures.append(result)
        return result
    env = dict(vars(H))
    env.update(state=fake.state, master_fd=42, time=fake.clock, short="fixture-worker",
               session_id="native-session", event_epoch="host-epoch",
               write_pty=fake.write, read_pty_output=fake.read, pty_rows=lambda: 40,
               broadcast=events.append, mark_semantic_attempt=charge,
               mark_semantic_failed=fail, reconcile_semantic_delivery=lambda: None,
               write_unstick=lambda: fake.write(P.unstick_bytes()),
               write_clear_input=lambda: fake.write(P.clear_input_bytes()),
               write_enter=lambda: fake.write(b"\r"),
               ensure_turn_instance=lambda *a, **k: "fixture-turn",
               first_paste_at=lambda now: now,
               set_state=lambda value: fake.state.update(current=value),
               rec={"transcript": "/fixture/transcript.jsonl"})
    exec(compile(ast.Module(body=bodies, type_ignores=[]), "<real host delivery pump>", "exec"), env)
    return env, slot, events, failures, charges


def tick(env, fake, seconds=.5, count=1):
    for _ in range(count):
        env["semantic_delivery_pump"]()
        fake.advance(seconds)


def until(env, fake, predicate, *, limit=100):
    for _ in range(limit):
        if predicate():
            return
        tick(env, fake)
    pytest.fail("fixture delivery did not progress")


@pytest.fixture
def images(tmp_path):
    files = [tmp_path / "one.PNG", tmp_path / "two.jpg"]
    for path in files:
        path.write_bytes(b"fixture image")
    return [str(path) for path in files]


@pytest.mark.parametrize("route", ["new_turn", "steer"])
@pytest.mark.parametrize("with_text", [True, False])
def test_images_finish_before_text_and_enter(monkeypatch, images, route, with_text):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, charges = host_env(fake)
    rest = "look at /fixture/inline.png" if with_text else ""
    slot.update(make_slot("\n".join(images + ([rest] if rest else [])), route=route))
    if route == "steer":
        fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    until(env, fake, lambda: slot["phase"] == "staged")
    assert len(charges) == 1 and charges[0]["imageCount"] == 2
    assert charges[0]["matchText"].strip() == rest
    data = [x for _, x in fake.writes]
    if route == "new_turn":
        assert data[:2] == [P.unstick_bytes(), P.clear_input_bytes()]
        data = data[2:]
    assert data[:2] == [P.paste_bytes(images[0]), P.paste_bytes(images[1])]
    assert all(x != b"\r" for x in data)
    tick(env, fake)
    assert fake.writes[-1][1] == b"\r"
    assert fake.writes[-1][0] >= 104.01
    assert b"".join(data[2:]) == b"".join(P.paste_bytes(c) for c in P.paste_chunks(rest, 2))
    assert P.image_placeholders(fake.output) == {7, 8, 9}


def test_single_bare_image_still_waits(monkeypatch, images):
    fake = FakePTY(monkeypatch)
    env, *_ = host_env(fake)
    assert env["write_paste"]("  " + images[0] + "  ")
    assert fake.writes == [(100, P.paste_bytes(images[0])), (102.01, b"\r")]


@pytest.mark.parametrize("route", ["new_turn", "steer"])
def test_failed_image_conversion_spends_attempt_but_never_enters(monkeypatch, images, route):
    fake = FakePTY(monkeypatch, convert=False)
    env, slot, events, failures, charges = host_env(fake)
    slot.update(make_slot(images[0], route=route))
    if route == "steer":
        fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    until(env, fake, lambda: slot["attempts"] == 1)
    assert slot["phase"] == "await_evidence"
    assert all(data != b"\r" for _, data in fake.writes)
    assert any(images[0] in event.get("reason", "") for event in events)
    if route == "steer":
        tick(env, fake, seconds=100)
        assert len(charges) == 1
        env["semantic_target_completed"]("target")
        fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    until(env, fake, lambda: slot["attempts"] == 2, limit=100)
    until(env, fake, lambda: failures, limit=100)
    assert len(charges) == 2
    assert failures[0]["maybeWritten"] and fake.state["semantic_delivery"] is None
    assert all(data != b"\r" for _, data in fake.writes)


@pytest.mark.parametrize("with_text", [False, True])
@pytest.mark.parametrize("route", ["new_turn", "steer"])
def test_submit_hook_with_image_placeholder_is_only_a_wakeup(monkeypatch, route, with_text):
    fake = FakePTY(monkeypatch)
    env, slot, events, failures, charges = host_env(fake)
    slot.update(make_slot("/fixture/image.png" + ("\nReview" if with_text else ""),
                          route=route, attempts=1))
    if route == "steer":
        fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    assert env["semantic_user_prompt"]("[Image #9]" + ("Review" if with_text else ""))
    assert slot["hook_at"] == fake.now
    assert fake.state["semantic_delivery"] is slot
    assert not events and not failures and not charges and not fake.writes


def test_placeholder_detection_strips_ansi_and_requires_number_change(monkeypatch):
    fake = FakePTY(monkeypatch, convert=False)
    fake.output[:] = b"[Image #7]"
    assert not P.paste_image(42, "/fixture/a.png", write=fake.write, on_read=fake.read,
                             output=lambda: fake.output, timeout_s=.3)
    assert P.image_placeholders(b"\x1b[32m[Image #\x1b[0m12] [Image #2]") == {12, 2}


def test_placeholder_detection_survives_cell_diff_cursor_moves():
    raw = (b"\x1b[0m\x1b8\x1b(B\x0f\x1b[?2004h\x1b[?25l\x1b[2D\x1b[5B\r"
           b"\x1b[2C\x1b[5A[Image\x1b[10G#3]\r\x1b[47C\x1b[4B\x1b[K\r\r\n")
    assert P.image_placeholders(raw) == {3}


@pytest.mark.parametrize("route", ["new_turn", "steer", "held-fallback"])
@pytest.mark.parametrize("text_kind", ["image-only", "paths", "indented", "code-block", "spaces", "blank-lines"])
def test_literal_semantic_pastes_preserve_all_text(monkeypatch, images, tmp_path, route, text_kind):
    from test_image_paste_split import claude_checks_image
    fake = FakePTY(monkeypatch)
    env, slot, _, _, charges = host_env(fake)
    spaced = tmp_path / "path with spaces.webp"
    spaced.write_bytes(b"fixture image")
    prompts = {"image-only": images[0], "paths": "\n".join(images),
               "indented": f"  {images[0]}  \n\t{images[1]}\n",
               "code-block": f"```\n{images[0]}\n{images[1]}\n```\n",
               "spaces": str(spaced), "blank-lines": f"\n\n{images[0]}\r\n\r\n{images[1]}\r\n\r\n"}
    text = prompts[text_kind]
    rebuilt = H._semantic_slot_from_receipt({
        "deliveryId": slot["delivery_id"], "promptText": text, "literalText": True,
        "requestedMode": "auto", "route": "new_turn" if route == "new_turn" else "steer",
        "targetTurnRef": None if route == "new_turn" else "target",
        "deadlineAtMs": 1_300_000,
    }, recovering=route == "held-fallback")
    slot.update(rebuilt)
    assert slot["literal_text"] is True
    env["split_prompt_images"] = lambda _: pytest.fail("literal paste extracted images")
    env["paste_image"] = lambda *a, **k: pytest.fail("literal paste attached an image")
    if route == "steer":
        fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    until(env, fake, lambda: slot["phase"] == "staged")
    assert charges[0]["matchText"] == text and charges[0]["imageCount"] == 0
    data = [x for _, x in fake.writes]
    if route != "steer":
        assert data[:2] == [P.unstick_bytes(), P.clear_input_bytes()]
        data = data[2:]
    payload = b"".join(data)
    chunks = P.paste_chunks(text, P.inline_paste_newline_cap(40))
    assert "".join(chunks) == text
    assert payload == b"".join(P.paste_bytes(chunk) for chunk in chunks)
    assert all(not claude_checks_image(chunk) for chunk in chunks)


def test_default_rebuilt_slot_has_no_literal_interpretation():
    slot = H._semantic_slot_from_receipt({
        "deliveryId": "fixture-default-slot", "promptText": "/fixture/image.png",
        "requestedMode": "auto", "route": "steer",
    })
    assert slot["literal_text"] is False


@pytest.mark.parametrize("gate", ["settling_turn_ref", "stop_held_turn_ref", "pending_permission",
                                  "observed_input", "permission_queue", "compacting",
                                  "compact_clear", "cancel_clear", "interrupt_observation"])
def test_busy_steer_rechecks_gate_between_stage_and_enter(monkeypatch, gate):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot.update(make_slot("held steer", route="steer"))
    fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    value = {"turn_ref": "target", "passive": False, "interrupt_at": 1} if gate == "interrupt_observation" else (
        "target" if gate.endswith("_turn_ref") else True)
    fake.state[gate] = value
    tick(env, fake)
    assert not charges and not fake.writes
    fake.state.pop(gate)
    until(env, fake, lambda: slot["phase"] == "staged")
    assert len(charges) == 1
    fake.state[gate] = value
    tick(env, fake, count=2)
    assert all(data != b"\r" for _, data in fake.writes)
    assert len(charges) == 1 and slot["phase"] == "await_evidence"
    assert not failures


@pytest.mark.parametrize("source", ["foreign", "matching", "missed"])
def test_unwritten_steer_survives_foreign_start_and_runs_after_idle(monkeypatch, source):
    fake = FakePTY(monkeypatch)
    env, slot, events, failures, charges = host_env(fake)
    slot.update(make_slot("steer text", route="steer"))
    env["semantic_target_completed"]("target")
    if source == "missed":
        fake.state["turns"] = 1
        env["reclaim_missed_turn"]()
        assert fake.state["current"] == H.S.BUSY
    else:
        assert not env["semantic_user_prompt"]("steer text" if source == "matching" else "foreign text")
        fake.state.update(current=H.S.BUSY, active_turn_ref="foreign")
    assert slot["phase"] == "new_turn_fallback" and slot["target_settled"]
    tick(env, fake)
    assert not charges and not fake.writes
    fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    until(env, fake, lambda: slot["phase"] == "staged")
    tick(env, fake)
    assert fake.writes[-1][1] == b"\r" and not failures


def test_unwritten_strict_send_still_preempted(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot["text"] = "strict text"
    assert not env["semantic_user_prompt"]("foreign text")
    assert failures[0]["rejectionCode"] == "preempted"
    assert not charges and not fake.writes


def test_post_tool_use_ack_does_not_write_or_wait(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, _ = host_env(fake)
    slot.update(make_slot("held steer", route="steer"))
    fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    hooks, replies = [], []
    env.update(store=SimpleNamespace(revalidate=lambda: None),
               on_hook_event=lambda event, data: hooks.append((event, data)))
    sock = SimpleNamespace(sendall=lambda payload: replies.append(json.loads(payload)))
    data = {"transcript_path": "/fixture/transcript.jsonl"}
    env["handle_client_msg"](sock, {"op": "hook-event", "event": "PostToolUse", "data": data})
    assert hooks == [("PostToolUse", data)]
    assert replies == [{"ok": True, "delivered": False}]
    assert not fake.writes and not events and fake.now == 100


@pytest.mark.parametrize("attempts", [0, 1])
@pytest.mark.parametrize("failed_step", ["unstick", "clear_input"])
def test_failed_checked_clear_releases_and_next_input_clears_again(monkeypatch, attempts, failed_step):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot.update(make_slot("old", attempts=attempts))
    name = "write_" + failed_step
    original = env[name]
    env[name] = lambda: False
    until(env, fake, lambda: failures)
    assert failures[0]["maybeWritten"] == bool(attempts)
    assert not charges and fake.state["semantic_delivery"] is None
    env[name] = original
    nxt = make_slot("next")
    fake.state["semantic_delivery"] = nxt
    start = len(fake.writes)
    until(env, fake, lambda: nxt["phase"] == "staged")
    tick(env, fake)
    assert [data for _, data in fake.writes[start:]][:2] == [P.unstick_bytes(), P.clear_input_bytes()]
    assert len(charges) == 1 and fake.writes[-1][1] == b"\r"


@pytest.mark.parametrize("gate", ["pending_permission", "observed_input", "permission_queue",
                                  "compacting", "active_turn_ref", "compact_clear", "cancel_clear"])
def test_idle_cleanup_rechecks_input_owner_after_reconcile(monkeypatch, gate):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    tick(env, fake)
    assert "clear_unstuck_at" in slot
    env["reconcile_semantic_delivery"] = lambda: fake.state.update({gate: True})
    tick(env, fake)
    assert "clear_unstuck_at" not in slot and "clear_at" not in slot
    assert [data for _, data in fake.writes] == [P.unstick_bytes()]
    assert not failures and not charges


def test_two_missed_enters_are_bounded_and_late_evidence_wins_before_retry(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot["text"] = "ignored twice"
    until(env, fake, lambda: slot["phase"] == "staged")
    tick(env, fake)
    assert slot["attempts"] == 1
    until(env, fake, lambda: slot["phase"] == "staged")
    tick(env, fake)
    assert slot["attempts"] == 2
    until(env, fake, lambda: failures)
    assert len(charges) == 2 and fake.state["semantic_delivery"] is None
    assert sum(data == b"\r" for _, data in fake.writes) == 2

    nxt = make_slot("late row", attempts=1)
    fake.state["semantic_delivery"] = nxt
    until(env, fake, lambda: "clear_at" in nxt)
    env["reconcile_semantic_delivery"] = lambda: fake.state.update(semantic_delivery=None)
    tick(env, fake)
    assert len(charges) == 2  # evidence after the clear but before retry wins


def test_busy_queued_and_gated_delivery_never_resends_and_deadline_releases(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot.update(make_slot("queued", route="steer", attempts=1), native_queued=True)
    fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    tick(env, fake, seconds=50, count=5)
    assert not charges and not fake.writes
    env["semantic_target_completed"]("target")
    fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    tick(env, fake, seconds=50, count=5)
    assert not charges and not fake.writes
    slot["deadline_at_ms"] = int(fake.now * 1000)
    tick(env, fake)
    assert failures[0]["maybeWritten"] and fake.state["semantic_delivery"] is None
    assert not fake.writes


@pytest.mark.parametrize("delayed_consumed", [False, True])
def test_bare_dequeue_allows_retry_only_after_target_stop_and_safe_idle(
        monkeypatch, tmp_path, delayed_consumed):
    """Run the actual reconcile + pump against native-shaped JSONL rows.

    Dequeue alone is not delivery proof. The old target must settle, gates
    must clear, and eligible idle time must pass. A consumed row appearing
    even after the checked clear still wins over the remaining paste.
    """
    fake = FakePTY(monkeypatch)
    env, slot, events, failures, charges = host_env(fake, native_reconcile=True)
    text = "the original queued message"
    slot.update(make_slot(text, route="steer", attempts=1))
    fake.state.update(current=H.S.BUSY, active_turn_ref="target", turns=1)
    path = tmp_path / "session.jsonl"
    path.touch()
    st = path.stat()
    receipt = {"state": "owned", "route": "steer", "attempts": 1,
               "attemptFences": [{"sessionId": "native-session",
                                  "transcript": str(path),
                                  "device": st.st_dev, "inode": st.st_ino,
                                  "offset": 0, "hostEpoch": "host-epoch",
                                  "targetTurnRef": "target",
                                  "matchText": text, "imageCount": 0}]}
    accepted = []
    def append(row):
        with path.open("a") as out:
            out.write(json.dumps(row) + "\n")

    def accept(_worker, _token, **kwargs):
        accepted.append(kwargs)
        return {**receipt, "state": "accepted", "evidence": kwargs["evidence"]}

    charge = env["mark_semantic_attempt"]
    def persist_attempt(*args, **kwargs):
        result = charge(*args, **kwargs)
        receipt["attemptFences"].append(kwargs["boundary"])
        receipt["attempts"] = result["attempts"]
        return result

    env.update(rec={"transcript": str(path)}, semantic_claimed=set(),
               read_semantic_receipt=lambda *_: receipt,
               mark_semantic_accepted=accept,
               mark_semantic_attempt=persist_attempt)
    append({"type": "queue-operation", "operation": "enqueue", "content": text})
    tick(env, fake)
    assert slot["native_queued"]
    append({"type": "queue-operation", "operation": "dequeue"})
    tick(env, fake, seconds=H.SEND_FIRST_ACK_S + 1, count=2)
    assert not slot["native_queued"]
    assert not fake.writes and not accepted and not charges

    # An idle-looking state alone is not a confirmed target end.
    fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    tick(env, fake, seconds=H.SEND_FIRST_ACK_S + 1, count=2)
    assert not fake.writes and not charges
    # This is the lifecycle transition the real Stop/finalizer calls.
    env["semantic_target_completed"]("target")
    fake.state["pending_permission"] = {"id": "gate"}
    tick(env, fake, seconds=H.SEND_FIRST_ACK_S + 1, count=2)
    assert not fake.writes and "idle_since" not in slot
    fake.state.pop("pending_permission")

    idle_since = fake.now
    tick(env, fake, seconds=H.SEND_FIRST_ACK_S - 1)
    tick(env, fake, seconds=.5)
    assert not fake.writes and not accepted and not charges
    until(env, fake, lambda: "clear_at" in slot)
    assert fake.writes[0][0] >= idle_since + H.SEND_FIRST_ACK_S
    assert [data for _, data in fake.writes] == [P.unstick_bytes(), P.clear_input_bytes()]
    if delayed_consumed:
        append({"type": "attachment", "uuid": "late-consumed",
                "attachment": {"type": "queued_command", "prompt": text}})
        tick(env, fake)
        assert len(accepted) == 1
        assert accepted[0]["placement"] == "current_turn"
        assert accepted[0]["turn_ref"] == "target"
        assert accepted[0]["evidence_uuid"] == "late-consumed"
        assert fake.state["semantic_delivery"] is None
        assert not charges and len(fake.writes) == 2
    else:
        until(env, fake, lambda: slot["phase"] == "staged")
        tick(env, fake)
        assert len(charges) == 1 and slot["attempts"] == 2
        assert charges[0]["targetTurnRef"] is None
        assert fake.writes[-1][1] == b"\r"
        assert not accepted
    assert not failures
    assert not [event for event in events if event["type"] == "semantic_receipt_error"]


@pytest.mark.parametrize("historical, wrong_stop", [(False, False), (True, False),
                                                    (False, True)])
def test_successor_row_after_target_idle_does_not_release_held_steer_early(
        monkeypatch, tmp_path, historical, wrong_stop):
    """Stop released its no-ref hold before the queued successor's user row.

    The first steer was pasted while its target was BUSY. A new exact native
    successor row, with no UPS yet, must own the live turn even though IDLE's
    timestamp is newer than that paste. A historical completed turn, by
    contrast, must not be reopened merely to acknowledge its placement.
    """
    from ccx.claude import delivery_recovery

    fake = FakePTY(monkeypatch)
    env, first, events, failures, charges = host_env(fake, native_reconcile=True)
    first.update(make_slot("first queued steer", route="steer", attempts=1))
    first["delivery_id"] = "first"
    held = make_slot("second held steer", route="steer")
    held["delivery_id"] = "held"
    fake.state.update(current=H.S.BUSY, active_turn_ref="target", turns=1,
                      semantic_queue=[held])
    transcript = tmp_path / "session.jsonl"
    transcript.touch()
    st = transcript.stat()
    boundary = {"sessionId": "native-session", "transcript": str(transcript),
                "device": st.st_dev, "inode": st.st_ino, "offset": 0,
                "hostEpoch": "host-epoch", "atMs": int(fake.now * 1000),
                "targetTurnRef": "target", "matchText": first["text"],
                "imageCount": 0}
    receipts = {
        "first": {"state": "owned", "route": "steer", "attempts": 1,
                  "attemptFences": [boundary]},
        "held": {"state": "owned", "route": "steer", "attempts": 0},
    }

    def append(row):
        with transcript.open("a") as out:
            out.write(json.dumps(row) + "\n")

    starts = []
    def ensure_start(source, *, delivery_id, report_start_offset):
        starts.append((source, delivery_id, report_start_offset))
        fake.state.update(active_turn_ref="successor",
                          active_turn_delivery_id=delivery_id,
                          context_turn_start=("successor", report_start_offset),
                          successor_pending=None)
        return "successor"

    accepted = []
    def accept(_worker, token, **kwargs):
        accepted.append((token, kwargs))
        receipts[token].update(state="accepted", evidence=kwargs["evidence"])
        return receipts[token]

    # The real recorded-turn lookup uses the original sidecar's source
    # boundary. The original target is not a valid new-turn attribution,
    # even when its recorded offset coincides with the steer fence.
    sidecar = tmp_path / "events.ndjson"
    sidecar.write_text(json.dumps({"type": "turn_start", "epoch": "host-epoch",
                                  "turn_ref": "target", "report_start_offset": 0}) + "\n")
    monkeypatch.setattr(delivery_recovery, "events_ndjson_path", lambda _: sidecar)
    env.update(rec={"transcript": str(transcript)}, semantic_claimed=set(),
               read_semantic_receipt=lambda _, token: receipts[token],
               mark_semantic_accepted=accept,
               ensure_turn_instance=ensure_start)

    append({"type": "queue-operation", "operation": "enqueue", "content": first["text"]})
    tick(env, fake)
    assert first["native_queued"] and not fake.writes
    append({"type": "queue-operation", "operation": "dequeue"})
    env["semantic_target_completed"]("target")
    # Match the observed race: native inactivity released successor_pending
    # and published IDLE just before the transcript scan saw its user row.
    fake.advance(8)
    fake.state.update(current=H.S.IDLE, active_turn_ref=None, successor_pending=None,
                      since=fake.now, context_turn_start=None)
    row_offset = transcript.stat().st_size
    if historical:
        with sidecar.open("a") as out:
            out.write(json.dumps({"type": "turn_start", "epoch": "host-epoch",
                                  "turn_ref": "completed-successor", "delivery_id": "first",
                                  "report_start_offset": row_offset}) + "\n")
            out.write(json.dumps({"type": "turn_complete", "epoch": "host-epoch",
                                  "turn_ref": "completed-successor"}) + "\n")
    if wrong_stop:
        first["stop_proof"] = (
            {"type": "turn_complete", "turn_ref": "unrelated-stop", "turn": 2},
            {"session_id": "native-session", "prompt_id": "other-prompt",
             "last_assistant_message": "Do not borrow this reply"},
        )
    append({"type": "user", "uuid": "successor-row", "promptSource": "queued",
            "promptId": "successor-prompt", "message": {"content": first["text"]}})
    tick(env, fake)
    if wrong_stop:
        assert "stop_proof" not in first
    assert len(accepted) == 1 and accepted[0][0] == "first"
    assert accepted[0][1]["placement"] == "new_turn"
    assert fake.state["semantic_delivery"] is held
    assert held["attempts"] == 0
    assert not failures
    if historical:
        assert accepted[0][1]["turn_ref"] == "completed-successor"
        assert not starts and fake.state["active_turn_ref"] is None
        return

    assert accepted[0][1]["turn_ref"] == "successor"
    assert starts == [("semantic-transcript-user", "first", row_offset)]
    assert fake.state["active_turn_ref"] == "successor"
    assert fake.state["current"] == H.S.BUSY
    # Automatic compaction is part of the successor, not permission to clear
    # or paste another prompt. Its summary is not a genuine user row.
    append({"type": "system", "subtype": "compact_boundary"})
    append({"type": "user", "isCompactSummary": True,
            "message": {"content": first["text"] + held["text"]}})
    tick(env, fake, seconds=5, count=3)
    assert not fake.writes and not charges and held["attempts"] == 0

    # Once the successor actually settles, the usual checked clear and
    # staged Enter can safely proceed. Do not spend a duplicate attempt.
    env["semantic_target_completed"]("successor")
    fake.state.update(current=H.S.IDLE, active_turn_ref=None, since=fake.now)
    until(env, fake, lambda: held["phase"] == "staged")
    tick(env, fake)
    assert len(charges) == 1 and held["attempts"] == 1
    assert [data for _, data in fake.writes][:2] == [P.unstick_bytes(), P.clear_input_bytes()]
    assert fake.writes[-1][1] == b"\r"
    assert not [event for event in events if event["type"] == "semantic_receipt_error"]



def claude_pastes(data: bytes) -> list[str | None]:
    """What Claude 2.1.334 inserts for each paste in ``data``; None for a paste
    it treats as empty, which on WSL and macOS attaches the clipboard image.
    Every closing marker ends a paste, even one that was never opened, and a
    paste whose raw text ends in a focus report ("[I", "[O") loses it."""
    pastes, buf, inside = [], "", False
    for part in data.decode().split("\x1b[20"):
        if part.startswith("0~"):
            inside, buf, part = True, "", part[2:]
        elif part.startswith("1~"):
            empty = buf in ("", "[I", "[O")
            pastes.append(None if empty else buf[:-2] if buf.endswith(("[I", "[O")) else buf)
            inside, buf, part = False, "", part[2:]
        if inside:
            buf += part
    return pastes


TRICKY = "x" * (P.PASTE_INLINE_MAX_UNITS - 1) + "[Item]\nline two\nthree [O"


@pytest.mark.parametrize("attempts", [0, 1])
def test_claude_inserts_exactly_the_message_after_the_idle_clear(monkeypatch, attempts):
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    slot.update(make_slot(TRICKY, attempts=attempts))
    if attempts:
        slot["idle_since"] = fake.now - H.SEND_FIRST_ACK_S
    until(env, fake, lambda: slot["phase"] == "staged")
    tick(env, fake)
    assert not failures and len(charges) == 1
    pastes = claude_pastes(b"".join(data for _, data in fake.writes))
    assert None not in pastes, pastes
    assert pastes[0] == " " and "".join(pastes[1:]) == TRICKY  # Ctrl-C clears the " "


@pytest.mark.parametrize("rows", [40, 5])  # 5 rows: one paste, no inline line breaks
@pytest.mark.parametrize("text", [TRICKY, "[I", "[O", "a[I", "[[I", "see [O]"],
                         ids=["long", "I", "O", "aI", "bI", "mid"])
def test_no_paste_ends_in_a_focus_report(text, rows):
    payload, _, count = P.prompt_paste(text, rows)
    pastes = claude_pastes(payload)
    assert len(pastes) == count and None not in pastes
    assert "".join(pastes) == text


def test_no_paste_until_a_decided_dialog_is_collected_and_closed(monkeypatch):
    """Claude's question/permission dialog stays open until the hook relay
    collects ccx's decision; a paste and Enter before that answer the dialog."""
    fake = FakePTY(monkeypatch)
    env, slot, _, failures, charges = host_env(fake)
    release = fake.state["gate_release"]
    release["pending"]["gate"] = fake.now
    tick(env, fake, count=6)
    assert not fake.writes and "clear_unstuck_at" not in slot
    # The relay collected the decision: wait out Claude's close grace.
    release["pending"].clear()
    release["collected_at"] = fake.now
    tick(env, fake, seconds=.2, count=4)
    assert not fake.writes
    until(env, fake, lambda: "clear_unstuck_at" in slot)
    assert fake.writes[0][0] >= release["collected_at"] + H.GATE_CLOSE_GRACE_S
    assert not failures and not charges


def test_an_uncollected_decision_stops_holding_input_after_the_limit(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, _, _, _ = host_env(fake)
    fake.state["gate_release"]["pending"]["gate"] = fake.now
    tick(env, fake, seconds=1, count=int(H.GATE_DECISION_COLLECT_S) - 1)
    assert not fake.writes
    until(env, fake, lambda: "clear_unstuck_at" in slot)
    assert not fake.state["gate_release"]["pending"]
