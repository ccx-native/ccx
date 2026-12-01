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
                      'last_pty_read': self.now, 'active_turn_ref': None}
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


def host_env(fake):
    """Load real closures without spawning a host, engine, socket or worker."""
    tree = ast.parse(Path(H.__file__).read_text())
    runner = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_run_host')
    names = {'stage_paste', 'write_paste', 'stage_semantic_idle_paste',
             'semantic_paste_write_failed', 'semantic_idle_pump',
             'semantic_steer_pump', 'semantic_user_prompt', 'semantic_target_completed',
             'semantic_foreign_turn_start', 'reclaim_missed_turn', 'handle_client_msg'}
    bodies = [n for n in runner.body if isinstance(n, ast.FunctionDef) and n.name in names]
    assert len(bodies) == len(names)
    events, rejected, accepted = [], [], []
    slot = {'text': '', 'delivery_id': 'fixture-delivery', 'phase': 'new_turn',
            'writes': [], 'maybe_written': True}
    env = dict(vars(H))
    env.update(state=fake.state, master_fd=42, time=fake.clock, short='fixture-worker',
               write_pty=fake.write, read_pty_output=fake.read, pty_rows=lambda: 40,
               prepare_semantic_write=lambda _: True, broadcast=events.append,
               mark_semantic_evidence=lambda *a, **k: None,
               current_semantic_slot=lambda: slot,
               reconcile_semantic_delivery=lambda: None,
               input_surface_write_blocked=lambda _: False,
               semantic_reject_unwritten=lambda slot, **kw: rejected.append(kw),
               write_unstick=lambda: fake.write(P.unstick_bytes()),
               write_clear_input=lambda: fake.write(P.clear_input_bytes()),
               write_enter=lambda: fake.write(b'\r'),
               ensure_turn_instance=lambda *a, **k: 'fixture-turn',
               semantic_hot=lambda _: None,
               semantic_accept=lambda *a, **k: accepted.append(k),
               first_paste_at=lambda now: now,
               set_state=lambda value: fake.state.update(current=value),
               rec={'transcript': '/fixture/transcript.jsonl'})
    exec(compile(ast.Module(body=bodies, type_ignores=[]), '<real host image staging>', 'exec'), env)
    return env, slot, events, rejected, accepted


@pytest.fixture
def images(tmp_path):
    files = [tmp_path / 'one.PNG', tmp_path / 'two.jpg']
    for path in files:
        path.write_bytes(b'fixture image')
    return [str(path) for path in files]


@pytest.mark.parametrize('route', ['idle', 'boundary-write'])
@pytest.mark.parametrize('with_text', [True, False])
def test_images_finish_before_text_and_enter(monkeypatch, images, route, with_text):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, _ = host_env(fake)
    rest = 'look at /fixture/inline.png' if with_text else ''
    slot['text'] = '\n'.join(images + ([rest] if rest else []))
    if route == 'idle':
        assert env['stage_semantic_idle_paste'](slot, retry=False)
        assert slot['submit_due'] > fake.now
        assert all(data != b'\r' for _, data in fake.writes)
        fake.advance(.02)
        env['semantic_idle_pump']()
    else:
        assert env['write_paste'](slot['text'])
    assert fake.writes[0] == (100, P.paste_bytes(images[0]))
    assert fake.writes[1] == (102, P.paste_bytes(images[1]))
    assert fake.writes[-1][1] == b'\r'
    assert fake.writes[-1][0] >= 104.01
    text_writes = [data for _, data in fake.writes[2:-1]]
    expected = b''.join(P.paste_bytes(c) for c in P.paste_chunks(rest, 2))
    assert b''.join(text_writes) == expected
    assert P.image_placeholders(fake.output) == {7, 8, 9}


def test_single_bare_image_still_waits(monkeypatch, images):
    fake = FakePTY(monkeypatch)
    env, *_ = host_env(fake)
    assert env['write_paste']('  ' + images[0] + '  ')
    assert fake.writes == [(100, P.paste_bytes(images[0])), (102.01, b'\r')]


@pytest.mark.parametrize('route', ['idle', 'boundary'])
def test_timeout_uses_existing_clear_and_reject_path(monkeypatch, images, route):
    fake = FakePTY(monkeypatch, convert=False)
    env, slot, events, rejected, _ = host_env(fake)
    slot['text'] = images[0]
    if route == 'idle':
        assert not env['stage_semantic_idle_paste'](slot, retry=False)
    else:
        fake.state.update(current=H.S.BUSY, active_turn_ref='target')
        slot.update(phase='steer_boundary', route='steer', target_turn_ref='target', maybe_written=False)
        env['semantic_steer_pump']()
        assert images[0] in slot['write_failure_reason']
        env['semantic_target_completed']('target')
        assert slot['target_settled']
        fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    assert fake.now == 115
    assert slot['phase'] == 'paste_write_failed'
    assert len(fake.writes) == 1  # no Enter and no retry
    for _ in range(3):
        fake.advance(2)
        env['semantic_idle_pump']()
    assert [data for _, data in fake.writes] == [
        P.paste_bytes(images[0]), P.unstick_bytes(), P.clear_input_bytes()]
    assert len(rejected) == 1
    assert rejected[0]['code'] == 'pty-write-failed'
    assert images[0] in rejected[0]['message']
    assert 'cleared without submission' in rejected[0]['message']


@pytest.mark.parametrize('with_text', [False, True])
@pytest.mark.parametrize('phase', ['new_turn', 'steer_boundary'])
def test_ups_placeholder_prompt_is_attributed(monkeypatch, phase, with_text):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, accepted = host_env(fake)
    slot.update(phase=phase, text='/fixture/image.png' + ('\nReview' if with_text else ''))
    hook = {'prompt': '[Image #9]' + ('Review' if with_text else '')}
    assert env['semantic_user_prompt'](hook['prompt'])
    assert not events
    assert bool(accepted) == (phase == 'new_turn')


def test_placeholder_detection_strips_ansi_and_requires_number_change(monkeypatch):
    fake = FakePTY(monkeypatch, convert=False)
    fake.output[:] = b'[Image #7]'
    assert not P.paste_image(42, '/fixture/a.png', write=fake.write, on_read=fake.read,
                             output=lambda: fake.output, timeout_s=.3)
    assert P.image_placeholders(b'\x1b[32m[Image #\x1b[0m12] [Image #2]') == {12, 2}


def test_placeholder_detection_survives_cell_diff_cursor_moves():
    # Real Claude 2.1.323 output: the unchanged space cell is skipped with CHA.
    raw = (b"\x1b[0m\x1b8\x1b(B\x0f\x1b[?2004h\x1b[?25l\x1b[2D\x1b[5B\r"
           b"\x1b[2C\x1b[5A[Image\x1b[10G#3]\r\x1b[47C\x1b[4B\x1b[K\r\r\n")
    assert P.image_placeholders(raw) == {3}


@pytest.mark.parametrize('route', ['idle', 'boundary', 'held-fallback'])
@pytest.mark.parametrize('text_kind', ['image-only', 'paths', 'indented', 'code-block', 'spaces', 'blank-lines'])
def test_literal_semantic_pastes_preserve_all_text(monkeypatch, images, tmp_path, route, text_kind):
    from test_image_paste_split import claude_checks_image
    fake = FakePTY(monkeypatch)
    env, slot, _, _, _ = host_env(fake)
    spaced = tmp_path / 'path with spaces.webp'
    spaced.write_bytes(b'fixture image')
    prompts = {
        'image-only': images[0],
        'paths': '\n'.join(images),
        'indented': f'  {images[0]}  \n\t{images[1]}\n',
        'code-block': f'```\n{images[0]}\n{images[1]}\n```\n',
        'spaces': str(spaced),
        'blank-lines': f'\n\n{images[0]}\r\n\r\n{images[1]}\r\n\r\n',
    }
    text = prompts[text_kind]
    # Recover from the durable receipt, including when the hot journal has no
    # interpretation flag (or contains a conflicting transient value).
    rebuilt = H._semantic_slot_from_receipt({
        'deliveryId': slot['delivery_id'], 'promptText': text, 'literalText': True,
        'requestedMode': 'auto', 'route': 'new_turn' if route == 'idle' else 'steer',
        'targetTurnRef': None if route == 'idle' else 'target',
    }, {'literal_text': False})
    slot.update(rebuilt)
    assert slot['literal_text'] is True
    env['split_prompt_images'] = lambda _: pytest.fail('literal paste extracted images')
    env['paste_image'] = lambda *a, **k: pytest.fail('literal paste attached an image')
    if route == 'boundary':
        fake.state.update(current=H.S.BUSY, active_turn_ref='target')
        slot.update(phase='steer_boundary', maybe_written=False)
        # An interrupted target holds the same slot for a later input boundary.
        fake.state['interrupt_observation'] = {
            'turn_ref': 'target', 'passive': False, 'interrupt_at': 1,
        }
        env['semantic_steer_pump']()
        assert not fake.writes
        fake.state.pop('interrupt_observation')
        env['semantic_steer_pump']()
        assert slot['phase'] == 'await_evidence'
        assert fake.writes.pop()[1] == b'\r'
    else:
        if route == 'held-fallback':
            slot.update(phase='steer_boundary', maybe_written=False)
            env['semantic_target_completed']('target')
            assert slot['phase'] == 'new_turn_fallback' and slot['literal_text'] is True
            fake.state.update(current=H.S.IDLE, active_turn_ref=None)
        assert env['stage_semantic_idle_paste'](slot, retry=False)
    payload = b''.join(data for _, data in fake.writes)
    chunks = P.paste_chunks(text, P.inline_paste_newline_cap(40))
    assert ''.join(chunks) == text
    assert payload == b''.join(P.paste_bytes(chunk) for chunk in chunks)
    assert all(not claude_checks_image(chunk) for chunk in chunks)
    assert payload.replace(b'\x1b[200~', b'').replace(b'\x1b[201~', b'') == text.encode()


def test_default_rebuilt_slot_has_no_literal_interpretation():
    slot = H._semantic_slot_from_receipt({
        'deliveryId': 'fixture-default-slot', 'promptText': '/fixture/image.png',
        'requestedMode': 'auto', 'route': 'steer',
    }, {'literal_text': True})
    assert slot['literal_text'] is False


@pytest.mark.parametrize("guard", ["settling", "interrupt", "input_surface", "permission",
                                  "observed_input", "permission_queue", "compacting",
                                  "stop_held"])
def test_immediate_steer_pump_guards(monkeypatch, guard):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, _ = host_env(fake)
    slot.update(phase="steer_boundary", route="steer", target_turn_ref="target",
                maybe_written=False, text="held steer")
    fake.state.update(current=H.S.BUSY, active_turn_ref="target")
    if guard == "settling":
        fake.state["settling_turn_ref"] = "target"
    elif guard == "interrupt":
        fake.state["interrupt_observation"] = {"turn_ref": "target", "passive": False,
                                               "interrupt_at": 1}
    elif guard == "input_surface":
        env["input_surface_write_blocked"] = lambda _: True
    elif guard == "stop_held":
        fake.state["stop_held_turn_ref"] = "target"
    else:
        fake.state[{"permission": "pending_permission"}.get(guard, guard)] = True
    env["semantic_steer_pump"]()
    assert not fake.writes and not events
    assert slot["phase"] == "steer_boundary"
    for key in ("settling_turn_ref", "interrupt_observation", "pending_permission",
                "observed_input", "permission_queue", "compacting", "stop_held_turn_ref"):
        fake.state.pop(key, None)
    env["input_surface_write_blocked"] = lambda _: False
    env["semantic_steer_pump"]()
    assert slot["phase"] == "await_evidence" and len(slot["writes"]) == 1
    assert events[-1]["type"] == "semantic_paste_submitted" and events[-1]["route"] == "steer"
    writes = list(fake.writes)
    env["semantic_steer_pump"]()
    assert fake.writes == writes


@pytest.mark.parametrize("source", ["foreign", "matching", "missed"])
def test_unwritten_steer_survives_foreign_start_and_runs_after_idle(monkeypatch, source):
    fake = FakePTY(monkeypatch)
    env, slot, events, rejected, accepted = host_env(fake)
    slot.update(route="steer", phase="new_turn_fallback", target_turn_ref="old",
                maybe_written=False, text="steer text")
    if source == "missed":
        fake.state["turns"] = 1
        env["reclaim_missed_turn"]()
        assert fake.state["current"] == H.S.BUSY
        assert events[-1]["type"] == "turn_start_missed"
    else:
        assert not env["semantic_user_prompt"]("steer text" if source == "matching" else "foreign text")
        fake.state.update(current=H.S.BUSY, active_turn_ref="foreign")
    assert slot["phase"] == "new_turn_fallback" and slot["target_settled"]
    assert slot["target_turn_ref"] == "old" and not slot["maybe_written"]
    assert not rejected and not accepted
    env["semantic_idle_pump"]()
    assert not fake.writes
    fake.state.update(current=H.S.IDLE, active_turn_ref=None)
    env["semantic_idle_pump"]()
    fake.advance(1)
    env["semantic_idle_pump"]()
    assert fake.writes[-1][1] == b"\r"
    assert b"steer text" in b"".join(data for _, data in fake.writes)
    assert not rejected


def test_unwritten_strict_send_still_preempted(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, events, rejected, accepted = host_env(fake)
    slot.update(route="new_turn", phase="new_turn", maybe_written=False, text="strict text")
    assert not env["semantic_user_prompt"]("foreign text")
    assert rejected[0]["code"] == "preempted"
    assert not events and not accepted and not fake.writes


def test_post_tool_use_ack_does_not_write_or_wait(monkeypatch):
    fake = FakePTY(monkeypatch)
    env, slot, events, _, _ = host_env(fake)
    slot.update(route="steer", phase="steer_boundary", target_turn_ref="target",
                maybe_written=False, text="held steer")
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
    assert slot["phase"] == "steer_boundary"


@pytest.mark.parametrize("attempts", [1, 2])
@pytest.mark.parametrize("failed_step", ["unstick", "clear"])
def test_idle_retry_and_final_cleanup_require_both_writes(monkeypatch, attempts, failed_step):
    # Exercise the actual host pump, not just the PTY helper. Failed writes
    # can be partial; neither repaste nor rejection may follow them.
    fake = FakePTY(monkeypatch)
    env, slot, _, rejected, accepted = host_env(fake)
    env.update(semantic_exact_event=lambda _: None,
               reset_semantic_hot_for_retry=lambda *a, **k: None)
    retries = []
    env["stage_semantic_idle_paste"] = lambda slot, retry: retries.append(retry)
    slot.update(writes=[1.0] * attempts, paste_staged=False)
    fake.state["last_pty_read"] = 1.0
    prefix = "final_" if attempts == 2 else ""
    if failed_step == "clear":
        env["semantic_idle_pump"]()
        assert slot[prefix + "unstuck_at"] == fake.now
        fake.advance(2)
    original = env["write_" + ("clear_input" if failed_step == "clear" else "unstick")]
    name = "write_" + ("clear_input" if failed_step == "clear" else "unstick")
    env[name] = lambda: False
    for _ in range(3):
        env["semantic_idle_pump"]()
        fake.advance(2)
    assert prefix + "cleared_at" not in slot
    assert prefix + "unstuck_at" not in slot
    assert not retries and not rejected and not accepted

    # A later clean, settled sequence permits exactly the intended next step.
    env[name] = original
    env["semantic_idle_pump"]()
    assert prefix + "unstuck_at" in slot
    fake.advance(2)
    env["semantic_idle_pump"]()
    assert prefix + "cleared_at" in slot
    fake.advance(2)
    env["semantic_idle_pump"]()
    assert retries == ([True] if attempts == 1 else [])
    assert [r["code"] for r in rejected] == (["not_submitted"] if attempts == 2 else [])


@pytest.mark.parametrize("attempts", [1, 2])
@pytest.mark.parametrize("gate", ["pending_permission", "observed_input", "permission_queue",
                                  "compacting", "active_turn_ref", "compact_clear", "cancel_clear"])
def test_idle_cleanup_rechecks_input_owner_after_reconcile(monkeypatch, attempts, gate):
    fake = FakePTY(monkeypatch)
    env, slot, _, rejected, accepted = host_env(fake)
    env.update(semantic_exact_event=lambda _: None,
               input_surface_write_blocked=H.input_surface_write_blocked)
    slot.update(writes=[1.0] * attempts, paste_staged=False)
    fake.state["last_pty_read"] = 1.0
    prefix = "final_" if attempts == 2 else ""
    env["semantic_idle_pump"]()
    assert slot[prefix + "unstuck_at"] == fake.now
    fake.advance(2)
    env["reconcile_semantic_delivery"] = lambda: fake.state.update({gate: True})
    env["semantic_idle_pump"]()
    assert prefix + "unstuck_at" not in slot
    assert prefix + "cleared_at" not in slot
    assert [data for _, data in fake.writes] == [P.unstick_bytes()]
    assert not rejected and not accepted


@pytest.mark.parametrize("attempts", [1, 2])
def test_idle_cleanup_native_evidence_wins_before_retry_or_rejection(monkeypatch, attempts):
    fake = FakePTY(monkeypatch)
    env, slot, _, rejected, accepted = host_env(fake)
    env.update(semantic_exact_event=lambda _: None,
               semantic_new_turn_ref=lambda *a, **k: "placed-turn",
               reset_semantic_hot_for_retry=lambda *a, **k: pytest.fail("late evidence was ignored"))
    slot.update(writes=[1.0] * attempts, paste_staged=False)
    fake.state["last_pty_read"] = 1.0
    env["semantic_idle_pump"]()
    fake.advance(2)
    env["semantic_idle_pump"]()
    fake.advance(2)
    env["semantic_exact_event"] = lambda _: {"uuid": "placed", "offset": 42}
    env["semantic_idle_pump"]()
    assert len(accepted) == 1 and accepted[0]["turn_ref"] == "placed-turn"
    assert not rejected
    assert [data for _, data in fake.writes] == [P.unstick_bytes(), P.clear_input_bytes()]
