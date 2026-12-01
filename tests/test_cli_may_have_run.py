"""A delivery that may have run is uncertain (exit 6), never a refusal (exit 5)."""
from __future__ import annotations

from argparse import Namespace

import pytest

import ccx.ops.send as ops_send
from ccx import constants
from ccx.cli.commands import turns as commands_turns
from ccx.ops.creation_steps import prepare_worker
from ccx.store.root import require_ccx_active
from test_delivery_flow import _activate_fake_claude
from test_generation_store import A, short_root  # noqa: F401 - pytest fixture


def _failed(token: str, *, may_have_run: bool) -> dict:
    message = "no native placement after two attempts"
    if may_have_run:
        message += "; the message may have run"
    return {
        "delivery_id": token, "status": "rejected", "owned": False,
        "pending": False, "may_have_run": may_have_run, "maybe_written": may_have_run,
        "recommended_action": "none", "attempts": 2 if may_have_run else 0,
        "rejection_code": "delivery-failed" if may_have_run else "delivery-not-submitted",
        "rejection_message": message, "placement": None, "turn_ref": None,
    }


@pytest.fixture
def worker(short_root, monkeypatch, tmp_path):
    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    store = require_ccx_active(short_root)
    _activate_fake_claude(
        store, prepare_worker(store, engine="claude", cwd=str(tmp_path), worker_id=A))
    return "claude:" + A


def _fake_send(monkeypatch, *, may_have_run: bool):
    def send_turn(handle, text, *, delivery_id, **_kwargs):
        return {"worker": {"worker": handle}, "status": "rejected", "settled": False,
                "delivery": _failed(delivery_id, may_have_run=may_have_run),
                "notification": None}
    monkeypatch.setattr(ops_send, "send_turn", send_turn)


@pytest.mark.parametrize("may_have_run, code", [(True, 6), (False, 5)])
def test_cli_send_failure_that_may_have_run_exits_incomplete(
        worker, monkeypatch, capsys, may_have_run, code):
    _fake_send(monkeypatch, may_have_run=may_have_run)
    args = Namespace(target=worker, text="hello", stdin=False, file=None,
                     delivery_id="tok-send", notify_parent=False, timeout=5,
                     var=None, vars_from=None, json=False, no_wait=True, wait=False,
                     cap_5h=None, cap_7d=None, cap_opus=None)
    with pytest.raises(SystemExit) as error:
        commands_turns.cmd_send(args)
    assert error.value.code == code
    err = capsys.readouterr().err
    assert ("don't resend" in err) is may_have_run


@pytest.mark.parametrize("may_have_run", [True, False])
def test_python_and_cli_steer_failure_that_may_have_run_is_incomplete(
        worker, monkeypatch, capsys, may_have_run):
    from ccx.client import CcxClient
    from ccx.errors import DeliveryRejected, SteerIndeterminate
    _fake_send(monkeypatch, may_have_run=may_have_run)
    expected = SteerIndeterminate if may_have_run else DeliveryRejected
    with pytest.raises(expected) as error:
        CcxClient().steer(worker, "steer me", delivery_id="tok-steer", wait=False)
    assert ("don't resend" in str(error.value)) is may_have_run
    args = Namespace(target=worker, text="steer me", stdin=False, file=None,
                     delivery_id="tok-steer", no_wait=True, timeout=None, json=False,
                     cap_5h=None, cap_7d=None, cap_opus=None)
    with pytest.raises(SystemExit) as exit_error:
        commands_turns.cmd_steer(args)
    assert exit_error.value.code == (6 if may_have_run else 5)
    assert ("don't resend" in capsys.readouterr().err) is may_have_run
