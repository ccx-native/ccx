"""Regression coverage with inert workers and mocked provider boundaries."""
import ccx.store.root as store_root
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from test_generation_store import A, short_root


def test_retire_unresolved_start_keeps_durable_field(short_root, tmp_path, monkeypatch):
    from ccx import constants
    from ccx.ops.creation_steps import prepare_worker
    from ccx.store.root import require_ccx_active
    from ccx.codex.daemon.daemon import CodexDaemon
    from ccx.codex.daemon.worker import Worker
    monkeypatch.setattr(constants, 'CCX_ROOT', short_root)
    store = require_ccx_active(short_root)
    prepared = prepare_worker(store, engine='codex', cwd=str(tmp_path), worker_id=A)
    daemon = CodexDaemon()
    daemon._uuid_store = store
    worker = Worker(daemon, prepared.record)
    worker.record['nativeTurnStart'] = {'state': 'unknown'}
    worker.record['lifecycle']['state'] = 'busy'
    worker._save()
    daemon.workers[A] = worker
    daemon._retire_workers()
    record = store.record(A)
    assert record['nativeTurnStart'] is None
    assert record['lifecycle']['state'] == 'crashed'


def _native_send_fixture(short_root, monkeypatch, *, mode, prompt, cap=None):
    """Real disposable store and receipts; mock only app-server and worker I/O."""
    import threading
    from ccx import constants
    from ccx.codex import delivery
    from ccx.codex.daemon.daemon import CodexDaemon
    from ccx.codex.daemon.worker import Worker
    from ccx.store.store import _digest
    from test_generation_store import add_worker

    monkeypatch.setattr(constants, "CCX_ROOT", short_root)
    store = add_worker(short_root, A, "codex", confirmed=True)
    receipt, _ = delivery.prepare(A, "original", prompt, mode=mode, cap=cap)
    intent = store.begin_native_intent(
        A, family="codex-send", action="send", operation_id="original",
        intent_sha256=_digest(delivery.intent_spec(receipt)))
    if mode == "new_turn_only":
        receipt = delivery.mark_submitted(A, "original")
    record = store.record(A)
    lifecycle = {"state": "busy" if mode == "steer_only" else "idle",
                 "since": 123,
                 "activeTurnId": "turn-1" if mode == "steer_only" else None}
    record["lifecycle"] = dict(lifecycle)
    worker = SimpleNamespace(
        worker_id=A, record=record, loaded=True, killed=threading.Event(),
        kill_intent=threading.Event(), teardown_claimed=False, launch=None,
        lock=threading.RLock(), operation_lock=threading.RLock(), _save=Mock(),
        _native_turn_start_marker=lambda **k: {"state": "pending"})
    worker._mark_native_turn_start_unknown_locked = (
        lambda err: Worker._mark_native_turn_start_unknown_locked(worker, err))
    daemon = CodexDaemon()
    daemon._uuid_store = store
    daemon._adopt_original_native_worker = lambda _: worker
    daemon._still_registered = lambda _: True
    # The deadline scheduling itself is real; no background thread is needed
    # to check a synchronous app-server response or preflight refusal.
    monkeypatch.setattr(daemon, "_start_delivery_recovery", lambda: None)
    daemon.ready.set()
    message = {
        "op": "native-send", "workerId": A,
        "threadId": record["native"]["threadId"], "deliveryId": "original",
        "clientUserMessageId": receipt.get("clientUserMessageId"), "text": prompt,
        **({"cap": cap} if cap else {}),
    }
    return daemon, worker, lifecycle, intent, message


@pytest.mark.parametrize("answered", [True, False])
def test_turn_start_refusal_restores_state_only_when_answered(short_root, monkeypatch, answered):
    from ccx.codex import delivery
    from ccx.codex.protocol import ProtocolError, ProtocolTransportError
    from ccx.store.root import NativeEffectIndeterminate

    daemon, worker, before, intent, message = _native_send_fixture(
        short_root, monkeypatch, mode="new_turn_only", prompt="original prompt")
    error = (ProtocolError("invalid input", request_id=7, code=-32602) if answered
             else ProtocolTransportError("lost reply", request_id=7))
    daemon.client = SimpleNamespace(request=Mock(side_effect=error))
    def submit():
        return daemon._uuid_store.dispatch_native_intent_once(
            intent, bounded_submit=lambda _: daemon._original_full_uuid_native(message))
    if answered:
        result = submit()
        assert result["accepted"] is False
        assert result["rejectionCode"] == "native-rejected"
        assert worker.record["lifecycle"] == before
        assert worker.record["nativeTurnStart"] is None
        assert delivery.read_receipt(A, "original")["state"] == "rejected"
    else:
        with pytest.raises(NativeEffectIndeterminate) as exc:
            submit()
        assert isinstance(exc.value.__cause__, ProtocolTransportError)
        assert worker.record["lifecycle"]["state"] == "busy"
        assert worker.record["nativeTurnStart"]["state"] == "unknown"
        assert delivery.read_receipt(A, "original")["state"] == "submitted"
    assert worker.launch is None
    assert daemon.client.request.call_count == 1


@pytest.mark.parametrize("route", ["new_turn", "steer"])
def test_native_send_cold_weekly_cap_refuses_before_any_turn_start(short_root, monkeypatch, route):
    """An over-cap turn or steer never reaches the app-server's turn/start or turn/steer."""
    from ccx.codex import delivery
    from ccx.codex.daemon import daemon as codexd

    steer = route == "steer"
    daemon, worker, before, intent, message = _native_send_fixture(
        short_root, monkeypatch, mode="steer_only" if steer else "new_turn_only",
        prompt="short turn must be refused", cap={"7d": 20})
    provider = Mock(return_value={"rateLimits": {
        "primary": {"usedPercent": 29, "windowDurationMins": 10080,
                    "resetsAt": 4102444800},
    }})
    daemon.client = SimpleNamespace(request=provider)
    result = daemon._uuid_store.dispatch_native_intent_once(
        intent, bounded_submit=lambda _: daemon._original_full_uuid_native(message))
    assert result["accepted"] is False
    assert result["rejectionCode"] == "budget-stopped"
    assert f"no {'message' if steer else 'turn'} delivered" in result["rejectionMessage"]
    assert provider.call_args_list == [
        call("account/rateLimits/read", timeout=codexd.CAP_ADMISSION_READ_TIMEOUT_S),
    ]
    assert worker.record["lifecycle"] == before
    receipt = delivery.read_receipt(A, "original")
    assert receipt["state"] == "rejected"
    assert receipt["rejectionCode"] == "budget-stopped"
    assert receipt["mayHaveRun"] is False


def test_shutdown_cleans_provider_and_sockets_after_retirement_failure(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from ccx.codex.daemon import daemon as codexd
    from ccx.store import store as generation
    from ccx.rpc import transport
    daemon = codexd.CodexDaemon()
    path = tmp_path / 'codexd.sock'
    provider_path = tmp_path / 'provider.sock'
    provider_path.touch()
    inode = provider_path.stat()
    daemon.app_server_path = provider_path
    daemon.app_server_inode = (inode.st_dev, inode.st_ino)
    daemon.client = Mock()
    store = SimpleNamespace(lease=lambda: nullcontext())
    monkeypatch.setattr(store_root, 'require_ccx_active', lambda _: store)
    monkeypatch.setattr(transport, 'plan_transport', lambda *a, **k: SimpleNamespace(final=path))
    monkeypatch.setattr(transport, 'ensure_transport_parent', lambda *a: None)
    monkeypatch.setattr(transport, 'daemon_process_lease', lambda *a: nullcontext())
    monkeypatch.setattr(codexd.threading, 'Thread', Mock())
    monkeypatch.setattr(daemon, '_start_client', lambda: None)
    monkeypatch.setattr(daemon, '_reconcile_orphan_records', lambda: None)
    monkeypatch.setattr(daemon, '_retire_workers', Mock(side_effect=RuntimeError('save failed')))
    daemon.stop.set()
    with pytest.raises(RuntimeError, match='save failed'):
        daemon.run()
    daemon.client.close.assert_called_once()
    assert not path.exists()
    assert not provider_path.exists()
