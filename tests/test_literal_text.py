"""Sanitized receipt, RPC and runtime-fence coverage for literal text sends."""
from __future__ import annotations

import pytest

from ccx import constants
from ccx.claude import delivery as claude_delivery
from ccx.codex import delivery as codex_delivery
from ccx.errors import SessionUnavailable
from ccx.ops import send as send_ops
from ccx.rpc import local_rpc as R
from ccx.store.store import _digest
from test_generation_store import A, B, add_worker, short_root  # noqa: F401


@pytest.mark.parametrize('engine,delivery,wid', [
    ('claude', claude_delivery, A), ('codex', codex_delivery, B),
])
@pytest.mark.parametrize('mode', ['new_turn_only', 'auto'])
@pytest.mark.parametrize('literal', [False, True])
def test_receipt_identity(short_root, monkeypatch, engine, delivery, wid, mode, literal):
    monkeypatch.setattr(constants, 'CCX_ROOT', short_root)
    add_worker(short_root, wid, engine, confirmed=True)
    text = '  /fixture/image.png\r\n\r\n/fixture/second image.jpg\n'
    token = 'fixture-literal-identity'
    receipt, fresh = delivery.prepare(wid, token, text, mode=mode, literal_text=literal)
    assert fresh
    assert ('literalText' in receipt) is literal
    if literal:
        assert receipt['literalText'] is True
    repeated, fresh = delivery.prepare(wid, token, text, mode=mode, literal_text=literal)
    assert not fresh and repeated == receipt
    assert delivery.require_matching(wid, token, text, mode=mode, literal_text=literal) == receipt
    conflict = (claude_delivery.ClaudeDeliveryConflict if engine == 'claude'
                else codex_delivery.DeliveryReceiptConflict)
    with pytest.raises(conflict, match='literal_text'):
        delivery.prepare(wid, token, text, mode=mode, literal_text=not literal)
    with pytest.raises(conflict, match='literal_text'):
        delivery.require_matching(wid, token, text, mode=mode, literal_text=not literal)
    # Explicit false and omitted keep the pre-feature receipt and digest bytes.
    if not literal:
        assert delivery.prepare(wid, token, text, mode=mode)[0] == receipt
    old_identity = {key: receipt.get(key) for key in (
        'deliveryId', 'promptSha256', 'promptByteCount', 'requestedMode', 'callerMetadata', 'cap')}
    if engine == 'codex':
        old_identity['clientUserMessageId'] = receipt['clientUserMessageId'] if mode == 'new_turn_only' else None
        identity = codex_delivery.intent_spec(receipt)
        assert identity == {**old_identity, **({'literalText': True} if literal else {})}
        actual_digest = _digest(identity)
    else:
        actual_digest = claude_delivery.spec_digest(receipt)
    assert (actual_digest == _digest(old_identity)) is (not literal)
    assert delivery.read_receipt(wid, token) == receipt


@pytest.mark.parametrize('literal', [False, True, None, 0, 1, 'true', [], {}])
def test_rpc_literal_validation_and_passthrough(short_root, monkeypatch, literal):
    monkeypatch.setattr(constants, 'CCX_ROOT', short_root)
    store = add_worker(short_root, A, 'claude', confirmed=True)
    calls = []
    monkeypatch.setattr(R, 'send_turn', lambda *args, **kwargs: calls.append((args, kwargs)) or {})
    text = '  /fixture/image.png\r\n\r\n'
    request = {'protocol_version': 2, 'request_id': 'fixture-rpc', 'op': 'turn.send',
               'params': {'target': f'claude:{A}', 'text': text, 'delivery_id': 'fixture-rpc',
                          'literal_text': literal}}
    result = R.dispatch_full_uuid(request, store)
    if type(literal) is bool:
        assert result['ok'], result
        assert len(calls) == 1
        assert calls[0][0] == (f'claude:{A}', text)
        assert calls[0][1]['literal_text'] is literal
    else:
        assert not result['ok'] and result['error']['code'] == 'invalid_request'
        assert not calls
    request['params']['unknown_literal_option'] = True
    result = R.dispatch_full_uuid(request, store)
    assert not result['ok'] and result['error']['code'] == 'invalid_request'
    assert 'unknown_literal_option' in result['error']['message']


@pytest.mark.parametrize('engine,wid,delivery', [
    ('claude', A, claude_delivery), ('codex', B, codex_delivery),
])
@pytest.mark.parametrize('mode', ['new_turn_only', 'auto', 'steer_only'])
@pytest.mark.parametrize('features', [None, [], ['other_feature']])
def test_old_runtime_refuses_before_receipt(short_root, monkeypatch, engine, wid, delivery, mode, features):
    from ccx.rpc import rpc
    from ccx.codex import runtime
    monkeypatch.setattr(constants, 'CCX_ROOT', short_root)
    store = add_worker(short_root, wid, engine, confirmed=True)
    proof = {'sessionId': wid}
    store.mutate_record(wid, patches={
        'lifecycle.state': 'busy', 'lifecycle.nativeStartProof': proof,
    })
    monkeypatch.setattr(send_ops, 'ensure_ready', lambda *a, **k: None)
    probes = []

    def probe(target_or_message, message=None, **kwargs):
        msg = message if message is not None else target_or_message
        probes.append(msg)
        assert msg == ({'op': 'startup-status'} if engine == 'claude'
                       else {'op': 'daemon-status', 'workers': False})
        reply = {'ok': True, 'workerId': wid, 'engine': engine,
                 'generation': store.generation, 'nativeStartProof': proof}
        if features is not None:
            reply['features'] = features
        return reply

    monkeypatch.setattr(rpc, '_rpc', probe)
    monkeypatch.setattr(runtime, 'daemon_rpc', probe)
    monkeypatch.setattr(runtime, 'ensure_daemon', lambda *a, **k: None)
    restart = f'ccx kill {wid[:8]}' if engine == 'claude' else 'ccx shutdown --engine codex'
    with pytest.raises(SessionUnavailable, match=restart):
        send_ops.send_turn(f'{engine}:{wid}', '/fixture/image.png',
                           delivery_id='fixture-old-runtime', mode=mode, literal_text=True)
    assert len(probes) == 1
    assert delivery.read_receipt(wid, 'fixture-old-runtime') is None
    assert store.read_receipt(wid, 'claude-delivery' if engine == 'claude' else 'codex-send',
                              'fixture-old-runtime') is None


@pytest.mark.parametrize('literal', [False, True])
@pytest.mark.parametrize('mode', ['new_turn_only', 'auto'])
def test_claude_feature_and_deliver_flag(short_root, monkeypatch, literal, mode):
    """A host without literal_text gets the default; with it, the literal flag."""
    from ccx.rpc import rpc
    monkeypatch.setattr(constants, 'CCX_ROOT', short_root)
    store = add_worker(short_root, A, 'claude', confirmed=True)
    proof = {'sessionId': A}
    store.mutate_record(A, patches={
        'lifecycle.state': 'busy', 'lifecycle.nativeStartProof': proof,
    })
    monkeypatch.setattr(send_ops, 'ensure_ready', lambda *a, **k: None)
    calls = []

    def host(target, msg, **kwargs):
        calls.append(msg)
        if msg['op'] == 'startup-status':
            return {'ok': True, 'workerId': A, 'engine': 'claude',
                    'generation': store.generation, 'nativeStartProof': proof,
                    'features': ['simple_delivery'] + (['literal_text'] if literal else [])}
        assert msg['op'] == 'deliver'
        assert msg.get('literal_text', False) is literal
        assert claude_delivery.read_receipt(A, msg['delivery_id']).get('literalText', False) is literal
        claude_delivery.mark_owned(A, msg['delivery_id'], route='new_turn')
        return {'ok': True, 'delivery': {'delivery_id': msg['delivery_id']}}

    monkeypatch.setattr(rpc, '_rpc', host)
    text = '  /fixture/image.png\r\n\r\n'
    result = send_ops.send_turn(f'claude:{A}', text, delivery_id='fixture-send',
                                mode=mode, literal_text=literal)
    assert result['status'] == 'owned'
    assert calls[-1]['text'] == text
    before = list(calls)
    # Owned retries return the durable original without probing or sending.
    assert send_ops.send_turn(f'claude:{A}', text, delivery_id='fixture-send',
                              mode=mode, literal_text=literal) == result
    assert calls == before


# Disposable fake providers only: exercise the actual host/daemon admission
# path as well as the isolated staging/native closures tested elsewhere.
from test_steer import hosted, _original_busy  # noqa: E402, F401
from test_steer_codex import original_codex, _hold_busy  # noqa: E402, F401


@pytest.mark.parametrize('mode,busy', [('new_turn_only', False), ('auto', False), ('auto', True)])
def test_literal_real_fixture_host(hosted, tmp_path, mode, busy):
    from ccx.rpc.rpc import _rpc
    handle, store, _, _ = hosted
    if busy:
        _original_busy(handle)
    assert 'literal_text' in _rpc(handle, {'op': 'startup-status'})['features']
    path = tmp_path / 'fixture image.png'
    path.write_bytes(b'fixture image')
    text = f'  {path}\r\n\r\n'
    result = send_ops.send_turn(handle, text, delivery_id='fixture-host-literal',
                                mode=mode, literal_text=True)
    assert result['status'] in {'owned', 'accepted'}
    receipt = claude_delivery.read_receipt(handle, 'fixture-host-literal')
    assert receipt['literalText'] is True
    assert receipt['route'] == ('steer' if busy else 'new_turn')
    if busy:
        assert receipt['promptText'] == text  # held, not yet pasted
    repeated = send_ops.send_turn(handle, text, delivery_id='fixture-host-literal',
                                  mode=mode, literal_text=True)
    assert repeated['delivery']['delivery_id'] == result['delivery']['delivery_id']


@pytest.mark.parametrize('mode,busy', [('new_turn_only', False), ('auto', False), ('auto', True)])
def test_literal_real_fixture_codex(original_codex, tmp_path, mode, busy):
    from ccx.codex.runtime import daemon_rpc
    store, trace = original_codex
    if busy:
        _hold_busy(store, trace)
    status = daemon_rpc({'op': 'daemon-status', 'workers': False})
    assert 'literal_text' in status['features'] and status['workers'] is None
    path = tmp_path / 'fixture image.png'
    path.write_bytes(b'fixture image')
    text = f'  {path}\r\n\r\n'
    result = send_ops.send_turn(f'codex:{B}', text, delivery_id='fixture-codex-literal',
                                mode=mode, literal_text=True)
    assert result['status'] == 'accepted'
    receipt = codex_delivery.read_receipt(B, 'fixture-codex-literal')
    assert receipt['literalText'] is True
    assert codex_delivery.route(receipt) == ('steer' if busy else 'new_turn')
    repeated = send_ops.send_turn(f'codex:{B}', text, delivery_id='fixture-codex-literal',
                                  mode=mode, literal_text=True)
    assert repeated['delivery'] == result['delivery']
