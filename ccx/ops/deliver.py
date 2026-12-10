"""Terminal placement view of the same operation used by legacy sends."""
from __future__ import annotations

import time

from ccx.errors import DeliveryRejected, OperationTimeout, SendIndeterminate
from ccx.ops.send import send_turn
from ccx.store.root import NativeEffectIndeterminate


def terminal_delivery(engine: str, receipt: dict | None) -> dict | None:
    """Two terminal results, independent of model turn completion."""
    if receipt is None:
        return None
    if engine == "claude":
        from ccx.claude import delivery as records
    else:
        from ccx.codex import delivery as records
    state = receipt["state"]
    if state not in records.TERMINAL_STATES:
        return None
    public = records.public_receipt(receipt)
    token = receipt["deliveryId"]
    if (state in {"accepted", "delivered"}
            and public["placement"] in {"new_turn", "current_turn"}
            and isinstance(public["turn_ref"], str) and public["turn_ref"]):
        return {"status": "delivered", "delivery_id": token,
                "placement": public["placement"], "turn_ref": public["turn_ref"]}
    # Historical terminal receipts may lack a turn binding. They remain
    # readable through the legacy surface but cannot prove canonical placement.
    possible = bool(public.get("may_have_run") or public.get("maybe_written")
                    or state in {"accepted", "delivered", "abandoned"}
                    or (engine == "claude" and receipt.get("schemaVersion") == 2
                        and receipt.get("attempts")))
    reason = public.get("rejection_message") or "native placement could not be established"
    if possible and "may have run" not in reason.lower():
        reason += "; the message may have run"
    return {"status": "failed", "delivery_id": token,
            "reason": reason, "code": ("delivery-failed" if possible else
                                     public.get("rejection_code") or "delivery-not-submitted"),
            "may_have_run": possible}


def deliver_turn(
    target: str, text, *, delivery_id: str, mode: str = "new_turn_only",
    literal_text: bool = False, timeout: float = 90,
    notify_parent: bool = False, caller_metadata: dict | None = None,
    expected_generation: str | None = None,
) -> dict:
    """Admit/reattach one original operation; wait for placement, not the reply.

    A caller deadline is a transport observation bound, not a delivery
    verdict. The host/daemon owns the durable retry and terminalization.

    ``text`` may be a function of the remaining seconds that builds the text.
    It runs only when this delivery id has no operation yet; a reissue then
    reattaches to the existing one without building the text again.
    """
    from ccx import constants
    from ccx.store.root import require_ccx_active
    from ccx.ops.common import _normalize_caller_metadata
    store = require_ccx_active(constants.CCX_ROOT, expected_generation=expected_generation)
    owner = store.resolve(target)
    handle, engine = owner.worker, owner.engine
    if engine == "claude":
        from ccx.claude import delivery as records
        from ccx.claude.delivery_recovery import recover_stopped
        def observe():
            return recover_stopped(store, handle, delivery_id)
    else:
        from ccx.codex import delivery as records
        from ccx.codex.delivery_recovery import recover
        def observe():
            return recover(store, handle, delivery_id)
    deadline = time.monotonic() + timeout
    notification = None
    if callable(text):
        if records.read_receipt(handle, delivery_id) is not None:
            text = None  # reattach: the operation already holds its text
        else:
            text = text(deadline - time.monotonic())

    def admit():
        nonlocal notification
        result = send_turn(
            handle, text, delivery_id=delivery_id, mode=mode,
            literal_text=literal_text, notify_parent=notify_parent,
            caller_metadata=caller_metadata, expected_generation=store.generation,
            timeout=max(.001, deadline - time.monotonic()),
        )
        notification = result.get("notification") or notification

    def admission():
        try:
            admit()
        except DeliveryRejected as error:
            # Legacy callers can retry a pre-admission refusal. The terminal
            # operation instead closes that exact input, without claiming native
            # rejection. Never override an admitted concurrent same-ID operation.
            with store.lease():
                metadata = _normalize_caller_metadata(caller_metadata, notify_parent=notify_parent)
                row = records.read_receipt(handle, delivery_id)
                if row is None:
                    store.authorize_native_action(handle, "send")
                row, _ = records.prepare(
                    handle, delivery_id, text, mode=mode, literal_text=literal_text,
                    **({"caller_metadata": metadata} if notify_parent else {}),
                )
                if row["state"] == "prepared":
                    code = getattr(error, "refusal", None) or "delivery-not-submitted"
                    if engine == "claude":
                        records.mark_failed(handle, delivery_id, reason=str(error),
                                            code=code, prepared_only=True)
                    else:
                        records.reject_preflight(handle, delivery_id, code=code, message=str(error))
        except (NativeEffectIndeterminate, SendIndeterminate):
            # The durable operation is the authority, even after a lost IPC reply.
            if records.read_receipt(handle, delivery_id) is None:
                raise

    if text is not None:
        admission()

    resumed = False
    while True:
        store.revalidate()
        row = observe()
        result = terminal_delivery(engine, row)
        if result is not None:
            store.revalidate()
            return {"worker": handle, "delivery": result,
                    **({"notification": notification} if notification is not None else {})}
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            error = OperationTimeout(
                "delivery result is not yet available; reattach using the same delivery_id")
            error.delivery_id = delivery_id
            raise error
        if engine == "claude" and row is not None and not resumed and text is not None:
            from ccx.claude.delivery_recovery import host_gone
            # At most one extra admission/host reattachment in this call.
            # Native attempt counting and placement retry still live solely
            # in the host pump. No corresponding Codex re-dispatch exists.
            if (row["state"] == "prepared" or
                    (row["state"] == "owned"
                     and host_gone(store.record(handle).get("lifecycle") or {}))):
                resumed = True
                admission()
        time.sleep(min(.1, max(0.0, deadline - time.monotonic())))
