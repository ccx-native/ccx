"""Native ACP forks, with a durable CCX identity and a frozen local history."""
from __future__ import annotations

import os
import signal
import subprocess
import time
from contextlib import contextmanager

from ccx.agy import paths, worker as aw
from ccx.agy.acp import AcpClient, AcpClosed, AcpError
from ccx.agy.journal import CONVERSATION
from ccx.agy.runtime import agy_command, list_models, resolve_model, session_open_in_agy, worker_env
from ccx.errors import (
    CapabilityUnsupported, CcxError, CreatePartialFailure, InvalidRequest, OperationConflict,
    SessionUnavailable,
)
from ccx.ops.forking import _remaining, public_lineage
from ccx.store.identity import OwnerConflict, InvalidTarget, canonical_worker_id, mint_worker_id, parse_managed_target
from ccx.store.records import spawned_by_from_env
from ccx.store.root import GenerationError
from ccx.store.store import fingerprint_v2
from ccx.version import ccx_version


def targets_agy(store, target, worker_id=None):
    """Select AGY for a full source handle or its original retry identity."""
    source = parse_managed_target(target)
    if source.qualified_engine is not None:
        return source.qualified_engine == "agy"
    with store.lease():
        if worker_id is not None:
            child = store._owner(canonical_worker_id(worker_id))
            if child is not None:
                return child["engine"] == "agy"
        original = store._owner(source.worker_id)
        return bool(original and original["engine"] == "agy")


def _conflict(child_id):
    return OperationConflict(
        f"worker_id {child_id} belongs to another original creation/fork",
        worker_id=child_id, reason="same_worker_id_create_spec_mismatch",
    )


@contextmanager
def _agent(cwd, child_id):
    try:
        process = subprocess.Popen(
            agy_command("acp", "--dangerously-skip-permissions"),
            cwd=cwd, env=worker_env(os.environ, worker_id=child_id),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError as exc:
        raise SessionUnavailable(f"Could not start agy for fork: {exc}") from exc
    client = AcpClient(process)
    try:
        yield client
    finally:
        client.close_stdin()
        try:
            process.wait(1)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
        client.abandon()
        client._reader.join(timeout=1)
        if not client._reader.is_alive():
            process.stdout.close()


def _copy_history(store, source_id, child_id, deadline):
    source = paths.worker_dir(source_id, store) / CONVERSATION
    try:
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return
    directory = paths.worker_dir(child_id, store)
    with os.fdopen(fd, "rb") as history:
        out = os.open(directory / CONVERSATION,
                      os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(out, "wb") as snapshot:
            complete_end = 0
            while chunk := history.read(1024 * 1024):
                _remaining(deadline)
                newline = chunk.rfind(b"\n")
                if newline >= 0:
                    complete_end = snapshot.tell() + newline + 1
                snapshot.write(chunk)
            snapshot.truncate(complete_end)
            snapshot.flush()
            os.fsync(snapshot.fileno())


def _fork_settings(original, overrides, deadline):
    if all(value is None for value in overrides.values()):
        return {key: original.get(key) for key in overrides}
    models = list_models(timeout=min(60.0, _remaining(deadline)))
    model_override = overrides["model"]
    effort_override = overrides["effort"]
    if model_override is not None and effort_override is None:
        # A level-specific model ID selects its own effort. For a base model
        # keep the inherited effort when the new model offers it.
        model, effort = resolve_model(model_override, None, models=models)
        if effort is None:
            inherited = original.get("effort")
            if any(entry["id"] == model and inherited in entry["efforts"] for entry in models):
                effort = inherited
    else:
        model, effort = resolve_model(
            model_override if model_override is not None else original.get("model"),
            effort_override, models=models,
        )
    return {"model": model, "effort": effort}


def _snapshot(store, owner, child_id, *, name, overrides, initial, deadline, options):
    lock = aw._open_lock(store, owner.worker_id, create=True)
    try:
        if not aw._take_lock(store, owner, lock):
            raise OperationConflict("Source Antigravity worker is busy", reason="source_busy")
        if _recover(store, child_id, owner.worker, overrides, initial):
            return True, {}
        record = store.record(owner.worker)
        state = (record.get("lifecycle") or {}).get("state")
        if state not in {"idle", "dead", "stopped", "failed", "budget-stopped"}:
            raise OperationConflict(
                f"Source Antigravity worker is {state}; settle it before forking",
                reason="source_busy",
            )
        session_id = (record.get("agySession") or {}).get("sessionId")
        if not session_id:
            raise InvalidRequest("Source Antigravity worker has no native conversation yet")
        canonical_worker_id(session_id)
        if session_open_in_agy(session_id):
            raise OperationConflict("Close the source conversation in agy before forking",
                                    reason="source_busy")
        args = _fork_settings(record["createArgs"], overrides, deadline)
        cwd = record["cwd"]
        lineage = {"engine": "agy", "sourceWorkerId": owner.worker_id,
                   "sourceNativeSessionId": session_id, "forkedAtMs": aw._now_ms()}
        anchor = {**lineage, "cwd": cwd, "createArgs": args, "overrides": overrides,
                  "initial": initial, "lastTurnId": (record.get("lastTurn") or {}).get("turnId")}
        fingerprint = fingerprint_v2(engine="agy", cwd=cwd, create_args=args, fork_anchor=anchor)
        cap_options = options(args["model"] or record.get("resolvedModel"), _remaining(deadline))
        _remaining(deadline)
        try:
            with _agent(cwd, child_id) as client:
                info = client.initialize(client_name="ccx", client_version=ccx_version(),
                                         timeout=_remaining(deadline))
                capabilities = info.get("agentCapabilities") or {}
                sessions = capabilities.get("sessionCapabilities") or {}
                if "fork" not in sessions:
                    raise CapabilityUnsupported("Installed agy does not advertise ACP session/fork",
                                                engine="agy", capability="fork")
                caller = spawned_by_from_env()
                child = f"agy:{child_id}"
                _remaining(deadline)
                with store.lease():
                    reservation = store.reserve_creation(
                        child, engine="agy", fingerprint=fingerprint, fork_anchor=anchor,
                        spawned_by=caller if caller and caller.get("kind") == "ccx-worker" else None,
                    )
                    if reservation.reconciled:
                        raise _conflict(child_id)
                    try:
                        paths.worker_dir(child_id, store).mkdir(mode=0o700, parents=True, exist_ok=True)
                        _copy_history(store, owner.worker_id, child_id, deadline)
                        response = client.call(
                            "session/fork", {"sessionId": session_id, "cwd": cwd, "mcpServers": []},
                            timeout=_remaining(deadline),
                        )
                        fork_id = canonical_worker_id(
                            response.get("sessionId") if isinstance(response, dict) else None)
                        if fork_id == session_id:
                            raise SessionUnavailable("agy returned the source session as the fork")
                        # Close the native handle before publishing an idle child that
                        # another caller can immediately resume.
                        client.call("session/close", {"sessionId": fork_id},
                                    timeout=_remaining(deadline))
                        child_record = aw.new_record(
                            child_id, cwd, name if name is not None else f"{record.get('name') or owner.short} (fork)",
                            args, fingerprint, spawned_by=reservation.spawned_by, fork_anchor=anchor,
                        )
                        child_record.update(
                            agySession={"sessionId": fork_id, "boundAtMs": aw._now_ms()},
                            forkedFrom=lineage,
                            resolvedModel=record.get("resolvedModel") if overrides["model"] is None else None,
                        )
                        store.publish_first_record(reservation, child_record)
                    except (AcpError, AcpClosed, OSError, InvalidTarget, GenerationError,
                            CcxError, TimeoutError) as exc:
                        raise _partial(child_id, "native", exc) from exc
        except OwnerConflict as exc:
            raise _conflict(child_id) from exc
        except (AcpError, AcpClosed, TimeoutError) as exc:
            raise SessionUnavailable(f"Could not initialize Antigravity fork: {exc}") from exc
        return False, cap_options
    finally:
        os.close(lock)


def _partial(child_id, phase, cause=None, **info):
    return CreatePartialFailure(
        f"Antigravity fork {phase} incomplete; retain worker_id"
        + (f": {cause}" if cause else ""),
        phase=phase, cause=cause,
        info={"worker": f"agy:{child_id}", "worker_id": child_id, "short": child_id[:8],
              "engine": "agy", **info},
        delivery_id=info.get("delivery_id"), delivery_status=info.get("delivery_status"),
    )


def _recover(store, child_id, target, overrides, initial):
    with store.lease():
        original = store._owner(child_id)
        if original is None:
            return False
        source = parse_managed_target(target)
        intent = original.get("createIntent") or {}
        anchor = intent.get("forkAnchor") or {}
        if (original["engine"] != "agy" or anchor.get("engine") != "agy"
                or source.qualified_engine not in (None, "agy")
                or anchor.get("sourceWorkerId") != source.worker_id
                or anchor.get("overrides") != overrides or anchor.get("initial") != initial):
            raise _conflict(child_id)
        try:
            reservation = store.reserve_creation(
                f"agy:{child_id}", engine="agy", fingerprint=intent["createSha256"],
                fork_anchor=anchor,
            )
            if store.recover_first_record(reservation):
                record = store.record(f"agy:{child_id}")
                point = public_lineage(record)
                session_id = (record.get("agySession") or {}).get("sessionId")
                canonical_worker_id(session_id)
                if (not point or point["worker_id"] != source.worker_id
                        or point["session_id"] != anchor["sourceNativeSessionId"]
                        or point["forked_at_ms"] != anchor["forkedAtMs"]
                        or session_id == point["session_id"]):
                    raise SessionUnavailable("Original Antigravity fork record has inconsistent lineage")
                return True
        except (CcxError, GenerationError, InvalidTarget, OSError, OwnerConflict) as exc:
            raise _partial(child_id, "native", exc) from exc
        raise _partial(child_id, "native",
                       SessionUnavailable("Original ACP fork outcome is unknown; CCX will not submit it again"))


def fork(store, target, *, worker_id=None, name=None, model=None, effort=None,
         prompt=None, wait=False, caps=None, delivery_id=None, deadline=None,
         start_timeout=None):
    """Fork a settled native conversation, then optionally deliver one prompt."""
    from ccx.agy.client import AgyClient

    for value in (model, effort, prompt):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise InvalidRequest("fork model, effort and prompt must be nonblank text")
    if prompt is None and (wait or caps is not None or delivery_id is not None):
        raise InvalidRequest("fork wait, caps and delivery id require an initial prompt")
    if delivery_id not in (None, "create:initial"):
        raise InvalidRequest("fork initial delivery id must be create:initial")
    if caps is not None:
        from ccx.agy.usage import check_caps
        caps = check_caps(caps)
    child_id = canonical_worker_id(worker_id) if worker_id is not None else mint_worker_id()
    if parse_managed_target(target).worker_id == child_id:
        raise _conflict(child_id)
    overrides = {"model": model, "effort": effort}
    initial = {"promptSha256": aw._text_sha(prompt), "caps": caps} if prompt is not None else None
    client = AgyClient(store)

    def options(effective_model, timeout):
        if caps is None:
            return {}
        return client._cap_options(effective_model, caps, None, timeout=timeout)

    _remaining(deadline)
    replayed = _recover(store, child_id, target, overrides, initial)
    cap_options = {}
    if not replayed:
        native_deadline = time.monotonic() + (90.0 if start_timeout is None else start_timeout)
        if deadline is not None:
            native_deadline = min(native_deadline, deadline)
        replayed, cap_options = _snapshot(
            store, aw.owner_of(store, target), child_id, name=name, overrides=overrides,
            initial=initial, deadline=native_deadline, options=options,
        )
    owner = store.resolve(f"agy:{child_id}")
    record = store.record(owner.worker)
    result = {
        **client._ids(owner), "record": record, "forked_from": public_lineage(record),
        "native_source": f"agy-session:{record['agySession']['sessionId']}",
        "native_ready": True, "activation_state": "confirmed",
        "created": not replayed, "reconciled": replayed, "notification": None,
        "delivery_id": None, "delivery_status": None,
    }
    if prompt is not None:
        token = "create:initial"
        try:
            _remaining(deadline)
            existing = aw.read_delivery(store, owner, token)
            if replayed and caps is not None and (
                    existing is None or existing["status"] in {"queued", "not-delivered"}):
                cap_options = client._cap_options(None, caps, owner, timeout=_remaining(deadline))
            turn = aw.start_turn(store, owner, prompt, delivery_id=token,
                                 require_first=True, **cap_options)
            result.update(delivery_id=token, delivery_status=turn["status"])
            if wait:
                sent = client._send_result(owner, turn, True, _remaining(deadline),
                                           waiting_is_error=True)
                result.update(turn_ref=sent["turn_ref"], delivery_status=sent["delivery_status"],
                              report=client.report(owner.worker, turn_ref=sent["turn_ref"]))
            result["delivery"] = client.delivery_status(owner.worker, token)
        except (CcxError, GenerationError, OSError, TimeoutError) as exc:
            raise _partial(child_id, "initial-turn", exc, **_delivery_info(result, token)) from exc
    return result


def _delivery_info(result, token):
    return {"created": result["created"], "reconciled": result["reconciled"],
            "native_ready": True, "activation_state": "confirmed",
            "delivery_id": token, "delivery_status": result["delivery_status"]}
