"""agy worker operations on the caller's side: create, start a turn, observe,
wait, read, stop, kill and configure. The turn itself runs in ``ccx.agy.turn``.

Readers never write: a busy record whose turn process is gone is reported as
``interrupted``; the next writer (send, kill) records it.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
import uuid
from typing import Any

from ccx.agy import paths
from ccx.agy.turn import write_json_atomic
from ccx.errors import (
    DeliveryRejected, InvalidRequest, OperationConflict, SessionUnavailable,
)

ENGINE = "agy"
TURN_REF_PREFIX = "ccx-turn:agy:v1:"
CONTROL_TIMEOUT_S = 10.0
_POLL_S = 0.2


def _now_ms() -> int:
    return int(time.time() * 1000)


def _store():
    from ccx import constants
    from ccx.store.root import GenerationError, require_ccx_active
    try:
        return require_ccx_active(constants.CCX_ROOT)
    except (GenerationError, OSError) as exc:
        raise SessionUnavailable(f"CCX worker records are unavailable: {exc}") from exc


def owner_of(store, target: str):
    owner = store.resolve(target)
    if owner.engine != ENGINE:
        raise InvalidRequest(f"{owner.worker} is not an agy worker")
    return owner


def turn_ref(turn_id: str | None) -> str | None:
    return TURN_REF_PREFIX + turn_id if turn_id else None


# --- create ------------------------------------------------------------------

def create(*, cwd: str, name: str | None = None, model: str | None = None,
           effort: str | None = None, worker_id: str | None = None,
           prompt: str | None = None, delivery_id: str | None = None,
           store=None) -> dict:
    """Record a new agy worker; start its first turn when given a prompt.

    No agy process runs until the first prompt: the session is created then.
    """
    from ccx.agy.runtime import agy_binary, resolve_model
    from ccx.store.identity import InvalidTarget, canonical_worker_id, mint_worker_id
    from ccx.store.records import sanitize_name, spawned_by_from_env
    from ccx.store.store import fingerprint_v2
    from ccx.system.cwd_paths import canonical_cwd
    if prompt is not None and (not isinstance(prompt, str) or not prompt.strip()):
        raise InvalidRequest("initial prompt must be nonblank text")
    if not isinstance(cwd, str) or not cwd:
        raise InvalidRequest("cwd is required")
    directory = canonical_cwd(cwd)
    if not os.path.isdir(directory):
        raise InvalidRequest(f"cwd is not a directory: {directory}")
    agy_binary()
    model, effort = resolve_model(model, effort)
    if worker_id is not None:
        try:
            worker_id = canonical_worker_id(worker_id)
        except InvalidTarget as exc:
            raise InvalidRequest(f"worker_id must be a canonical full UUIDv4: {exc}") from exc
    store = store or _store()
    try:
        caller = spawned_by_from_env()
    except SessionUnavailable:
        caller = None
    spawned_by = caller if caller and caller.get("kind") == "ccx-worker" else None
    chosen = worker_id or mint_worker_id()
    create_args = {"model": model, "effort": effort}
    fingerprint = fingerprint_v2(engine=ENGINE, cwd=directory, create_args=create_args)
    from ccx.store.identity import OwnerConflict
    from ccx.store.root import CreationConflict
    try:
        reservation = store.reserve_creation(
            f"{ENGINE}:{chosen}", engine=ENGINE, fingerprint=fingerprint,
            native_binding={}, spawned_by=spawned_by)
    except (CreationConflict, OwnerConflict) as exc:
        raise OperationConflict(
            f"Worker ID already belongs to another configuration: {exc}",
            short=chosen[:8], reason="global_worker_uuid_conflict",
            worker_id=chosen) from exc
    now = _now_ms()
    record = {
        "schemaVersion": 2, "workerId": chosen, "short": chosen[:8],
        "engine": ENGINE, "name": sanitize_name(name) or f"agy-{chosen[:8]}",
        "cwd": directory, "createdAt": now,
        "fingerprintVersion": 2, "createSha256": fingerprint, "forkAnchor": None,
        "createArgs": create_args, "native": {}, "agySession": None,
        "lifecycle": {"state": "idle", "since": now, "activeTurnId": None,
                      "turnPid": None, "lastError": None},
        "lastTurn": None, "lastReport": None, "lastTurnAt": None,
        "context": None, "resolvedModel": None,
        "stats": {"turns": 0, "inputTokens": 0, "outputTokens": 0},
        "recordRevision": 0, "terminalOnly": False,
        **({"spawnedBy": spawned_by} if spawned_by is not None else {}),
    }
    store.publish_first_record(reservation, record)
    worker = f"{ENGINE}:{chosen}"
    for directory_path in (paths.turns_dir(chosen, store), paths.deliveries_dir(chosen, store)):
        directory_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    result: dict[str, Any] = {"worker": worker, "worker_id": chosen, "engine": ENGINE,
                              "short": chosen[:8], "created": True, "turn": None}
    if prompt is not None:
        result["turn"] = start_turn(store, store.resolve(worker), prompt,
                                    delivery_id=delivery_id or "create:initial")
    return result


# --- turn lock and liveness --------------------------------------------------

def _open_lock(store, worker_id: str, *, create: bool) -> int | None:
    path = paths.turn_lock_path(worker_id, store)
    flags = os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | (os.O_CREAT if create else 0)
    try:
        return os.open(path, flags, 0o600)
    except FileNotFoundError:
        return None


def turn_running(store, worker_id: str) -> bool:
    """True while a turn process holds the worker's lock."""
    fd = _open_lock(store, worker_id, create=False)
    if fd is None:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def observe(store, owner, record: dict | None = None) -> dict:
    """The worker's state as recorded, corrected for a vanished turn process."""
    record = record if record is not None else store.record(owner.worker)
    lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else {}
    native = lifecycle.get("state")
    active = lifecycle.get("activeTurnId")
    interrupted = None
    if native == "busy" and not turn_running(store, owner.worker_id):
        # Re-read once: the turn may have settled between the two reads.
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else {}
        native, active = lifecycle.get("state"), lifecycle.get("activeTurnId")
        if native == "busy":
            interrupted = active
            native = "idle"
    return {"record": record, "native_state": native, "active_turn_id":
            None if interrupted else active, "interrupted_turn_id": interrupted}


def _record_interrupted(store, owner, turn_id: str | None) -> None:
    """A writer found a busy record without its turn process: settle it."""
    now = _now_ms()
    patches: dict[str, Any] = {
        "lifecycle.state": "idle", "lifecycle.since": now,
        "lifecycle.activeTurnId": None, "lifecycle.turnPid": None,
        "lifecycle.lastError": "the turn process exited without settling the turn",
    }
    if turn_id:
        patches["lastTurn"] = {
            "turnId": turn_id, "status": "interrupted", "completedAtMs": now,
            "error": "the turn process exited without settling the turn",
            "deliveries": None,
        }
        patches["lastTurnAt"] = now
    store.mutate_record(owner.worker, patches=patches,
                        expect={"lifecycle.state": "busy",
                                "lifecycle.activeTurnId": turn_id})


# --- deliveries --------------------------------------------------------------

def _valid_delivery_id(value) -> bool:
    return (isinstance(value, str) and 0 < len(value) <= 128
            and "\x00" not in value and value.strip() == value)


def _text_sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def read_delivery(store, owner, delivery_id: str) -> dict | None:
    try:
        with open(paths.delivery_path(owner.worker_id, delivery_id, store),
                  encoding="utf-8") as handle:
            value = json.load(handle)
        return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None


def _public_delivery(doc: dict) -> dict:
    return {key: doc.get(key) for key in (
        "deliveryId", "turnId", "kind", "status", "createdAtMs", "settledAtMs")}


# --- start a turn ------------------------------------------------------------

def _turn_process_argv(store, owner, turn_id: str, lock_fd: int) -> list[str]:
    from ccx import constants
    direct = [sys.executable, "-m", "ccx.agy.turn", "--root", str(constants.CCX_ROOT),
              "--worker", owner.worker_id, "--turn", turn_id, "--lock-fd", str(lock_fd)]
    scope = os.environ.get("CCX_SPAWN_SCOPE")
    from ccx.claude.spawn import _scope_enabled, _scope_unit_name, _user_bus_available
    if not _scope_enabled(scope):
        return direct
    import shutil
    systemd_run = shutil.which("systemd-run")
    if not systemd_run or not _user_bus_available():
        return direct
    unit = _scope_unit_name(f"agy-{owner.short}", f"{os.getpid()}-{time.monotonic_ns()}")
    return [systemd_run, "--user", "--scope", "--quiet", "--collect",
            f"--unit={unit}", "--", *direct]


def _turn_process_env() -> dict[str, str]:
    """ccx importable; no caller worker identity (the agy child sets its own)."""
    from ccx import constants
    from ccx.codex.runtime import package_env
    from ccx.codex.worker_environment import scrub_shared_codex_identity
    env = scrub_shared_codex_identity(package_env())
    env.pop("BASH_ENV", None)
    env["CCX_ROOT"] = str(constants.CCX_ROOT)
    return env


def start_turn(store, owner, text: str, *, delivery_id: str | None = None,
               kind: str = "prompt") -> dict:
    """Start one turn for an idle worker, or report this delivery if it exists.

    Refused while another turn runs. The prompt text goes to the delivery file,
    never to argv or the environment.
    """
    if not isinstance(text, str) or not text.strip():
        raise InvalidRequest("prompt text is required")
    delivery_id = delivery_id or str(uuid.uuid4())
    if not _valid_delivery_id(delivery_id):
        raise InvalidRequest("delivery_id is missing or unsafe")
    worker_id = owner.worker_id
    for directory_path in (paths.turns_dir(worker_id, store), paths.deliveries_dir(worker_id, store)):
        directory_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    existing = read_delivery(store, owner, delivery_id)
    if existing is not None:
        if existing.get("textSha256") != _text_sha(text):
            raise OperationConflict(
                f"delivery_id {delivery_id} was already used for a different prompt",
                short=owner.short, reason="delivery_id_reused")
        return {**_public_delivery(existing), "duplicate": True,
                "turn_ref": turn_ref(existing.get("turnId"))}
    lock_fd = _open_lock(store, worker_id, create=True)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise DeliveryRejected(
                f"agy worker {owner.short} is busy; steer it, or wait and send again",
                short=owner.short, reason="busy", state="busy", refusal="busy",
                delivery_id=delivery_id, delivery_status="prepared") from None
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") or {}
        if lifecycle.get("state") == "busy":
            _record_interrupted(store, owner, lifecycle.get("activeTurnId"))
            record = store.record(owner.worker)
            lifecycle = record.get("lifecycle") or {}
        previous_state = lifecycle.get("state")
        turn_id = str(uuid.uuid4())
        now = _now_ms()
        delivery = {
            "deliveryId": delivery_id, "turnId": turn_id, "kind": kind,
            "text": text, "textSha256": _text_sha(text),
            "status": "queued", "createdAtMs": now,
        }
        write_json_atomic(paths.delivery_path(worker_id, delivery_id, store), delivery)
        write_json_atomic(paths.turns_dir(worker_id, store) / f"{turn_id}.start.json",
                          {"turnId": turn_id, "deliveryId": delivery_id, "kind": kind,
                           "createdAtMs": now})
        store.mutate_record(
            owner.worker,
            patches={"lifecycle.state": "busy", "lifecycle.since": now,
                     "lifecycle.activeTurnId": turn_id, "lifecycle.lastError": None,
                     "lifecycle.turnPid": None},
            expect={"lifecycle.state": previous_state})
        log = open(paths.process_log_path(worker_id, store), "ab")
        try:
            subprocess.Popen(
                _turn_process_argv(store, owner, turn_id, lock_fd),
                stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                env=_turn_process_env(), cwd="/", start_new_session=True,
                pass_fds=(lock_fd,),
            )
        except OSError as exc:
            store.mutate_record(owner.worker, patches={
                "lifecycle.state": previous_state or "idle", "lifecycle.since": _now_ms(),
                "lifecycle.activeTurnId": None,
                "lifecycle.lastError": f"could not start the agy turn process: {exc}"})
            delivery["status"] = "not-delivered"
            write_json_atomic(paths.delivery_path(worker_id, delivery_id, store), delivery)
            raise SessionUnavailable(f"could not start the agy turn process: {exc}") from exc
        finally:
            log.close()
    finally:
        os.close(lock_fd)
    return {**_public_delivery(delivery), "duplicate": False, "turn_ref": turn_ref(turn_id)}


# --- wait --------------------------------------------------------------------

def wait_turn(store, owner, *, turn_id: str | None = None,
              timeout: float | None = None) -> dict:
    """Until the worker is not busy (or the given turn has settled)."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        seen = observe(store, owner)
        record = seen["record"]
        last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else None
        if seen["native_state"] != "busy":
            if turn_id is None or seen["interrupted_turn_id"] == turn_id or (
                    last and last.get("turnId") == turn_id):
                return {**seen, "timed_out": False}
            if seen["active_turn_id"] != turn_id:
                # The turn already settled and a later one replaced it.
                return {**seen, "timed_out": False}
        if deadline is not None and time.monotonic() >= deadline:
            return {**seen, "timed_out": True}
        time.sleep(_POLL_S)


def last_turn_view(record: dict, interrupted_turn_id: str | None = None) -> dict | None:
    if interrupted_turn_id:
        return {"turn_id": interrupted_turn_id, "turn_ref": turn_ref(interrupted_turn_id),
                "status": "interrupted",
                "error": "the turn process exited without settling the turn"}
    last = record.get("lastTurn")
    if not isinstance(last, dict):
        return None
    return {"turn_id": last.get("turnId"), "turn_ref": turn_ref(last.get("turnId")),
            "status": last.get("status"), "error": last.get("error"),
            "stop_reason": last.get("stopReason"),
            "completed_at_ms": last.get("completedAtMs"),
            "deliveries": last.get("deliveries")}


# --- reads -------------------------------------------------------------------

def report(store, owner, *, max_chars: int | None = None,
           turn_ref_value: str | None = None) -> dict:
    seen = observe(store, owner)
    record = seen["record"]
    rep = record.get("lastReport") if isinstance(record.get("lastReport"), dict) else None
    last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else None
    if turn_ref_value is not None:
        wanted = turn_ref_value.removeprefix(TURN_REF_PREFIX)
        if not rep or rep.get("turnId") != wanted:
            raise InvalidRequest(
                "agy workers keep only the latest reply; that turn is not the latest")
    notes = []
    if seen["native_state"] == "busy":
        notes.append("a newer turn is running; this is the previous reply")
    if seen["interrupted_turn_id"]:
        notes.append("the last turn was interrupted before it settled")
    if rep is None:
        text, status = "", (last or {}).get("status") or "none"
        if last and last.get("error"):
            notes.append(f"last turn {last.get('status')}: {last.get('error')}")
    else:
        text, status = rep.get("text") or "", rep.get("status") or "completed"
        if last and last.get("turnId") != rep.get("turnId") and last.get("status"):
            notes.append(f"the latest turn {last.get('status')} without a reply"
                         + (f": {last.get('error')}" if last.get("error") else ""))
    truncated = max_chars is not None and len(text) > max_chars
    return {
        "text": text[:max_chars] if truncated else text,
        "earlier_answers": list((rep or {}).get("earlierAnswers") or []),
        "truncated": truncated, "has_final_message": bool(rep and rep.get("text")),
        "turn_id": (rep or {}).get("turnId"), "turn_ref": turn_ref((rep or {}).get("turnId")),
        "delivery_id": None, "status": status, "source": "agy-turn-record",
        "note": "; ".join(notes) or None,
    }


def turn_events(store, owner, turn_id: str, *, limit: int | None = None) -> list[dict]:
    path = paths.turn_log_path(owner.worker_id, turn_id, store)
    try:
        with open(path, encoding="utf-8") as handle:
            lines = handle.readlines()
    except OSError:
        return []
    if limit is not None:
        lines = lines[-limit:]
    events = []
    for line in lines:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            events.append(value)
    return events


def peek_view(store, owner, *, limit: int = 400) -> dict:
    """State plus the latest turn's messages, tools and errors."""
    seen = observe(store, owner)
    record = seen["record"]
    turn_id = (seen["active_turn_id"] or seen["interrupted_turn_id"]
               or ((record.get("lastTurn") or {}).get("turnId")))
    items: list[dict] = []
    tools: dict[str, dict] = {}
    text_parts: list[str] = []

    def flush():
        text = "".join(text_parts).strip()
        text_parts.clear()
        if text:
            items.append({"kind": "agent", "text": text})

    for event in (turn_events(store, owner, turn_id, limit=limit) if turn_id else []):
        etype = event.get("type")
        if etype == "prompt-sent":
            flush()
            items.append({"kind": "user", "delivery_id": event.get("deliveryId"),
                          "prompt_kind": event.get("kind")})
        elif etype == "update":
            update = event.get("update") or {}
            kind = update.get("sessionUpdate")
            if kind == "agent_message_chunk":
                content = update.get("content") or {}
                if isinstance(content.get("text"), str):
                    text_parts.append(content["text"])
            elif kind in ("tool_call", "tool_call_update"):
                flush()
                call_id = update.get("toolCallId")
                entry = tools.get(call_id)
                if entry is None:
                    entry = {"kind": "tool", "tool_call_id": call_id,
                             "name": update.get("name"), "title": update.get("title")}
                    tools[call_id] = entry
                    items.append(entry)
                if update.get("status"):
                    entry["status"] = update["status"]
                raw = update.get("rawOutput")
                if isinstance(raw, dict) and "exit_code" in raw:
                    entry["exit_code"] = raw.get("exit_code")
        elif etype == "permission":
            items.append({"kind": "permission", "decision": event.get("decision"),
                          "title": event.get("title")})
        elif etype in ("turn-end",):
            flush()
            items.append({"kind": "turn-end", "status": event.get("status"),
                          "error": event.get("error")})
    flush()
    return {"record": record, "native_state": seen["native_state"],
            "active_turn_id": seen["active_turn_id"],
            "interrupted_turn_id": seen["interrupted_turn_id"],
            "turn_id": turn_id, "items": items}


# --- control -----------------------------------------------------------------

def control(store, owner, request: dict, *, timeout: float = CONTROL_TIMEOUT_S) -> dict:
    """One request to the running turn process; SessionUnavailable if none."""
    from ccx.rpc.transport import plan_transport
    path = os.fspath(plan_transport(store, target=owner.worker).final)
    payload = (json.dumps({**request, "workerId": owner.worker_id}) + "\n").encode("utf-8")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(timeout)
            conn.connect(path)
            conn.sendall(payload)
            data = b""
            while not data.endswith(b"\n"):
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
    except OSError as exc:
        raise SessionUnavailable(f"agy turn process unreachable: {exc}") from exc
    try:
        reply = json.loads(data.decode("utf-8"))
    except ValueError as exc:
        raise SessionUnavailable("agy turn process sent no reply") from exc
    if not isinstance(reply, dict) or reply.get("ok") is not True:
        raise SessionUnavailable(f"agy turn process refused: {(reply or {}).get('error')}")
    return reply


def stop(store, owner) -> dict:
    seen = observe(store, owner)
    if seen["native_state"] != "busy" or not turn_running(store, owner.worker_id):
        return {"requested": False, "accepted": False, "turn_id": None,
                "state": seen["native_state"], "reason": "no turn is running"}
    reply = control(store, owner, {"op": "stop"})
    return {"requested": True, "accepted": bool(reply.get("accepted")),
            "turn_id": reply.get("turnId"), "state": "busy", "reason": None}


def kill(store, owner, *, timeout: float = 15.0) -> dict:
    """Cancel a running turn, then end its agy process; mark the worker stopped."""
    seen = observe(store, owner)
    killed_turn = None
    if seen["native_state"] == "busy" and turn_running(store, owner.worker_id):
        try:
            reply = control(store, owner, {"op": "kill"})
            killed_turn = reply.get("turnId")
        except SessionUnavailable:
            pass
        deadline = time.monotonic() + timeout
        while turn_running(store, owner.worker_id) and time.monotonic() < deadline:
            time.sleep(_POLL_S)
        if turn_running(store, owner.worker_id):
            raise SessionUnavailable(
                f"agy turn for {owner.short} still running {timeout:g}s after kill")
    record = store.record(owner.worker)
    lifecycle = record.get("lifecycle") or {}
    if lifecycle.get("state") == "busy":
        _record_interrupted(store, owner, lifecycle.get("activeTurnId"))
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") or {}
    if lifecycle.get("state") != "dead":
        store.mutate_record(owner.worker, patches={
            "lifecycle.state": "dead", "lifecycle.since": _now_ms()},
            expect={"lifecycle.state": lifecycle.get("state")})
    return {"killed_turn_id": killed_turn, "state": "dead"}


def revive(store, owner) -> dict:
    """Promptless revival: agy keeps nothing running between turns."""
    record = store.record(owner.worker)
    lifecycle = record.get("lifecycle") or {}
    resumed = False
    if lifecycle.get("state") == "dead":
        store.mutate_record(owner.worker, patches={
            "lifecycle.state": "idle", "lifecycle.since": _now_ms()},
            expect={"lifecycle.state": "dead"})
        resumed = True
    seen = observe(store, owner)
    binding = seen["record"].get("agySession") or {}
    return {"session_id": binding.get("sessionId"), "state": seen["native_state"],
            "resumed": resumed}


def set_config(store, owner, key: str, value: str | None) -> dict:
    """Persist model or effort for the next turn (validated against agy)."""
    from ccx.agy.runtime import resolve_model
    if key not in ("model", "effort"):
        raise InvalidRequest("only model and effort can be set")
    record = store.record(owner.worker)
    args = dict(record.get("createArgs") or {})
    if key == "model":
        model, effort = resolve_model(value, None) if value is not None else (None, None)
        current_effort = args.get("effort")
        if value is not None and effort is None and current_effort is not None:
            # keep the effort if the new model offers it
            try:
                _, effort = resolve_model(model, current_effort)
            except InvalidRequest:
                effort = None
        patches = {"createArgs.model": model, "createArgs.effort": effort}
    else:
        if value is not None:
            resolve_model(args.get("model"), value)
        patches = {"createArgs.effort": value}
    updated = store.mutate_record(owner.worker, patches=patches)
    configured = updated.get("createArgs") or {}
    return {"model": configured.get("model"), "effort": configured.get("effort"),
            "applies": "next turn"}
