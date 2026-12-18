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
from ccx.agy.journal import Journal
from ccx.agy.turn import write_json_atomic
from ccx.errors import (
    DeliveryRejected, InvalidRequest, OperationConflict, SessionUnavailable,
    SteerIndeterminate,
)

ENGINE = "agy"
TURN_REF_PREFIX = "ccx-turn:agy:v1:"
CONTROL_TIMEOUT_S = 10.0
# A turn that just settled releases its lock right after writing the record.
LOCK_RETRY_S = 2.0
LAUNCH_TIMEOUT_S = 30.0
# A turn process still holding the lock this long after kill or shutdown
# asked it to end is ended by SIGKILL, if its recorded identity still matches.
FORCE_AFTER_S = 5.0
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
           store=None, before_turn=None) -> dict:
    """Record a new agy worker; start its first turn when given a prompt.

    No agy process runs until the first prompt: the session is created then.
    """
    from ccx.agy.runtime import agy_binary, resolve_model
    from ccx.store.identity import InvalidTarget, canonical_worker_id, mint_worker_id
    from ccx.store.records import spawned_by_from_env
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
    record = new_record(chosen, directory, name, create_args, fingerprint,
                        spawned_by=reservation.spawned_by)
    store.publish_first_record(reservation, record)
    worker = f"{ENGINE}:{chosen}"
    for directory_path in (paths.turns_dir(chosen, store), paths.deliveries_dir(chosen, store)):
        directory_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    result: dict[str, Any] = {"worker": worker, "worker_id": chosen, "engine": ENGINE,
                              "short": chosen[:8], "created": True, "turn": None}
    if prompt is not None:
        owner = store.resolve(worker)
        # e.g. a usage-cap check, which needs the published record
        options = before_turn(owner) if before_turn is not None else {}
        result["turn"] = start_turn(store, owner, prompt,
                                    delivery_id=delivery_id or "create:initial", **options)
    return result


def new_record(chosen, directory, name, create_args, fingerprint, *,
               spawned_by=None, fork_anchor=None) -> dict:
    from ccx.store.records import sanitize_name

    now = _now_ms()
    return {
        "schemaVersion": 2, "workerId": chosen, "short": chosen[:8],
        "engine": ENGINE, "name": sanitize_name(name) or f"agy-{chosen[:8]}",
        "cwd": directory, "createdAt": now,
        "fingerprintVersion": 2, "createSha256": fingerprint, "forkAnchor": fork_anchor,
        "createArgs": create_args, "native": {}, "agySession": None,
        "lifecycle": {"state": "idle", "since": now, "activeTurnId": None,
                      "lastError": None},
        "lastTurn": None, "lastReport": None, "lastTurnAt": None,
        "context": None, "resolvedModel": None,
        "stats": {"turns": 0, "inputTokens": 0, "outputTokens": 0},
        "recordRevision": 0, "terminalOnly": False,
        **({"spawnedBy": spawned_by} if spawned_by is not None else {}),
    }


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
        # Re-read both: the turn may have settled, or a new one started,
        # between the two looks.
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else {}
        native, active = lifecycle.get("state"), lifecycle.get("activeTurnId")
        if native == "busy" and not turn_running(store, owner.worker_id):
            interrupted = active
            native = "idle"
    return {"record": record, "native_state": native, "active_turn_id":
            None if interrupted else active, "interrupted_turn_id": interrupted,
            "store": store, "owner": owner}


def reap(store, owner, record: dict | None = None) -> bool:
    """Settle a busy record whose turn process is gone; True if it did.

    Never blocks: it takes the turn lock only if it is free and the record
    still names the same active turn. Reads call it so a dead turn gets its
    ``turn.ended`` without anyone sending or killing.
    """
    from ccx.store.root import RecordConflict
    record = record if record is not None else store.record(owner.worker)
    lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else {}
    if lifecycle.get("state") != "busy":
        return False
    fd = _open_lock(store, owner.worker_id, create=False)
    if fd is None:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        now = store.record(owner.worker).get("lifecycle") or {}
        if now.get("state") != "busy" or now.get("activeTurnId") != lifecycle.get("activeTurnId"):
            return False
        try:
            _record_interrupted(store, owner, now.get("activeTurnId"))
        except RecordConflict:
            return False
        return True
    finally:
        os.close(fd)


def reap_quietly(store, target) -> None:
    """``reap`` for read paths: a failure leaves the read as it was."""
    try:
        owner = target if hasattr(target, "worker_id") else store.resolve(target)
        if owner.engine == ENGINE:
            reap(store, owner)
    except Exception:
        pass


def turn_delivery_ids(store, owner, turn_id: str) -> list[str]:
    """The deliveries a turn carried: its start prompt, then any steers."""
    ids: list[str] = []
    try:
        with open(paths.turns_dir(owner.worker_id, store) / f"{turn_id}.start.json",
                  encoding="utf-8") as handle:
            start = json.load(handle)
        if isinstance(start, dict) and isinstance(start.get("deliveryId"), str):
            ids.append(start["deliveryId"])
    except (OSError, ValueError):
        pass
    try:
        with open(paths.turn_deliveries_path(owner.worker_id, turn_id, store),
                  encoding="utf-8") as handle:
            sent = json.load(handle).get("deliveryIds")
    except (OSError, ValueError, AttributeError):
        sent = None
    if not isinstance(sent, list):
        sent = _logged_delivery_ids(store, owner, turn_id)
    for delivery_id in sent:
        if _valid_delivery_id(delivery_id) and delivery_id not in ids:
            ids.append(delivery_id)
    return ids


def _logged_delivery_ids(store, owner, turn_id: str) -> list[str]:
    """The prompts a turn's log says it sent; only when its sidecar is lost.

    Streams the log line by line and parses only ``prompt-sent`` lines.
    """
    ids: list[str] = []
    try:
        with open(paths.turn_log_path(owner.worker_id, turn_id, store), "rb") as handle:
            for line in handle:
                if b'"prompt-sent"' not in line:
                    continue
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if isinstance(event, dict) and event.get("type") == "prompt-sent":
                    ids.append(event.get("deliveryId"))
    except OSError:
        pass
    return ids


def _settle_lost_deliveries(store, owner, turn_id: str) -> list[dict]:
    """A dead turn's deliveries: never written is not delivered, written is unknown."""
    settled = []
    for delivery_id in turn_delivery_ids(store, owner, turn_id):
        doc = read_delivery(store, owner, delivery_id)
        if doc is None or doc.get("turnId") != turn_id:
            continue
        status = {"queued": "not-delivered", "sent": "unknown"}.get(doc.get("status"))
        if status is not None:
            doc.update(status=status, updatedAtMs=_now_ms())
            write_json_atomic(paths.delivery_path(owner.worker_id, delivery_id, store), doc)
        settled.append({"deliveryId": delivery_id, "status": doc.get("status")})
    return settled


def _read_start(store, owner, turn_id: str) -> dict:
    try:
        with open(paths.turns_dir(owner.worker_id, store) / f"{turn_id}.start.json",
                  encoding="utf-8") as handle:
            value = json.load(handle)
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _record_interrupted(store, owner, turn_id: str | None) -> None:
    """A writer holding the lock found a busy record: settle the dead turn.

    A question this turn was answering stays while its prompt never reached
    agy; if the prompt may have, the question is dropped as ``unknown``.
    """
    now = _now_ms()
    error = "the turn process exited without settling the turn"
    record = store.record(owner.worker)
    patches: dict[str, Any] = {
        "lifecycle.state": "idle", "lifecycle.since": now,
        "lifecycle.activeTurnId": None, "lifecycle.lastError": error,
        "lifecycle.turnPid": None, "lifecycle.turnStart": None,
    }
    deliveries: list[dict] = []
    resolved = None
    answers = None
    kind = "prompt"
    if turn_id:
        deliveries = _settle_lost_deliveries(store, owner, turn_id)
        start = _read_start(store, owner, turn_id)
        kind = start.get("kind") or "prompt"
        answers = start.get("answers") if isinstance(start.get("answers"), dict) else None
        patches["lastTurn"] = {
            "turnId": turn_id, "kind": kind, "status": "interrupted", "completedAtMs": now,
            "error": error, "deliveries": deliveries,
        }
        if kind != "compact":  # a compact keeps the last reply and its time
            patches["lastTurnAt"] = now
            patches["lastReport"] = {"turnId": turn_id, "completedAt": now,
                                     "status": "interrupted", "text": "",
                                     "earlierAnswers": []}
        question = record.get("pendingQuestion") or (answers or {}).get("question")
        if answers is not None and isinstance(question, dict):
            first = next((row["status"] for row in deliveries
                          if row["deliveryId"] == start.get("deliveryId")), None)
            if first in (None, "queued", "not-delivered"):
                patches.update({"lifecycle.state": "waiting", "pendingQuestion": question})
            elif record.get("pendingQuestion"):
                patches["pendingQuestion"] = None
                resolved = "unknown"
    events = Journal(store, owner.worker_id)
    events.record({"type": "turn-end", "turn_id": turn_id, "ts_ms": now,
                   "status": "interrupted", "usage": None})
    store.mutate_record(owner.worker, patches=patches,
                        expect={"lifecycle.state": "busy",
                                "lifecycle.activeTurnId": turn_id})
    if turn_id and "lastReport" in patches:
        try:
            write_json_atomic(paths.turn_report_path(owner.worker_id, turn_id, store),
                              {**patches["lastReport"], "error": error})
        except OSError:
            pass
    # Events after the record, so a reader reacting to them finds it settled.
    for delivery in deliveries:
        events.event("delivery_changed", turn_id=turn_id,
                     delivery_id=delivery["deliveryId"], status=delivery["status"])
    if resolved is not None:
        events.event("input_resolved", turn_id=turn_id, request_id=answers.get("requestId"),
                     request_kind="question", decision=resolved)
    if kind == "compact":
        events.event("compact_ended", turn_id=turn_id, outcome="unknown")
    else:
        events.event("turn_ended", turn_id=turn_id, outcome="interrupted",
                      status="interrupted", error=error)
    events.event("state", **{"from": "busy", "to": patches["lifecycle.state"]})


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
    env["CCX_ROOT"] = str(constants.CCX_ROOT)
    return env


def _take_lock(store, owner, lock_fd: int) -> bool:
    """Take the worker's turn lock; wait briefly unless the record says busy."""
    deadline = time.monotonic() + LOCK_RETRY_S
    while True:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            pass
        lifecycle = store.record(owner.worker).get("lifecycle") or {}
        if lifecycle.get("state") == "busy" or time.monotonic() >= deadline:
            return False
        time.sleep(0.05)


def _duplicate(doc: dict) -> dict:
    return {**_public_delivery(doc), "duplicate": True,
            "turn_ref": turn_ref(doc.get("turnId"))}


def _delivery_unknown(owner, delivery_id: str, state: str) -> DeliveryRejected:
    return DeliveryRejected(
        f"delivery {delivery_id} may have reached agy before its turn was "
        "lost; it is not sent twice. Check the worker, then send with a "
        "new delivery id",
        short=owner.short, reason="delivery_unknown", state=state,
        refusal="delivery_unknown", delivery_id=delivery_id,
        delivery_status="unknown")


def start_turn(store, owner, text: str, *, delivery_id: str | None = None,
               kind: str = "prompt", caps: dict | None = None,
               cap_group: str | None = None,
               answers_request_id: str | None = None,
               answer_text: str | None = None, require_first: bool = False) -> dict:
    """Start one turn for an idle worker, or report this delivery if it exists.

    Refused while another turn runs. Under the worker's lock: a delivery id
    already used for this text is reported, not sent again, unless it provably
    never reached agy (``queued`` or ``not-delivered``), when it starts now; one
    that may have reached agy and was lost (``unknown``) is refused. The prompt
    text goes to the delivery file, never to argv or the environment.

    A worker waiting on a question takes any prompt as its answer and the
    question is cleared; ``answers_request_id`` (from ``answer``) must name
    that question. A compact is refused there: it would answer the question.
    ``answer_text`` is the answer alone, kept for readers of the conversation
    (the prompt itself names each question).
    """
    if not isinstance(text, str) or not text.strip():
        raise InvalidRequest("prompt text is required")
    delivery_id = delivery_id or str(uuid.uuid4())
    if not _valid_delivery_id(delivery_id):
        raise InvalidRequest("delivery_id is missing or unsafe")
    worker_id = owner.worker_id
    for directory_path in (paths.turns_dir(worker_id, store), paths.deliveries_dir(worker_id, store)):
        directory_path.mkdir(mode=0o700, parents=True, exist_ok=True)

    def same_text(doc):
        if doc.get("textSha256") != _text_sha(text):
            raise OperationConflict(
                f"delivery_id {delivery_id} was already used for a different prompt",
                short=owner.short, reason="delivery_id_reused")
        return doc

    lock_fd = _open_lock(store, worker_id, create=True)
    try:
        if not _take_lock(store, owner, lock_fd):
            existing = read_delivery(store, owner, delivery_id)
            active = (store.record(owner.worker).get("lifecycle") or {}).get("activeTurnId")
            if existing is not None and (
                    same_text(existing).get("turnId") == active
                    or existing.get("status") not in ("queued", "not-delivered", "sent", "unknown")):
                return _duplicate(existing)  # the running turn's, or long settled
            if existing is not None and existing.get("status") in ("sent", "unknown"):
                # It may have reached agy in a lost turn: "rejected" must
                # always mean nothing of this id reached agy.
                raise _delivery_unknown(owner, delivery_id, "busy")
            raise DeliveryRejected(
                f"agy worker {owner.short} is busy; steer it, or wait and send again",
                short=owner.short, reason="busy", state="busy", refusal="busy",
                delivery_id=delivery_id, delivery_status="rejected")
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") or {}
        if lifecycle.get("state") == "busy":
            _record_interrupted(store, owner, lifecycle.get("activeTurnId"))
            record = store.record(owner.worker)
            lifecycle = record.get("lifecycle") or {}
        existing = read_delivery(store, owner, delivery_id)
        if existing is not None:
            status = same_text(existing).get("status")
            if status in ("sent", "unknown"):
                raise _delivery_unknown(owner, delivery_id, "idle")
            if status not in ("queued", "not-delivered"):
                return _duplicate(existing)
        previous_state = lifecycle.get("state")
        if require_first:
            last_turn = record.get("lastTurn") or {}
            if previous_state == "waiting" or (
                last_turn and last_turn.get("turnId") != (existing or {}).get("turnId")
            ):
                raise OperationConflict(
                    "Cannot deliver the fork's initial prompt after another turn",
                    short=owner.short, reason="initial_delivery_conflict",
                    worker_id=worker_id)
        if kind == "compact" and previous_state == "waiting":
            # Any prompt to a waiting worker is taken as the answer.
            raise DeliveryRejected(
                f"agy worker {owner.short} is waiting on a question; answer the "
                "question first", short=owner.short, reason="waiting", state="waiting",
                refusal="waiting", delivery_id=delivery_id, delivery_status="rejected")
        question = record.get("pendingQuestion") if previous_state == "waiting" else None
        question = question if isinstance(question, dict) else None
        if answers_request_id is not None and (
                question is None or question.get("requestId") != answers_request_id):
            raise DeliveryRejected(
                f"agy worker {owner.short} is not waiting on question "
                f"{answers_request_id}; nothing was sent",
                short=owner.short, reason="stale_request", state=previous_state,
                refusal="stale_request", delivery_id=delivery_id,
                delivery_status="rejected")
        turn_id = str(uuid.uuid4())
        now = _now_ms()
        delivery = {
            "deliveryId": delivery_id, "turnId": turn_id, "kind": kind,
            "text": text, "textSha256": _text_sha(text),
            "status": "queued", "createdAtMs": now,
            **({"previousTurnIds": [*(existing.get("previousTurnIds") or []),
                                    existing.get("turnId")]} if existing else {}),
        }
        write_json_atomic(paths.delivery_path(worker_id, delivery_id, store), delivery)
        write_json_atomic(paths.turns_dir(worker_id, store) / f"{turn_id}.start.json",
                          {"turnId": turn_id, "deliveryId": delivery_id, "kind": kind,
                           "createdAtMs": now, "fromState": previous_state,
                           # The question stays recorded until this prompt is
                           # written to agy; every settle path can restore it.
                           **({"answers": {"requestId": question.get("requestId"),
                                           "freeText": answers_request_id is None,
                                           "question": question,
                                           **({"text": answer_text}
                                              if answer_text is not None else {})}}
                              if question else {}),
                           **({"caps": caps, "capGroup": cap_group} if caps else {})})
        from ccx.store.root import RecordConflict
        try:
            store.mutate_record(
                owner.worker,
                patches={"lifecycle.state": "busy", "lifecycle.since": now,
                         "lifecycle.activeTurnId": turn_id, "lifecycle.lastError": None,
                         "lifecycle.turnPid": None, "lifecycle.turnStart": None},
                expect={"lifecycle.state": previous_state})
        except RecordConflict as exc:
            delivery.update(status="not-delivered", updatedAtMs=_now_ms())
            write_json_atomic(paths.delivery_path(worker_id, delivery_id, store), delivery)
            raise OperationConflict(
                f"agy worker {owner.short} changed while the turn was starting; "
                f"nothing was sent, send again: {exc}",
                short=owner.short, reason="record_conflict") from exc
        failure = _launch(store, owner, turn_id, lock_fd)
        if failure is not None:
            # The turn never ran, and we still hold the lock: undo it.
            store.mutate_record(owner.worker, patches={
                "lifecycle.state": previous_state or "idle", "lifecycle.since": _now_ms(),
                "lifecycle.activeTurnId": None, "lifecycle.lastError": failure},
                expect={"lifecycle.activeTurnId": turn_id})
            delivery.update(status="not-delivered", updatedAtMs=_now_ms())
            write_json_atomic(paths.delivery_path(worker_id, delivery_id, store), delivery)
            raise SessionUnavailable(failure)
    finally:
        os.close(lock_fd)
    return {**_public_delivery(delivery), "duplicate": False, "turn_ref": turn_ref(turn_id)}


def _launch(store, owner, turn_id: str, lock_fd: int) -> str | None:
    """Start the turn process; None once it has detached with the lock."""
    log = open(paths.process_log_path(owner.worker_id, store), "ab")
    try:
        process = subprocess.Popen(
            _turn_process_argv(store, owner, turn_id, lock_fd),
            stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            env=_turn_process_env(), cwd="/", start_new_session=True,
            pass_fds=(lock_fd,),
        )
    except OSError as exc:
        return f"could not start the agy turn process: {exc}"
    finally:
        log.close()
    try:
        # The first process exits as soon as the turn has forked away.
        code = process.wait(LAUNCH_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        return None  # slow to start, but it holds the lock: let it run
    if code != 0:
        return (f"the agy turn process failed to start (exit {code}); see "
                f"{paths.process_log_path(owner.worker_id, store)}")
    return None


# --- wait --------------------------------------------------------------------

def wait_turn(store, owner, *, turn_id: str | None = None,
              timeout: float | None = None) -> dict:
    """Until the worker is not busy, or (given ``turn_id``) that turn is not
    the running one: settled, interrupted, or never this worker's active turn."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        reap_quietly(store, owner)
        seen = observe(store, owner)
        if turn_id is not None:
            if seen["active_turn_id"] != turn_id:
                return {**seen, "timed_out": False}
        elif seen["native_state"] != "busy":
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
            "kind": last.get("kind") or "prompt",
            "status": last.get("status"), "error": last.get("error"),
            "stop_reason": last.get("stopReason"),
            "completed_at_ms": last.get("completedAtMs"),
            "deliveries": last.get("deliveries")}


def turn_result(seen: dict, turn_id: str) -> dict:
    """One turn's outcome and reply; an older turn's from its stored report."""
    record = seen["record"]
    last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else {}
    rep = record.get("lastReport") if isinstance(record.get("lastReport"), dict) else {}
    if seen.get("interrupted_turn_id") == turn_id:
        return {"latest": True, "status": "interrupted", "reply": None,
                "error": "the turn process exited without settling the turn"}
    if last.get("turnId") != turn_id:
        older = None
        if seen.get("store") is not None:
            older = turn_report(seen["store"], seen["owner"], turn_id)
        older = older or {}
        return {"latest": False, "status": older.get("status"), "reply": older.get("text"),
                "error": older.get("error")}
    reply = rep.get("text") if rep.get("turnId") == turn_id else None
    return {"latest": True, "status": last.get("status"), "error": last.get("error"),
            "reply": reply}


def turn_report(store, owner, turn_id: str) -> dict | None:
    """A settled turn's stored reply, or None if it has none."""
    try:
        with open(paths.turn_report_path(owner.worker_id, turn_id, store),
                  encoding="utf-8") as handle:
            value = json.load(handle)
    except (OSError, ValueError, InvalidRequest):
        return None
    return value if isinstance(value, dict) and value.get("turnId") == turn_id else None


# --- reads -------------------------------------------------------------------

def report(store, owner, *, max_chars: int | None = None,
           turn_ref_value: str | None = None) -> dict:
    seen = observe(store, owner)
    record = seen["record"]
    rep = record.get("lastReport") if isinstance(record.get("lastReport"), dict) else None
    last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else None
    notes = []
    if turn_ref_value is not None:
        wanted = turn_ref_value.removeprefix(TURN_REF_PREFIX)
        if not rep or rep.get("turnId") != wanted:
            rep = turn_report(store, owner, wanted)
            if rep is None:
                raise InvalidRequest(f"agy worker {owner.short} has no stored reply for "
                                     f"turn {turn_ref_value}")
            last = None  # an older turn: the latest turn's state is not its note
            seen = {**seen, "native_state": None, "interrupted_turn_id": None}
            if rep.get("error") and rep.get("status") != "completed":
                notes.append(f"turn {rep.get('status')}: {rep.get('error')}")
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
        if (last and last.get("turnId") != rep.get("turnId") and last.get("status")
                and last.get("kind") != "compact"):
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
    """The last whole lines of a turn's log (a bounded tail, never the whole file)."""
    from ccx.agy.journal import turn_tail
    events = turn_tail(store, owner, turn_id)
    return events[-limit:] if limit is not None else events


def _peek_events(store, owner, turn_id: str, limit: int) -> tuple[list[dict], dict | None]:
    """A bounded tail of the turn log, and a ``truncated`` item if it is partial."""
    from ccx.agy import journal
    events, skipped = journal.turn_tail(store, owner, turn_id, with_skipped=True,
                                        max_bytes=journal.TURN_TAIL_BYTES)
    dropped = max(0, len(events) - limit)
    events = events[dropped:]
    if not skipped and not dropped:
        return events, None
    return events, {"kind": "truncated", "skipped_bytes": skipped,
                    "skipped_events": dropped or None}


def peek_view(store, owner, *, limit: int = 400) -> dict:
    """State plus the latest turn's messages, tools and errors."""
    reap_quietly(store, owner)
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

    events, truncated = _peek_events(store, owner, turn_id, limit) if turn_id else ([], None)
    if truncated is not None:
        items.append(truncated)  # earlier output of this turn is not shown
    for event in events:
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
    """One request to the running turn process; SessionUnavailable if none.

    A turn binds its socket first thing, but a just-started one may not have
    yet: retry the connection until ``timeout`` while its lock is held.
    """
    from ccx.rpc.transport import plan_transport
    path = os.fspath(plan_transport(store, target=owner.worker).final)
    payload = (json.dumps({**request, "workerId": owner.worker_id}) + "\n").encode("utf-8")
    deadline = time.monotonic() + timeout
    while True:
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                conn.settimeout(max(1.0, deadline - time.monotonic()))
                conn.connect(path)
                conn.sendall(payload)
                data = b""
                while not data.endswith(b"\n"):
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
            break
        except (FileNotFoundError, ConnectionRefusedError) as exc:
            if time.monotonic() >= deadline or not turn_running(store, owner.worker_id):
                raise SessionUnavailable(f"agy turn process unreachable: {exc}") from exc
            time.sleep(0.05)
        except OSError as exc:
            raise SessionUnavailable(f"agy turn process unreachable: {exc}") from exc
    try:
        reply = json.loads(data.decode("utf-8"))
    except ValueError as exc:
        raise SessionUnavailable("agy turn process sent no reply") from exc
    if not isinstance(reply, dict) or reply.get("ok") is not True:
        raise SessionUnavailable(f"agy turn process refused: {(reply or {}).get('error')}")
    return reply


STEER_TIMEOUT_S = 60.0


def steer(store, owner, text: str, *, delivery_id: str | None = None,
          timeout: float | None = None) -> dict:
    """Add ``text`` to the running turn (a second ``session/prompt``).

    agy merges it into the turn: the earlier prompt resolves as superseded
    and the turn goes on with both. A turn still starting holds the steer
    until its prompt is out. Refused when no turn is running.
    """
    if not isinstance(text, str) or not text.strip():
        raise InvalidRequest("steer text is required")
    delivery_id = delivery_id or str(uuid.uuid4())
    if not _valid_delivery_id(delivery_id):
        raise InvalidRequest("delivery_id is missing or unsafe")

    def accepted(status):
        return status not in ("queued", "not-delivered", "error")

    existing = read_delivery(store, owner, delivery_id)
    if existing is not None:
        if existing.get("textSha256") != _text_sha(text):
            raise OperationConflict(
                f"delivery_id {delivery_id} was already used for a different prompt",
                short=owner.short, reason="delivery_id_reused")
        return {**_duplicate(existing), "accepted": accepted(existing.get("status"))}
    deadline = time.monotonic() + (STEER_TIMEOUT_S if timeout is None else timeout)
    reason = "no turn is running"
    while turn_running(store, owner.worker_id):
        try:
            reply = control(store, owner, {
                "op": "steer", "deliveryId": delivery_id, "text": text,
                "waitS": max(0.0, min(5.0, deadline - time.monotonic()))},
                timeout=max(1.0, min(CONTROL_TIMEOUT_S, deadline - time.monotonic() + 5)))
        except SessionUnavailable as error:
            doc = read_delivery(store, owner, delivery_id)
            if doc is not None and doc.get("status") in ("sent", "unknown"):
                raise SteerIndeterminate(
                    f"steer {delivery_id} may have reached agy, but its turn did not "
                    f"confirm it ({error}); check it with the same delivery id, never "
                    "a new one", short=owner.short, state="busy",
                    delivery_id=delivery_id, delivery_status="unknown") from error
            if doc is None and turn_running(store, owner.worker_id) \
                    and time.monotonic() < deadline:
                time.sleep(_POLL_S)
                continue
            reason = "the turn ended"
            break
        if reply.get("accepted"):
            doc = read_delivery(store, owner, delivery_id) or {
                "deliveryId": delivery_id, "turnId": reply.get("turnId"),
                "kind": "steer", "status": "sent"}
            return {**_public_delivery(doc), "duplicate": bool(reply.get("duplicate")),
                    "accepted": True, "turn_ref": turn_ref(reply.get("turnId"))}
        if reply.get("duplicate"):
            doc = read_delivery(store, owner, delivery_id) or {"deliveryId": delivery_id}
            return {**_duplicate(doc), "accepted": False}
        if reply.get("retry") and time.monotonic() < deadline:
            continue
        reason = reply.get("reason") or "the turn is ending"
        break
    state = observe(store, owner)["native_state"]
    raise DeliveryRejected(
        f"agy worker {owner.short}: {reason}; nothing was steered. Send it as a new "
        "turn once the worker is idle", short=owner.short,
        reason="not_busy", state=state, refusal="not-busy",
        delivery_id=delivery_id, delivery_status="not-delivered")


def delivery_status(store, owner, delivery_id: str) -> dict:
    """A delivery's recorded status; a running turn reports it live."""
    from ccx.errors import SessionNotFound
    doc = read_delivery(store, owner, delivery_id)
    if doc is None:
        raise SessionNotFound(f"no delivery {delivery_id!r} for agy worker {owner.short}",
                              short=owner.short)
    status = doc.get("status")
    seen = observe(store, owner)
    if doc.get("turnId") == seen["interrupted_turn_id"]:
        # The turn died; the next writer records it. Never-written is safe.
        status = {"queued": "not-delivered", "sent": "unknown"}.get(status, status)
    elif doc.get("turnId") == seen["active_turn_id"]:
        try:
            live = control(store, owner, {"op": "status"}, timeout=2)
            status = ((live.get("deliveries") or {}).get(delivery_id) or {}).get(
                "status", status)
        except SessionUnavailable:
            pass
    return {**_public_delivery(doc), "status": status,
            "turn_ref": turn_ref(doc.get("turnId")),
            "settled": doc.get("turnId") not in (seen["active_turn_id"], None),
            "state": seen["native_state"]}


def force_end_turn(store, owner) -> bool:
    """SIGKILL the turn process, only while it still holds the worker's lock
    and its recorded pid and start time still match; True if signalled.

    agy then sees its stdin close and exits.
    """
    import signal
    from ccx.store.liveness import owned_process
    lifecycle = store.record(owner.worker).get("lifecycle") or {}
    pid, start = lifecycle.get("turnPid"), lifecycle.get("turnStart")
    if (lifecycle.get("state") != "busy" or type(pid) is not int or pid <= 1 or not start
            or not turn_running(store, owner.worker_id)
            or owned_process(pid, start) != "alive"):
        return False
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        return False
    return True


def _end_turn(store, owner, op: str, timeout: float) -> str | None:
    """Ask the turn to end, force it after FORCE_AFTER_S; the turn id asked."""
    started = time.monotonic()
    deadline = started + timeout
    force_at = started + min(FORCE_AFTER_S, timeout / 2)
    turn_id = None
    try:
        reply = control(store, owner, {"op": op},
                        timeout=max(0.5, min(CONTROL_TIMEOUT_S, force_at - started)))
        turn_id = reply.get("turnId")
    except SessionUnavailable:
        pass
    forced = False
    while turn_running(store, owner.worker_id) and time.monotonic() < deadline:
        if not forced and time.monotonic() >= force_at:
            forced = True
            force_end_turn(store, owner)
        time.sleep(_POLL_S)
    return turn_id


def end_turn_for_shutdown(store, owner, *, timeout: float = 15.0) -> str:
    """End a running turn (cancel, then end agy) without stopping the worker."""
    if not turn_running(store, owner.worker_id):
        return "idle"
    _end_turn(store, owner, "shutdown", timeout)
    reap(store, owner)  # a forced end leaves the record busy: settle it
    if turn_running(store, owner.worker_id):
        raise SessionUnavailable(
            f"agy turn for {owner.short} still running {timeout:g}s after shutdown")
    return "ended-turn"


def stop(store, owner) -> dict:
    seen = observe(store, owner)
    if seen["native_state"] != "busy" or not turn_running(store, owner.worker_id):
        return {"requested": False, "accepted": False, "turn_id": None,
                "state": seen["native_state"], "reason": "no turn is running"}
    try:
        reply = control(store, owner, {"op": "stop"})
    except SessionUnavailable:
        # The settled record is written just before the lock is let go.
        after = observe(store, owner)
        if after["native_state"] == "busy" and \
                after["active_turn_id"] == seen["active_turn_id"]:
            raise
        # The turn settled on its own meanwhile.
        return {"requested": False, "accepted": False, "turn_id": None,
                "state": observe(store, owner)["native_state"],
                "reason": "no turn is running"}
    return {"requested": True, "accepted": bool(reply.get("accepted")),
            "turn_id": reply.get("turnId"), "state": "busy", "reason": None}


def kill(store, owner, *, timeout: float = 15.0) -> dict:
    """Cancel a running turn, then end its agy process; mark the worker stopped.

    Writes only while holding the worker's turn lock, as a send does, so it
    can never settle a turn that is still running.
    """
    deadline = time.monotonic() + timeout
    killed_turn = None
    asked: set = set()
    lock_fd = _open_lock(store, owner.worker_id, create=True)
    try:
        while True:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                pass
            if time.monotonic() >= deadline:
                raise SessionUnavailable(
                    f"agy turn for {owner.short} still running {timeout:g}s after kill")
            lifecycle = store.record(owner.worker).get("lifecycle") or {}
            active = lifecycle.get("activeTurnId")
            if lifecycle.get("state") == "busy" and active not in asked:
                asked.add(active)  # once per turn, forced if it doesn't end
                killed_turn = killed_turn or _end_turn(
                    store, owner, "kill", max(1.0, deadline - time.monotonic())) or active
                continue
            time.sleep(_POLL_S)
        record = store.record(owner.worker)
        lifecycle = record.get("lifecycle") or {}
        if lifecycle.get("state") == "busy":
            _record_interrupted(store, owner, lifecycle.get("activeTurnId"))
            lifecycle = store.record(owner.worker).get("lifecycle") or {}
        if lifecycle.get("state") != "dead":
            record = store.record(owner.worker)
            question = record.get("pendingQuestion")
            store.mutate_record(owner.worker, patches={
                "lifecycle.state": "dead", "lifecycle.since": _now_ms(),
                "pendingQuestion": None},
                expect={"lifecycle.state": lifecycle.get("state")})
            events = Journal(store, owner.worker_id)
            if isinstance(question, dict):  # a stopped worker keeps no question
                events.event("input_resolved", turn_id=question.get("turnId"),
                             request_id=question.get("requestId"),
                             request_kind="question", decision="cancelled")
            events.event("state", **{"from": lifecycle.get("state"), "to": "dead"})
    finally:
        os.close(lock_fd)
    return {"killed_turn_id": killed_turn, "state": "dead"}


def revive(store, owner) -> dict:
    """Promptless revival: agy keeps nothing running between turns.

    Writes only under the worker's turn lock, as every journal writer does.
    """
    resumed = False
    lock_fd = _open_lock(store, owner.worker_id, create=True)
    try:
        if _take_lock(store, owner, lock_fd):
            lifecycle = store.record(owner.worker).get("lifecycle") or {}
            if lifecycle.get("state") == "dead":
                store.mutate_record(owner.worker, patches={
                    "lifecycle.state": "idle", "lifecycle.since": _now_ms()},
                    expect={"lifecycle.state": "dead"})
                Journal(store, owner.worker_id).event("state", **{"from": "dead", "to": "idle"})
                resumed = True
    finally:
        os.close(lock_fd)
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
        if effort is None and current_effort is not None:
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
