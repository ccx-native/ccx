"""Python client for agy (Antigravity CLI) workers.

``WorkerClient`` routes agy handles here; it can also be used directly. Results
use the same public field names as the Claude and Codex workers.
"""

from __future__ import annotations

import time

from ccx.agy import worker as aw
from ccx.errors import (
    BudgetStopped, CapabilityUnsupported, CompactFailed, CompactIndeterminate,
    InvalidRequest, SessionUnavailable, SessionWaiting, TurnIncomplete,
)
from ccx.store.worker_state import normalize_native_state

ENGINE = "agy"


def unsupported(operation: str, worker: str | None = None) -> CapabilityUnsupported:
    """The one refusal every unsupported agy operation raises."""
    short = worker.split(":", 1)[-1][:8] if isinstance(worker, str) else None
    return CapabilityUnsupported(
        f"{operation} is not supported for agy workers", short=short,
        engine=ENGINE, capability=operation)


def context_view(record: dict) -> dict:
    """Carried context from the last ``usage_update`` agy reported."""
    block = record.get("context") if isinstance(record.get("context"), dict) else None
    last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else {}
    if block is None or block.get("tokens_used") is None:
        return {"tokens_used": None, "window_size": None, "percent_used": None,
                "as_of_turn_ref": None, "as_of_ms": None, "reason": "no-signal"}
    settled = block.get("state") == "idle"
    return {"tokens_used": block.get("tokens_used"),
            "window_size": block.get("window_size"),
            "percent_used": block.get("percent_used"),
            "as_of_turn_ref": aw.turn_ref(last.get("turnId")) if settled else None,
            "as_of_ms": block.get("as_of_ms"), "reason": None}


def pending_input(record: dict) -> dict | None:
    """A waiting worker's question, in the shape Claude's questions use."""
    question = record.get("pendingQuestion")
    lifecycle = record.get("lifecycle") if isinstance(record.get("lifecycle"), dict) else {}
    if lifecycle.get("state") != "waiting" or not isinstance(question, dict):
        return None
    questions = [{"question": entry.get("question"), "header": None,
                  "options": [{"label": label, "description": None}
                              for label in entry.get("options") or []],
                  "multiSelect": bool(entry.get("is_multi_select"))}
                 for entry in question.get("questions") or [] if isinstance(entry, dict)]
    return {"kind": "question", "request_id": question.get("requestId"),
            "tool": "ask_question", "message": question.get("text"),
            "questions": questions, "turn_ref": aw.turn_ref(question.get("turnId")),
            "native": dict(question)}


class AgyClient:
    """Operations on agy workers. Targets are handles, UUIDs or result dicts."""

    def __init__(self, store=None):
        if store is None:
            store = aw._store()
        self._store = store

    # --- identity ------------------------------------------------------------

    def _owner(self, worker):
        if isinstance(worker, dict):
            worker = worker.get("worker")
        if not isinstance(worker, str):
            raise InvalidRequest("worker must be a handle string or result dict")
        return aw.owner_of(self._store, worker)

    @staticmethod
    def _ids(owner) -> dict:
        return {"worker": owner.worker, "worker_id": owner.worker_id,
                "engine": ENGINE, "short": owner.short}

    # --- create / send -------------------------------------------------------

    def create(self, *, cwd: str, name: str | None = None, model: str | None = None,
               effort: str | None = None, prompt: str | None = None,
               worker_id: str | None = None, wait: bool = False,
               timeout: float | None = None, delivery_id: str | None = None,
               caps: dict | None = None) -> dict:
        if wait and prompt is None:
            raise InvalidRequest("waiting for creation needs a prompt")
        options = {}
        if caps is not None:
            if prompt is None:
                raise InvalidRequest("usage caps apply to a turn; give a prompt")
            from ccx.agy.runtime import resolve_model
            options = self._cap_options(resolve_model(model, effort)[0], caps, None)
        raw = aw.create(cwd=cwd, name=name, model=model, effort=effort,
                        worker_id=worker_id, prompt=prompt, delivery_id=delivery_id,
                        store=self._store, before_turn=lambda owner: options)
        owner = self._store.resolve(raw["worker"])
        turn = raw.get("turn")
        reply = report = None
        if wait and turn:
            seen = self._wait_turn(owner, turn["turnId"], timeout)
            result = aw.turn_result(seen, turn["turnId"])
            report = self.report(owner.worker) if result["latest"] else None
            reply = result["reply"] if result["status"] == "completed" else None
            if result["status"] == "budget-stopped":
                raise BudgetStopped(result["error"] or "usage cap reached",
                                    short=owner.short, reason=result["error"], phase="turn")
        seen = aw.observe(self._store, owner)
        return {**self._ids(owner), "state": normalize_native_state(seen["native_state"]),
                "native_state": seen["native_state"], "report": report, "reply": reply,
                "created": True, "reconciled": False,
                "delivery_id": turn["deliveryId"] if turn else None,
                "delivery_status": turn["status"] if turn else None,
                "turn_ref": turn.get("turn_ref") if turn else None,
                "notification": None}

    def fork(self, worker, *, worker_id: str | None = None, name: str | None = None,
             model: str | None = None, effort: str | None = None, prompt: str | None = None,
             wait: bool = False, timeout: float | None = None, caps: dict | None = None) -> dict:
        """Create an independent native session from a settled worker."""
        from math import isfinite
        from ccx.agy.forking import fork
        from ccx.store.identity import IdentityError, UnknownWorker
        from ccx.store.root import GenerationError
        from ccx.errors import worker_not_found
        from ccx.workers import _public_created_result

        target = worker.get("worker") if isinstance(worker, dict) else worker
        if timeout is not None and (
            type(timeout) not in (int, float) or not isfinite(timeout) or timeout <= 0
        ):
            raise InvalidRequest("fork timeout must be positive finite seconds or None")
        deadline = time.monotonic() + timeout if timeout is not None else None
        try:
            raw = fork(self._store, target, worker_id=worker_id, name=name, model=model,
                       effort=effort, prompt=prompt, wait=wait, caps=caps, deadline=deadline)
        except UnknownWorker as exc:
            raise worker_not_found(target) from exc
        except IdentityError as exc:
            raise InvalidRequest(f"fork: invalid full-UUID worker: {exc}") from exc
        except (GenerationError, OSError) as exc:
            raise SessionUnavailable(f"Antigravity fork unavailable: {exc}") from exc
        return _public_created_result(self._store, raw, fork=True)

    def send(self, worker, text: str, *, wait: bool = True,
             timeout: float | None = None, delivery_id: str | None = None,
             caps: dict | None = None) -> dict:
        owner = self._owner(worker)
        options = self._cap_options(None, caps, owner) if caps is not None else {}
        turn = aw.start_turn(self._store, owner, text, delivery_id=delivery_id, **options)
        return self._send_result(owner, turn, wait, timeout)

    def answer(self, worker, text: str | None = None, *, request_id: str | None = None,
               options: list[tuple[int, str]] | None = None,
               text_answers: list[tuple[int, str]] | None = None,
               wait: bool = False, timeout: float | None = None,
               delivery_id: str | None = None) -> dict:
        """Answer the question the worker is waiting on, as a new turn.

        agy's question tool is over by the time its turn settles, so the
        answer goes as a self-contained prompt naming each question. A plain
        ``send`` to a waiting worker is taken as a free-text answer.
        """
        from ccx.errors import DeliveryRejected
        from ccx.ops.semantics import question_answer_map, question_answer_message
        owner = self._owner(worker)
        record = self._store.record(owner.worker)
        pending = pending_input(record)
        if pending is None:
            state = (record.get("lifecycle") or {}).get("state")
            raise DeliveryRejected(f"no pending question found for {owner.short}",
                                   short=owner.short, reason="no_pending_input", state=state)
        if request_id is not None and request_id != pending["request_id"]:
            raise DeliveryRejected(
                f"answer rejected: stale_request (expected {request_id!r}, "
                f"pending {pending['request_id']!r})",
                short=owner.short, reason="stale_request", state="waiting",
                refusal="stale_request", delivery_status="rejected")
        answers, error = question_answer_map(
            pending["native"].get("questions") or [], text=text, options=options,
            text_answers=text_answers)
        if error:
            raise InvalidRequest(f"answer: {error}", short=owner.short)
        if not answers:
            raise InvalidRequest("answer: answer text is empty", short=owner.short)
        turn = aw.start_turn(self._store, owner, question_answer_message(answers),
                             delivery_id=delivery_id, kind="answer",
                             answers_request_id=pending["request_id"],
                             answer_text="\n".join(answers.values()))
        return {**self._send_result(owner, turn, wait, timeout),
                "request_id": pending["request_id"]}

    def _send_result(self, owner, turn: dict, wait: bool, timeout: float | None, *,
                     waiting_is_error: bool = False) -> dict:
        reply = note = None
        settled = False
        state = "busy"
        if wait:
            seen = self._wait_turn(owner, turn["turnId"], timeout)
            settled = True
            state = normalize_native_state(seen["native_state"])
            result = aw.turn_result(seen, turn["turnId"])
            if waiting_is_error and result["latest"] and state == "waiting":
                pending = pending_input(seen["record"])
                preview = ({"kind": "question", "id": pending["request_id"],
                            "input": {"questions": pending["questions"]}} if pending else None)
                raise SessionWaiting("Antigravity worker is waiting for an answer",
                                     short=owner.short, waiting_for=preview)
            if result["status"] is None:
                # A repeated delivery id whose turn left no stored reply.
                note = "this delivery's turn left no stored reply"
            elif result["status"] == "budget-stopped":
                raise BudgetStopped(result["error"] or "usage cap reached",
                                    short=owner.short, reason=result["error"], phase="turn")
            elif result["status"] != "completed":
                raise TurnIncomplete(
                    f"agy turn {result['status'] or 'did not finish'}"
                    + (f": {result['error']}" if result["error"] else ""),
                    short=owner.short, state=state, turn_id=turn["turnId"],
                    turn_status=result["status"], turn_error=result["error"])
            else:
                reply = result["reply"] or ""
                if not result["latest"]:
                    state = normalize_native_state(aw.observe(self._store, owner)["native_state"])
        return {**self._ids(owner), "note": note, "delivery_id": turn["deliveryId"],
                "delivery_status": "settled" if settled else turn["status"],
                "waited": bool(wait), "queued": False, "reply": reply,
                "turn_id": turn["turnId"], "turn_ref": turn["turn_ref"],
                "client_user_message_id": None, "settled": settled, "state": state,
                "duplicate": turn.get("duplicate", False)}

    def _cap_options(self, model: str | None, caps, owner, *, timeout: float | None = None) -> dict:
        """Refuse before the turn if a cap is already reached; else the caps
        and usage group the turn process watches."""
        from ccx.agy import usage
        caps = usage.check_caps(caps)
        if owner is not None:
            model = usage.worker_model(self._store.record(owner.worker))
        try:
            data = usage.read_usage(
                timeout=min(usage.USAGE_TIMEOUT_S, timeout) if timeout is not None
                else usage.USAGE_TIMEOUT_S)
        except SessionUnavailable as error:
            # Refuse: an unchecked cap is no cap. (During the turn a failed
            # read lets it go on; the cap was checked here first.)
            raise SessionUnavailable(
                f"usage caps can't be checked, so nothing was sent: {error}",
                short=owner.short if owner else None) from error
        group = usage.model_group(model, data)
        usage.check_group_caps(group, caps)
        trip = usage.cap_tripped(group, caps)
        if trip is not None:
            window, used, cap = trip
            reason = (f"usage cap {window} already reached for {group['name']}: "
                      f"{used:g}% used, cap {cap:g}%")
            raise BudgetStopped(reason, short=owner.short if owner else None,
                                reason=reason, phase="before")
        return {"caps": caps, "cap_group": group["name"]}

    def steer(self, worker, text: str, *, timeout: float | None = None,
              caps: dict | None = None, delivery_id: str | None = None) -> dict:
        """Add an instruction to the running turn; refused when none runs."""
        owner = self._owner(worker)
        if caps is not None:
            self._cap_options(None, caps, owner)
        result = aw.steer(self._store, owner, text, delivery_id=delivery_id, timeout=timeout)
        return {**self._ids(owner), "accepted": result["accepted"],
                "delivery_id": result["deliveryId"],
                "status": "accepted-current-turn" if result["accepted"] else result["status"],
                "delivery_status": result["status"], "pending": False, "timed_out": False,
                "turn_id": result["turnId"], "turn_ref": result["turn_ref"],
                "client_user_message_id": None, "recommended_action": None,
                "state": "busy", "duplicate": result["duplicate"]}

    def delivery_status(self, worker, delivery_id: str) -> dict:
        """A send, steer or compact delivery's status, without sending anything."""
        owner = self._owner(worker)
        result = aw.delivery_status(self._store, owner, delivery_id)
        return {**self._ids(owner), "delivery_id": result["deliveryId"],
                "kind": result["kind"], "status": result["status"],
                "turn_id": result["turnId"], "turn_ref": result["turn_ref"],
                "settled": result["settled"],
                "state": normalize_native_state(result["state"]),
                "native_state": result["state"]}

    steer_status = delivery_status

    def compact(self, worker, *, wait: bool = True, timeout: float | None = None,
                operation_id: str | None = None) -> dict:
        """A turn that sends agy's ``/compact``.

        agy gives no signal of its own: a completed compact turn counts as
        compacted, and the new context size shows after the next turn.
        """
        owner = self._owner(worker)
        before = context_view(self._store.record(owner.worker))
        turn = aw.start_turn(self._store, owner, "/compact", delivery_id=operation_id,
                             kind="compact")
        status, compacted, reason = "queued", False, None
        seen = None
        if wait:
            seen = self._wait_turn(owner, turn["turnId"], timeout)
            result = aw.turn_result(seen, turn["turnId"])
            if not result["latest"] and result["status"] is None:
                # A repeated operation id whose turn a later one replaced:
                # its delivery keeps the turn's recorded outcome.
                doc = aw.read_delivery(self._store, owner, turn["deliveryId"]) or {}
                result = {**result, "status": doc.get("turnStatus")}
                if result["status"] is None:
                    raise CompactIndeterminate(
                        f"compact {turn['deliveryId']} has no recorded outcome",
                        short=owner.short, operation_id=turn["deliveryId"],
                        operation_status="unknown")
            if result["status"] != "completed":
                raise CompactFailed(
                    f"agy compact turn {result['status'] or 'did not finish'}"
                    + (f": {result['error']}" if result["error"] else ""),
                    short=owner.short, operation_id=turn["deliveryId"])
            status, compacted = "succeeded", True
            reason = "the compacted size shows after the next turn"
        seen = seen or aw.observe(self._store, owner)
        return {**self._ids(owner),
                "state": normalize_native_state(seen["native_state"]),
                "native_state": seen["native_state"],
                "operation_id": turn["deliveryId"], "operation_status": status,
                "compacted": compacted, "tokens_before": before["tokens_used"],
                "tokens_after": None, "changed": None,
                "message": f"agy compact {status}", "reason": reason,
                "evidence_id": None, "compact_turn_id": turn["turnId"],
                "duplicate": turn["duplicate"]}

    def compact_status(self, worker, operation_id: str) -> dict:
        row = self.delivery_status(worker, operation_id)
        if row["kind"] != "compact":
            raise InvalidRequest(f"{operation_id} is not a compact operation")
        owner = self._owner(worker)
        record = self._store.record(owner.worker)
        last = record.get("lastTurn") if isinstance(record.get("lastTurn"), dict) else {}
        done = row["settled"] and last.get("turnId") == row["turn_id"]
        completed = done and last.get("status") == "completed"
        status = ("succeeded" if completed else "failed" if done
                  else "running" if not row["settled"] else "unknown")
        return {**self._ids(owner), "state": row["state"], "native_state": row["native_state"],
                "operation_id": operation_id, "operation_status": status,
                "compacted": completed, "tokens_before": None, "tokens_after": None,
                "changed": None, "message": f"agy compact {status}", "reason": None,
                "evidence_id": None, "compact_turn_id": row["turn_id"]}

    @staticmethod
    def usage(*, max_age: float = 5.0) -> dict:
        from ccx.agy import usage
        return usage.usage_view(usage.read_usage(max_age=max_age))

    def _wait_turn(self, owner, turn_id: str, timeout: float | None) -> dict:
        seen = aw.wait_turn(self._store, owner, turn_id=turn_id, timeout=timeout)
        if seen["timed_out"]:
            raise TurnIncomplete(
                f"agy turn still running after {timeout:g}s", short=owner.short,
                state="busy", turn_id=turn_id)
        return seen

    # --- wait / read -----------------------------------------------------------

    def wait(self, worker, *, timeout: float | None = None) -> dict:
        owner = self._owner(worker)
        seen = aw.wait_turn(self._store, owner, timeout=timeout)
        record = seen["record"]
        native = seen["native_state"]
        last = aw.last_turn_view(record, seen["interrupted_turn_id"])
        if seen["timed_out"]:
            status = "timeout"
        elif native == "dead":
            status = "stopped"
        else:
            status = native
        failure = None
        if last and last.get("status") in ("failed", "interrupted"):
            failure = last.get("error")
        pending = pending_input(record) if native == "waiting" else None
        return {**self._ids(owner), "mode": "managed",
                "state": normalize_native_state(native), "native_state": native,
                "status": status, "reason": "question" if pending else None,
                "waiting_for": pending["native"] if pending else None,
                "pending_input": pending, "wait_kind": "question" if pending else None,
                "last_settled_turn": last if native != "busy" else None,
                "active_turn_ref": aw.turn_ref(seen["active_turn_id"]),
                "error": failure, "timed_out": seen["timed_out"],
                "api_error": None, "last_turn": last, "pending_approvals": None}

    def report(self, worker, *, max_chars: int | None = None,
               turn_ref: str | None = None) -> dict:
        owner = self._owner(worker)
        if max_chars is not None and (type(max_chars) is not int or max_chars < 0):
            raise InvalidRequest("report max_chars must be nonnegative integer")
        result = aw.report(self._store, owner, max_chars=max_chars, turn_ref_value=turn_ref)
        return {**self._ids(owner), **result, "turn": None,
                "native_evidence_sha256": None}

    def peek(self, worker, *, limit: int = 400) -> dict:
        owner = self._owner(worker)
        view = aw.peek_view(self._store, owner, limit=limit)
        record = view.pop("record")
        return {**self._ids(owner), "name": record.get("name"),
                "state": normalize_native_state(view["native_state"]),
                "native_state": view["native_state"],
                "turn_ref": aw.turn_ref(view["turn_id"]),
                "active_turn_ref": aw.turn_ref(view["active_turn_id"]),
                "interrupted": view["interrupted_turn_id"] is not None,
                "last_turn": aw.last_turn_view(record, view["interrupted_turn_id"]),
                "items": view["items"], "context": context_view(record),
                "pending_input": pending_input(record),
                "model": (record.get("createArgs") or {}).get("model"),
                "effort": (record.get("createArgs") or {}).get("effort"),
                "resolved_model": record.get("resolvedModel")}

    def conversation(self, worker, *, max_tool_result_bytes: int | None = None) -> dict:
        """The whole history, from the worker's conversation journal."""
        from ccx.agy import journal
        owner = self._owner(worker)
        seen = aw.observe(self._store, owner)
        return journal.conversation_document(
            self._store, owner, seen["record"],
            state=normalize_native_state(seen["native_state"]),
            max_tool_result_bytes=max_tool_result_bytes)

    def conversation_page(self, worker, *, cursor: str | None = None,
                          source_record_target: int = 40,
                          max_tool_result_bytes: int | None = 16_384) -> dict:
        """The newest records (or those before ``cursor``), one bounded read."""
        from ccx.agy import journal
        from ccx.ops.conversation_paging import _validate_options
        _validate_options(source_record_target, max_tool_result_bytes, 1)
        owner = self._owner(worker)
        return journal.conversation_page(
            self._store, owner, cursor=cursor, target=source_record_target,
            max_tool_result_bytes=max_tool_result_bytes)

    def status(self, worker) -> dict:
        owner = self._owner(worker)
        aw.reap_quietly(self._store, owner)
        seen = aw.observe(self._store, owner)
        rec = seen["record"]
        lc = rec.get("lifecycle") if isinstance(rec.get("lifecycle"), dict) else {}
        args = rec.get("createArgs") if isinstance(rec.get("createArgs"), dict) else {}
        stats = rec.get("stats") if isinstance(rec.get("stats"), dict) else {}
        from ccx.ops.forking import public_lineage
        binding = rec.get("agySession") if isinstance(rec.get("agySession"), dict) else {}
        return {
            **self._ids(owner), "name": rec.get("name"), "cwd": rec.get("cwd"),
            "state": normalize_native_state(seen["native_state"]),
            "native_state": seen["native_state"],
            "native_id": binding.get("sessionId"),
            "forked_from": public_lineage(rec),
            "terminal_only": bool(rec.get("terminalOnly")),
            "state_source": "recorded", "host": "unobserved",
            "loaded": aw.turn_running(self._store, owner.worker_id),
            "pending_input": pending_input(rec), "last_turn_at": rec.get("lastTurnAt"),
            "managed_turns": stats.get("turns"),
            "requested_model": args.get("model"), "requested_effort": args.get("effort"),
            "observed_model": rec.get("resolvedModel"),
            "record_revision": rec.get("recordRevision"),
            "context": context_view(rec),
            **({"interrupted_turn_ref": aw.turn_ref(seen["interrupted_turn_id"]),
                "note": "the last turn was interrupted before it settled"}
               if seen["interrupted_turn_id"] else {}),
            **({"last_error": lc.get("lastError")} if lc.get("lastError") else {}),
        }

    def context(self, worker) -> dict:
        owner = self._owner(worker)
        seen = aw.observe(self._store, owner)
        return {**self._ids(owner), "state": seen["native_state"],
                "native_state": seen["native_state"], **context_view(seen["record"])}

    # --- control ---------------------------------------------------------------

    def stop(self, worker) -> dict:
        owner = self._owner(worker)
        result = aw.stop(self._store, owner)
        return {**self._ids(owner), "requested": result["requested"],
                "accepted": result["accepted"], "confirmed": False,
                "outcome": None if result["requested"] else "no-active-turn",
                "cancelled": False, "turn_id": result["turn_id"],
                "turn_ref": aw.turn_ref(result["turn_id"]), "reason": result["reason"]}

    def kill(self, worker, *, timeout: float = 15.0) -> dict:
        owner = self._owner(worker)
        result = aw.kill(self._store, owner, timeout=timeout)
        return {**self._ids(owner), "state": "stopped", "native_state": "dead",
                "stopped": True, "confirmed": True,
                "killed_turn_ref": aw.turn_ref(result["killed_turn_id"])}

    def resume(self, worker) -> dict:
        owner = self._owner(worker)
        result = aw.revive(self._store, owner)
        return {**self._ids(owner), "session_id": result["session_id"],
                "state": result["state"], "resumed": result["resumed"]}

    def set_model(self, worker, model: str | None) -> dict:
        return self._set(worker, "model", model)

    def set_effort(self, worker, effort: str | None) -> dict:
        return self._set(worker, "effort", effort)

    def _set(self, worker, key: str, value: str | None) -> dict:
        owner = self._owner(worker)
        configured = aw.set_config(self._store, owner, key, value)
        return {**self._ids(owner), "model": configured["model"],
                "effort": configured["effort"], "applies": configured["applies"],
                "restarted": False}

    # --- catalog ---------------------------------------------------------------

    @staticmethod
    def models(*, refresh: bool = False) -> list[dict]:
        from ccx.agy.runtime import list_models
        return [{"id": entry["id"], "name": entry["name"],
                 "efforts": list(entry["efforts"]),
                 "ids": dict(entry.get("ids") or {})}
                for entry in list_models(refresh=refresh)]
