"""Python client for agy (Antigravity CLI) workers.

``WorkerClient`` routes agy handles here; it can also be used directly. Results
use the same public field names as the Claude and Codex workers.
"""

from __future__ import annotations

from ccx.agy import worker as aw
from ccx.errors import CapabilityUnsupported, InvalidRequest, TurnIncomplete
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
               timeout: float | None = None, delivery_id: str | None = None) -> dict:
        if wait and prompt is None:
            raise InvalidRequest("waiting for creation needs a prompt")
        raw = aw.create(cwd=cwd, name=name, model=model, effort=effort,
                        worker_id=worker_id, prompt=prompt, delivery_id=delivery_id,
                        store=self._store)
        owner = self._store.resolve(raw["worker"])
        turn = raw.get("turn")
        reply = report = None
        if wait and turn:
            seen = self._wait_turn(owner, turn["turnId"], timeout)
            result = aw.turn_result(seen, turn["turnId"])
            report = self.report(owner.worker) if result["latest"] else None
            reply = result["reply"] if result["status"] == "completed" else None
        seen = aw.observe(self._store, owner)
        return {**self._ids(owner), "state": normalize_native_state(seen["native_state"]),
                "native_state": seen["native_state"], "report": report, "reply": reply,
                "created": True, "reconciled": False,
                "delivery_id": turn["deliveryId"] if turn else None,
                "delivery_status": turn["status"] if turn else None,
                "turn_ref": turn.get("turn_ref") if turn else None,
                "notification": None}

    def send(self, worker, text: str, *, wait: bool = True,
             timeout: float | None = None, delivery_id: str | None = None) -> dict:
        owner = self._owner(worker)
        turn = aw.start_turn(self._store, owner, text, delivery_id=delivery_id)
        reply = note = None
        settled = False
        state = "busy"
        if wait:
            seen = self._wait_turn(owner, turn["turnId"], timeout)
            settled = True
            state = normalize_native_state(seen["native_state"])
            result = aw.turn_result(seen, turn["turnId"])
            if not result["latest"]:
                # A repeated delivery id whose turn a later one replaced.
                note = ("this delivery's turn is no longer the latest; agy workers "
                        "keep only the latest reply")
            elif result["status"] != "completed":
                raise TurnIncomplete(
                    f"agy turn {result['status'] or 'did not finish'}"
                    + (f": {result['error']}" if result["error"] else ""),
                    short=owner.short, state=state, turn_id=turn["turnId"],
                    turn_status=result["status"], turn_error=result["error"])
            else:
                reply = result["reply"] or ""
        return {**self._ids(owner), "note": note, "delivery_id": turn["deliveryId"],
                "delivery_status": "settled" if settled else turn["status"],
                "waited": bool(wait), "queued": False, "reply": reply,
                "turn_id": turn["turnId"], "turn_ref": turn["turn_ref"],
                "client_user_message_id": None, "settled": settled, "state": state,
                "duplicate": turn.get("duplicate", False)}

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
        return {**self._ids(owner), "mode": "managed",
                "state": normalize_native_state(native), "native_state": native,
                "status": status, "reason": None, "waiting_for": None,
                "pending_input": None, "wait_kind": None,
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
                "model": (record.get("createArgs") or {}).get("model"),
                "effort": (record.get("createArgs") or {}).get("effort"),
                "resolved_model": record.get("resolvedModel")}

    def status(self, worker) -> dict:
        owner = self._owner(worker)
        seen = aw.observe(self._store, owner)
        rec = seen["record"]
        lc = rec.get("lifecycle") if isinstance(rec.get("lifecycle"), dict) else {}
        args = rec.get("createArgs") if isinstance(rec.get("createArgs"), dict) else {}
        stats = rec.get("stats") if isinstance(rec.get("stats"), dict) else {}
        binding = rec.get("agySession") if isinstance(rec.get("agySession"), dict) else {}
        return {
            **self._ids(owner), "name": rec.get("name"), "cwd": rec.get("cwd"),
            "state": normalize_native_state(seen["native_state"]),
            "native_state": seen["native_state"],
            "native_id": binding.get("sessionId"),
            "terminal_only": bool(rec.get("terminalOnly")),
            "state_source": "recorded", "host": "unobserved",
            "loaded": aw.turn_running(self._store, owner.worker_id),
            "pending_input": None, "last_turn_at": rec.get("lastTurnAt"),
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
