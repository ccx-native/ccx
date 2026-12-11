"""Where an agy worker's files live, and agy's own files ccx reads."""

from __future__ import annotations

import hashlib
import os
import pathlib

ENGINE = "agy"


def _store():
    from ccx import constants
    from ccx.store.root import require_ccx_active
    return require_ccx_active(constants.CCX_ROOT)


def root(store=None) -> pathlib.Path:
    store = store or _store()
    return store.pointer.generation_root / "workers" / ENGINE


def sessions_dir(store=None) -> pathlib.Path:
    """The directory whose per-worker folders change when agy workers do."""
    return root(store)


def worker_dir(worker_id: str, store=None) -> pathlib.Path:
    from ccx.store.identity import canonical_worker_id
    return root(store) / canonical_worker_id(worker_id)


def record_path(worker_id: str, store=None) -> pathlib.Path:
    return worker_dir(worker_id, store) / "record.json"


def turns_dir(worker_id: str, store=None) -> pathlib.Path:
    return worker_dir(worker_id, store) / "turns"


def turn_log_path(worker_id: str, turn_id: str, store=None) -> pathlib.Path:
    from ccx.store.identity import canonical_worker_id
    canonical_worker_id(turn_id)
    return turns_dir(worker_id, store) / f"{turn_id}.jsonl"


def turn_report_path(worker_id: str, turn_id: str, store=None) -> pathlib.Path:
    """A settled turn's bounded reply, kept for reading older turns."""
    from ccx.store.identity import canonical_worker_id
    canonical_worker_id(turn_id)
    return turns_dir(worker_id, store) / f"{turn_id}.report.json"


def turn_deliveries_path(worker_id: str, turn_id: str, store=None) -> pathlib.Path:
    """The deliveries a turn sent, in order (its prompt, then steers)."""
    return turns_dir(worker_id, store) / f"{turn_id}.deliveries.json"


def turn_lock_path(worker_id: str, store=None) -> pathlib.Path:
    return worker_dir(worker_id, store) / "turn.lock"


def deliveries_dir(worker_id: str, store=None) -> pathlib.Path:
    return worker_dir(worker_id, store) / "deliveries"


def delivery_path(worker_id: str, delivery_id: str, store=None) -> pathlib.Path:
    digest = hashlib.sha256(delivery_id.encode("utf-8")).hexdigest()
    return deliveries_dir(worker_id, store) / f"{digest}.json"


def process_log_path(worker_id: str, store=None) -> pathlib.Path:
    """The turn process's own stderr (and agy's), appended per turn."""
    return worker_dir(worker_id, store) / "turn.log"


# --- agy's own files (read-only) --------------------------------------------

def agy_app_dir() -> pathlib.Path:
    """agy's data directory (``CCX_AGY_APP_DIR`` overrides it for tests)."""
    configured = os.environ.get("CCX_AGY_APP_DIR")
    return pathlib.Path(configured or os.path.expanduser("~/.gemini/antigravity-cli"))


def presence_lock_path(session_id: str) -> pathlib.Path:
    from ccx.store.identity import canonical_worker_id
    # agy session ids are UUIDv4; refuse anything that could escape the dir.
    canonical_worker_id(session_id)
    return agy_app_dir() / "presence" / f"{session_id}.lock"
