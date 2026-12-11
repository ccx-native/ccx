"""agy facts ccx needs outside a turn: the binary, models, the child
environment, and whether agy itself has a session open."""

from __future__ import annotations

import fcntl
import json
import os
import re
import shutil
import subprocess
import time

from ccx.errors import InvalidRequest, SessionUnavailable

AGY_BIN_ENV = "CCX_AGY_BIN"
MODELS_CACHE_TTL_S = 3600.0
# agy names a model's thinking level in its id and its display name:
# ``gemini-4-neon-high`` / ``Gemini 4 Neon (High)``.
_LEVEL_SUFFIX = re.compile(r"^(?P<family>.+)-(?P<level>low|medium|high|xhigh|max)$")


def agy_binary() -> str:
    """The agy executable: ``CCX_AGY_BIN`` (tests) or ``agy`` on PATH."""
    configured = os.environ.get(AGY_BIN_ENV)
    if configured:
        return configured
    found = shutil.which("agy")
    if not found:
        raise SessionUnavailable(
            "agy (Antigravity CLI) is not installed or not on PATH")
    return found


def agy_command(*args: str) -> list[str]:
    """argv for ``agy <args>``; a configured binary may be a script."""
    binary = agy_binary()
    if binary.endswith(".py"):
        import sys
        return [sys.executable, binary, *args]
    return [binary, *args]


# --- models ------------------------------------------------------------------

def parse_models(text: str) -> list[dict]:
    """``agy models`` lines (``id<TAB>display name``) grouped into models.

    A model with thinking levels appears once per level (``gemini-4-neon-high``,
    ``gemini-4-neon-low``); it becomes one entry with its levels as efforts.
    A model id without a level suffix (``gemini-pro-orchestrator``) has none.
    """
    order: list[str] = []
    models: dict[str, dict] = {}
    for line in text.splitlines():
        if "\t" not in line:
            continue
        model_id, display = (part.strip() for part in line.split("\t", 1))
        if not model_id:
            continue
        match = _LEVEL_SUFFIX.match(model_id)
        family, level = ((match["family"], match["level"]) if match
                         else (model_id, None))
        entry = models.get(family)
        if entry is None:
            name = re.sub(r"\s*\([^)]*\)\s*$", "", display) if level else display
            entry = {"id": family, "name": name or family, "efforts": [], "ids": {}}
            models[family] = entry
            order.append(family)
        if level:
            entry["efforts"].append(level)
            entry["ids"][level] = model_id
    return [models[key] for key in order]


def _models_cache_path():
    from ccx import constants
    return constants.CCX_ROOT / "agy-models-cache.json"


def list_models(*, refresh: bool = False, timeout: float = 60) -> list[dict]:
    """agy's models, from a short-lived cache or a fresh ``agy models``."""
    path = _models_cache_path()
    if not refresh:
        try:
            cached = json.loads(path.read_text())
            if (isinstance(cached, dict)
                    and time.time() - float(cached.get("fetchedAt", 0)) < MODELS_CACHE_TTL_S
                    and isinstance(cached.get("models"), list) and cached["models"]):
                return cached["models"]
        except (OSError, ValueError, TypeError):
            pass
    try:
        proc = subprocess.run(agy_command("models"), capture_output=True, text=True,
                              timeout=timeout, stdin=subprocess.DEVNULL,
                              env=user_env(os.environ))
    except (OSError, subprocess.SubprocessError) as error:
        raise SessionUnavailable(f"agy models failed: {error}") from error
    models = parse_models(proc.stdout)
    if proc.returncode != 0 or not models:
        detail = (proc.stderr or proc.stdout or "").strip()[-300:]
        raise SessionUnavailable(f"agy models failed: {detail or 'no models listed'}")
    try:
        tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps({"fetchedAt": time.time(), "models": models}))
        os.replace(tmp, path)
    except OSError:
        pass
    return models


def resolve_model(model: str | None, effort: str | None, *,
                  models: list[dict] | None = None) -> tuple[str | None, str | None]:
    """Validate a requested model and effort against agy's list.

    ``model`` may be agy's model (``gemini-4-neon``) or one of its level ids
    (``gemini-4-neon-high``), which then implies the effort. Returns the
    model and effort to request; ``None`` keeps agy's own choice.
    """
    if model is None and effort is None:
        return None, None
    models = list_models() if models is None else models
    by_id = {entry["id"]: entry for entry in models}
    level_ids = {level_id: (entry, level) for entry in models
                 for level, level_id in entry.get("ids", {}).items()}
    if model is not None:
        if model in level_ids:
            entry, implied = level_ids[model]
            if effort is not None and effort != implied:
                raise InvalidRequest(
                    f"model {model!r} already selects effort {implied!r}; "
                    f"drop --effort or use model {entry['id']!r}")
            return entry["id"], implied
        if model not in by_id:
            known = ", ".join(sorted(by_id))
            raise InvalidRequest(f"unknown agy model {model!r}; agy lists: {known}")
        entry = by_id[model]
        if effort is not None and effort not in entry["efforts"]:
            raise InvalidRequest(_effort_message(entry, effort))
        return model, effort
    # Effort only: valid if some agy model offers it; checked again per turn.
    offered = sorted({level for entry in models for level in entry["efforts"]})
    if effort not in offered:
        raise InvalidRequest(f"unknown agy effort {effort!r}; agy offers: {', '.join(offered)}")
    return None, effort


def _effort_message(entry: dict, effort: str) -> str:
    if not entry["efforts"]:
        return f"agy model {entry['id']!r} has no effort levels"
    return (f"agy model {entry['id']!r} has no effort {effort!r}; "
            f"it offers: {', '.join(entry['efforts'])}")


# --- environment -------------------------------------------------------------

def user_env(base) -> dict[str, str]:
    """The caller's environment without any worker's identity or shell hooks.

    Same scrub the other engines use: no ``CCX_SELF_*``, no Claude/Codex
    session identity, no inherited ccx Bash/zsh bridge (a user's own
    ``BASH_ENV`` stays, as for Claude workers), and the caller's own
    ``PYTHONPATH`` restored.
    """
    from ccx.codex.worker_environment import scrub_shared_codex_identity
    from ccx.codex.runtime import CALLER_PYTHONPATH_ENV
    env = scrub_shared_codex_identity(dict(base))
    if CALLER_PYTHONPATH_ENV in env:
        original = env.pop(CALLER_PYTHONPATH_ENV)
        if original:
            env["PYTHONPATH"] = original
        else:
            env.pop("PYTHONPATH", None)
    return env


def worker_env(base, *, worker_id: str) -> dict[str, str]:
    """The agy child's environment: the user's, plus this worker's identity."""
    from ccx import constants
    env = user_env(base)
    env[constants.SELF_WORKER_ID_ENV] = worker_id
    env[constants.SELF_ENGINE_ENV] = "agy"
    env["CCX_ROOT"] = str(constants.CCX_ROOT)
    return env


# --- agy's own session lock --------------------------------------------------

def session_open_in_agy(session_id: str) -> bool:
    """True when an agy process (TUI or CLI) holds this session's presence lock.

    agy takes an exclusive flock on ``presence/<id>.lock`` while a
    conversation is open, and leaves the file behind when it exits. A
    leftover file is not a holder. Never creates, writes or deletes it.
    """
    from ccx.agy.paths import presence_lock_path
    path = presence_lock_path(session_id)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    except OSError:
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
