"""agy account usage (``agy usage --json``) and per-turn usage caps.

agy groups models: each group has a weekly and a five-hour limit, reported as
``remaining_fraction``. A worker's caps apply to the group of its model; the
group's own description lists its models by display name, which is how a
model maps to its group. A model whose group cannot be determined refuses
caps; nothing is guessed.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time

from ccx.errors import InvalidRequest, SessionUnavailable

USAGE_CACHE_TTL_S = 30.0
USAGE_TIMEOUT_S = 30.0
CAP_KEYS = ("5h", "7d")
_WINDOWS = {"five_hour": "5h", "5h": "5h", "weekly": "7d", "7d": "7d"}
_MEMBERS = re.compile(r"models within this group:\s*(.+)$", re.IGNORECASE | re.DOTALL)


def _cache_path():
    from ccx import constants
    return constants.CCX_ROOT / "agy-usage-cache.json"


def read_usage(*, max_age: float = USAGE_CACHE_TTL_S,
               timeout: float = USAGE_TIMEOUT_S) -> dict:
    """agy's usage payload (``command.data``), at most ``max_age`` seconds old."""
    from ccx.agy.runtime import agy_command, user_env
    path = _cache_path()
    if max_age > 0:
        try:
            cached = json.loads(path.read_text())
            if (isinstance(cached, dict)
                    and time.time() - float(cached.get("fetchedAt", 0)) < max_age
                    and isinstance(cached.get("data"), dict)):
                return cached["data"]
        except (OSError, ValueError, TypeError):
            pass
    try:
        proc = subprocess.run(agy_command("usage", "--json"), capture_output=True,
                              text=True, timeout=timeout, stdin=subprocess.DEVNULL,
                              env=user_env(os.environ))
        payload = json.loads(proc.stdout)
        data = payload["command"]["data"]
        if proc.returncode != 0 or not isinstance(data.get("groups"), list):
            raise ValueError("no usage groups")
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError,
            AttributeError) as error:
        raise SessionUnavailable(f"agy usage failed: {error}") from error
    try:
        tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps({"fetchedAt": time.time(), "data": data}))
        os.replace(tmp, path)
    except OSError:
        pass
    return data


def groups(data: dict) -> list[dict]:
    """``[{"id", "name", "models": [display names], "windows": {"5h"|"7d": {...}}}]``."""
    result = []
    for group in data.get("groups") or []:
        if not isinstance(group, dict):
            continue
        members = _MEMBERS.search(str(group.get("description") or ""))
        windows = {}
        for bucket in group.get("buckets") or []:
            if not isinstance(bucket, dict):
                continue
            key = _WINDOWS.get(str(bucket.get("window")))
            remaining = bucket.get("remaining_fraction")
            if key is None or type(remaining) not in (int, float):
                continue
            windows[key] = {
                "id": bucket.get("id"),
                "used_percent": round(100.0 * (1.0 - float(remaining)), 3),
                "resets_at": bucket.get("reset_time") or None,
            }
        name = str(group.get("name") or "")
        result.append({
            "id": re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-"),
            "name": name,
            "models": ([part.strip().rstrip(".") for part in members.group(1).split(",")
                        if part.strip()] if members else []),
            "windows": windows,
        })
    return result


def usage_view(data: dict) -> dict:
    """The engine-neutral usage shape ``WorkerClient.usage`` returns."""
    windows = []
    for group in groups(data):
        for key, window in group["windows"].items():
            windows.append({"id": f"{group['id']}:{key}", "label": key,
                            "group": group["name"],
                            "used_percent": window["used_percent"],
                            "resets_at": window["resets_at"]})
    return {"engine": "agy", "kind": "rate_limits", "windows": windows, "raw": data}


def model_group(model: str | None, data: dict) -> dict:
    """The usage group of agy model ``model`` (an id like ``gemini-4-neon``)."""
    from ccx.agy.runtime import list_models
    if not model:
        raise InvalidRequest(
            "usage caps need the worker's model: set one (ccx set --model), "
            "or run one turn so agy reports it")
    entries = list_models()
    entry = next((entry for entry in entries
                  if model == entry["id"] or model in (entry.get("ids") or {}).values()),
                 None)
    if entry is None:  # an id agy no longer lists: its longest known model prefix
        prefixed = [entry for entry in entries if model.startswith(entry["id"] + "-")]
        entry = max(prefixed, key=lambda entry: len(entry["id"]), default=None)
    display = entry["name"] if entry is not None else None
    for group in groups(data):
        if display is not None and display in group["models"]:
            return group
    raise InvalidRequest(
        f"agy does not say which usage group model {model!r} draws on; "
        "usage caps can't be applied to it")


def check_caps(caps) -> dict:
    """Validated ``{"5h"|"7d": percent}``; ``opus`` is Claude-only."""
    if not isinstance(caps, dict) or not caps:
        raise InvalidRequest("caps must be a non-empty dict")
    if "opus" in caps:
        raise InvalidRequest("agy workers do not support cap-opus (Claude-only)")
    unknown = set(caps) - set(CAP_KEYS)
    if unknown:
        raise InvalidRequest(f"unknown caps keys {sorted(unknown)}; expected {CAP_KEYS}")
    for key, value in caps.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not 0 <= value <= 100:
            raise InvalidRequest(f"caps[{key!r}] must be a number between 0 and 100")
    return dict(caps)


def check_group_caps(group: dict, caps: dict) -> None:
    """Refuse a cap on a window agy doesn't report for this group."""
    missing = sorted(key for key in caps if key not in group["windows"])
    if missing:
        raise InvalidRequest(
            f"agy reports no {', '.join(missing)} limit for {group['name']}; "
            "that cap can't be enforced")


def cap_tripped(group: dict, caps: dict) -> tuple[str, float, float] | None:
    """The first of ``caps`` the group has reached, as (window, used, cap)."""
    for key, cap in caps.items():
        window = group["windows"].get(key)
        if window is not None and window["used_percent"] >= cap:
            return key, window["used_percent"], float(cap)
    return None


def worker_model(record: dict) -> str | None:
    """The model a worker's next turn runs on, as far as anyone knows."""
    args = record.get("createArgs") if isinstance(record.get("createArgs"), dict) else {}
    return args.get("model") or record.get("resolvedModel")
