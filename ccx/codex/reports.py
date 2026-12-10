"""Phase-aware selection of native Codex final assistant reports."""

from __future__ import annotations

import json

import math
from typing import Any

COMMENTARY_PHASE = "commentary"
FINAL_ANSWER_PHASE = "final_answer"


def native_timestamp_ms(value: Any) -> int | None:
    """Convert a finite native Unix-seconds timestamp to integer milliseconds."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            if math.isfinite(value):
                return int(value * 1000)
        except (OverflowError, ValueError):
            pass
    return None


def is_final_answer(candidate: dict[str, Any] | None) -> bool:
    """A turn's declared answer: ``final_answer`` text not sent mid-turn.

    Codex also marks messages from its async user-message tools (questions,
    blockers) ``final_answer``, but they arrive while the turn goes on. They
    rank with phase-less text: used only when the turn has no real answer.
    """
    return (isinstance(candidate, dict)
            and candidate.get("phase") == FINAL_ANSWER_PHASE
            and candidate.get("delivery") != "async")


def report_from_item(
    item: dict[str, Any] | None,
    *,
    turn_id: str | None,
    completed_at: int | None = None,
) -> dict[str, Any] | None:
    """Return a report candidate for one completed native item.

    Codex providers do not consistently populate ``phase``. A missing or null
    phase is therefore deliberately accepted as the legacy compatibility
    fallback, while explicit commentary is never a report.
    """
    if not isinstance(item, dict) or item.get("type") != "agentMessage":
        return None
    text = item.get("text")
    if not text:
        return None
    phase = item.get("phase")
    if phase == COMMENTARY_PHASE:
        return None
    if phase not in (None, FINAL_ANSWER_PHASE):
        return None
    return {
        "text": str(text),
        "turnId": turn_id,
        "itemId": item.get("id"),
        "phase": phase,
        **({"delivery": "async"} if item.get("delivery") == "async" else {}),
        "completedAt": completed_at,
    }


def report_from_turn(turn: dict[str, Any] | None) -> dict[str, Any] | None:
    """Select one completed turn's final answer, if it has one.

    Real final answers (:func:`is_final_answer`) win over every phase-less or
    async fallback in the turn, and the last one is the report. A steer that
    reaches Codex after the turn has answered makes Codex continue the turn
    and answer again; ``answers`` then lists all of them in order
    (:func:`add_final_answer`). Otherwise the last fallback in native order is
    the report.
    """
    if not isinstance(turn, dict):
        return None
    turn_id = turn.get("id")
    completed_at = native_timestamp_ms(turn.get("completedAt"))
    strong = None
    fallback = None
    for item in turn.get("items") or []:
        candidate = report_from_item(
            item, turn_id=turn_id, completed_at=completed_at
        )
        if not candidate:
            continue
        if is_final_answer(candidate):
            strong = add_final_answer(strong, candidate)
        else:
            fallback = candidate
    return strong or fallback


# Text plus earlier answers, as JSON. A response can carry the earlier answers
# twice (the report and its delivery's settlement), so 1 MiB keeps a report
# with earlier answers well inside the 4 MiB protocol limit.
ANSWERS_MAX_SERIALIZED = 1024 * 1024


def add_final_answer(
    earlier: dict[str, Any] | None, later: dict[str, Any],
) -> dict[str, Any]:
    """``later`` as the turn's report, remembering the turn's earlier answers.

    ``text`` stays ``later``'s; ``earlierAnswers`` holds the answers before it
    and ``itemIds`` every answer's item, in order. Records store ``text`` once,
    so ``earlierAnswers`` keeps the newest answers that fit, with ``text``, in
    :data:`ANSWERS_MAX_SERIALIZED` bytes of JSON. An item already listed (a
    repeated completion) changes nothing.
    """
    if not (is_final_answer(earlier) and earlier.get("turnId") == later.get("turnId")):
        return later
    item_ids = earlier.get("itemIds") or [earlier.get("itemId")]
    if later.get("itemId") in item_ids:
        return earlier
    budget = ANSWERS_MAX_SERIALIZED - len(json.dumps(later["text"]))
    kept: list[str] = []
    for answer in reversed(report_answers(earlier)):
        budget -= len(json.dumps(answer)) + 1
        if budget < 0:
            break
        kept.insert(0, answer)
    return {**later, "earlierAnswers": kept,
            "itemIds": [*item_ids, later.get("itemId")]}


def earlier_answers(report: dict[str, Any] | None) -> list[str]:
    """The answers a report keeps before its ``text``, oldest first."""
    if not isinstance(report, dict) or not report.get("text"):
        return []
    earlier = report.get("earlierAnswers")
    if not isinstance(earlier, list) or not all(isinstance(a, str) for a in earlier):
        return []
    return list(earlier)


def report_answers(report: dict[str, Any] | None) -> list[str]:
    """A report's answers in order; the last is its ``text``."""
    if not isinstance(report, dict) or not report.get("text"):
        return []
    return [*earlier_answers(report), report["text"]]


def next_live_report(
    current: dict[str, Any] | None, candidate: dict[str, Any],
) -> dict[str, Any] | None:
    """The live report after ``candidate`` completes, or None to keep ``current``."""
    if is_final_answer(candidate):
        return add_final_answer(current, candidate)
    return candidate if should_replace_live_report(current, candidate) else None


def select_report_for_turn(
    turn: dict[str, Any] | None, *,
    live_report: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Prefer an exact-turn streamed final answer to a weaker history fallback.

    Both codexd's live completion writer and its history observer use this
    phase-aware rule; an unrelated turn's cached report is never borrowed.
    """
    selected = report_from_turn(turn)
    turn_id = turn.get("id") if isinstance(turn, dict) else None
    if (isinstance(live_report, dict)
            and isinstance(turn_id, str) and turn_id
            and live_report.get("turnId") == turn_id
            and isinstance(live_report.get("text"), str)
            and (selected is None or (
                is_final_answer(live_report)
                and not is_final_answer(selected)))):
        return live_report
    return selected


def report_from_thread(thread: dict[str, Any] | None) -> dict[str, Any] | None:
    """Select the latest report candidate from completed native turns."""
    if not isinstance(thread, dict):
        return None
    for turn in reversed(thread.get("turns") or []):
        if not isinstance(turn, dict) or turn.get("status") != "completed":
            continue
        candidate = report_from_turn(turn)
        if candidate:
            return candidate
    return None


def should_replace_live_report(
    current: dict[str, Any] | None,
    candidate: dict[str, Any],
) -> bool:
    """Keep a strong final candidate ahead of a later legacy fallback."""
    if not isinstance(current, dict):
        return True
    if is_final_answer(candidate):
        return True
    return not (
        current.get("turnId") == candidate.get("turnId")
        and is_final_answer(current)
    )


def merge_report_cache(
    existing: dict[str, Any] | None,
    candidate: dict[str, Any],
) -> dict[str, Any]:
    """Merge historical evidence without degrading a precise live timestamp.

    Item IDs remain native to their observation surface. Explicit final-answer
    text and turn identity are the cross-surface evidence when those IDs differ.
    """
    if not isinstance(existing, dict):
        return candidate
    same_turn_and_text = (
        existing.get("turnId") is not None
        and candidate.get("turnId") is not None
        and existing.get("turnId") == candidate.get("turnId")
        and existing.get("text") == candidate.get("text")
    )
    same_item = (
        existing.get("itemId") is not None
        and candidate.get("itemId") is not None
        and existing.get("itemId") == candidate.get("itemId")
    )
    same_explicit_final = (
        existing.get("itemId") is not None
        and candidate.get("itemId") is not None
        and is_final_answer(existing)
        and is_final_answer(candidate)
    )
    if (
        same_turn_and_text
        and (same_item or same_explicit_final)
        and existing.get("phase") == candidate.get("phase")
        and existing.get("completedAt") is not None
    ):
        return {**candidate, "completedAt": existing["completedAt"]}
    return candidate


__all__ = [
    "COMMENTARY_PHASE",
    "FINAL_ANSWER_PHASE",
    "is_final_answer",
    "add_final_answer",
    "report_answers",
    "earlier_answers",
    "ANSWERS_MAX_SERIALIZED",
    "next_live_report",
    "report_from_item",
    "native_timestamp_ms",
    "report_from_thread",
    "report_from_turn",
    "select_report_for_turn",
    "merge_report_cache",
    "should_replace_live_report",
]
