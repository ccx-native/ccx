"""Answer a Codex async question the way Codex's own apps do.

Codex's ``request_user_input_async`` returns at once; the answer arrives later
as an ordinary user message. Codex's apps write that message as

    <send_user_message_question_reply>
    [{"questionItemId":"[\\"request_user_input_async\\",\\"<item id>\\",<index>]","question":"<title>","answer":"<text>"}]
    </send_user_message_question_reply>

with compact JSON and one entry per answered question. ``<index>`` is the
question's position in the item's native ``questions``. The app-server has no
answer method, so this message is the native answer; ccx builds it so callers
never hand-craft it.
"""
from __future__ import annotations

import json
from typing import Any

from ccx.errors import InvalidRequest

QUESTION_TOOL = "request_user_input_async"
TAG = "send_user_message_question_reply"
ANSWER_MAX_CHARS = 20_000


def _compact(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def native_questions(item: dict[str, Any]) -> list:
    """The native questions of an async question message, or refuse."""
    questions = item.get("questions") if isinstance(item, dict) else None
    if (not isinstance(item, dict) or item.get("type") != "agentMessage"
            or item.get("delivery") != "async"
            or not isinstance(questions, list) or not questions):
        raise InvalidRequest("question_reply.item_id is not an async question of this worker")
    return questions


def reply_text(item: dict[str, Any], answers: Any) -> str:
    """The native answer message for ``answers`` to the questions of ``item``.

    ``answers`` is ``[{"index": int, "answer": str}]``: the question's native
    index and a non-empty answer. Each answer is paired with Codex's own title
    for that question. A subset of the questions may be answered.
    """
    questions = native_questions(item)
    item_id = item.get("id")
    if not isinstance(answers, list) or not answers:
        raise InvalidRequest("question_reply.answers must be a non-empty list")
    entries: dict[int, dict[str, str]] = {}
    for answer in answers:
        if not isinstance(answer, dict) or set(answer) != {"index", "answer"}:
            raise InvalidRequest("each question_reply answer needs exactly index and answer")
        index, text = answer["index"], answer["answer"]
        if type(index) is not int or not 0 <= index < len(questions):
            raise InvalidRequest(f"question_reply index {index!r} is not a question of this item")
        if index in entries:
            raise InvalidRequest(f"question_reply answers question {index} twice")
        question = questions[index]
        title = question.get("title") if isinstance(question, dict) else None
        if not isinstance(title, str) or not title.strip():
            raise InvalidRequest(f"question {index} of this item has no title")
        if not isinstance(text, str) or not text.strip() or len(text) > ANSWER_MAX_CHARS:
            raise InvalidRequest(
                f"question_reply answer must be non-empty text of at most {ANSWER_MAX_CHARS} characters")
        entries[index] = {
            "questionItemId": _compact([QUESTION_TOOL, item_id, index]),
            "question": title,
            "answer": text,
        }
    return f"<{TAG}>\n{_compact([entries[i] for i in sorted(entries)])}\n</{TAG}>"


def parse_reply(text: Any) -> list[dict[str, Any]] | None:
    """The answers a user message carries in the native wrapper, else None.

    Returns ``[{"itemId", "index", "question", "answer"}]`` for a message that
    is exactly one wrapper around well-formed entries for this tool.
    """
    if not isinstance(text, str):
        return None
    body = text.strip()
    opening, closing = f"<{TAG}>", f"</{TAG}>"
    if not (body.startswith(opening) and body.endswith(closing)):
        return None
    try:
        entries = json.loads(body[len(opening):-len(closing)])
    except ValueError:
        return None
    if not isinstance(entries, list) or not entries:
        return None
    parsed = []
    for entry in entries:
        if not isinstance(entry, dict):
            return None
        try:
            tool, item_id, index = json.loads(entry.get("questionItemId"))
        except (TypeError, ValueError):
            return None
        question, answer = entry.get("question"), entry.get("answer")
        if (tool != QUESTION_TOOL or not isinstance(item_id, str) or not item_id
                or type(index) is not int or index < 0
                or not isinstance(question, str) or not isinstance(answer, str)):
            return None
        parsed.append({"itemId": item_id, "index": index,
                       "question": question, "answer": answer})
    return parsed
