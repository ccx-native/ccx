"""Placement-only transcript scanner for the new delivery operation."""
import json

import pytest

from ccx.claude.transcript import native_delivery_events


def row(text, **extra):
    return {"type": "user", "message": {"content": text}, **extra}


def queue(text, operation):
    return {"type": "queue-operation", "content": text, "operation": operation}


def write(path, *rows):
    with path.open("ab") as out:
        for event in rows:
            out.write(json.dumps(event).encode() + b"\n")


def evidence(path, text, **kw):
    return list(native_delivery_events(path, text, after_offset=kw.pop("after_offset", 0), **kw))


def test_only_post_fence_complete_rows_and_consumption_are_placement(tmp_path):
    p = tmp_path / "session.jsonl"
    sent = "one\t two\u2060"
    actual = "one    two"
    write(p, row(actual, uuid="old"))
    fence = p.stat().st_size
    write(p, queue(actual, "enqueue"), {"type": "queue-operation", "operation": "dequeue"})
    attachment = {"type": "attachment", "uuid": "consumed",
                  "attachment": {"type": "queued_command", "prompt": actual}}
    with p.open("ab") as out:
        out.write(json.dumps(attachment).encode())
    assert [r["kind"] for r in evidence(p, sent, after_offset=fence)] == [
        "enqueued", "dequeued"]
    with p.open("ab") as out:
        out.write(b"\n")
    found = evidence(p, sent, after_offset=fence)
    assert [r["kind"] for r in found] == ["enqueued", "dequeued", "consumed"]
    assert found[1]["match"] == "queue-hint"
    assert found[-1]["uuid"] == "consumed"
    assert found[-1]["offset"] == p.stat().st_size


def test_fence_inside_a_row_does_not_credit_its_suffix(tmp_path):
    p = tmp_path / "session.jsonl"
    p.write_bytes(b"partial native row ")
    fence = p.stat().st_size
    write(p, row("continue", uuid="partial"), row("continue", uuid="complete"))
    assert [r["uuid"] for r in evidence(p, "continue", after_offset=fence)] == ["complete"]


@pytest.mark.parametrize("other", [
    "Ship 18 items, then stop.", "Ship 17 items; then stop.",
    "Ship 17 items, then go.", "Ship 17 items, stop then.",
    "Ship ⑰ items, then stop.", "Ship 17 items， then stop.",
])
def test_numbers_punctuation_and_order_are_preserved(tmp_path, other):
    p = tmp_path / "session.jsonl"
    write(p, row(other), row("Ship 17 items, then stop.", uuid="match"))
    assert [r["uuid"] for r in evidence(p, "Ship 17 items, then stop.")] == ["match"]


@pytest.mark.parametrize("message_first", [False, True])
def test_native_command_wrapper_not_output_or_prefix(tmp_path, message_first):
    p = tmp_path / "session.jsonl"
    name = "<command-name>/foo</command-name>"
    message = "<command-message>foo</command-message>"
    wrapper = "\n".join([message, name] if message_first else [name, message])
    wrapper += "\n<command-args>17, things</command-args>"
    write(p, row(wrapper + " other input"), row("<local-command-stdout>/foo 17, things</local-command-stdout>"),
          row(wrapper, uuid="command"))
    assert [r["uuid"] for r in evidence(p, "/foo 17, things")] == ["command"]
    assert not evidence(p, "/foo 18, things")
    assert not evidence(p, "/foo 17; things")
    assert not evidence(p, "/bar 17, things")


def test_long_structured_command_requires_whole_equality(tmp_path):
    p = tmp_path / "session.jsonl"
    args = "send " + "a" * 200
    wrapper = "<command-message>foo</command-message><command-name>/foo</command-name>"
    write(p, row(wrapper + "<command-args>" + args + " more</command-args>"),
          row(wrapper + "<command-args>" + args + "</command-args>", uuid="exact"))
    assert [(r["uuid"], r["match"]) for r in evidence(p, "/foo " + args)] == [("exact", "exact")]


def test_native_image_count_and_literal_text_are_distinct(tmp_path):
    p = tmp_path / "session.jsonl"
    image = {"type": "image", "source": {"type": "base64", "data": "AA=="}}
    def image_row(count, uuid):
        return row([{"type": "text", "text": " ".join(
            f"[Image #{n}]" for n in range(1, count + 1)) + "Inspect"}]
            + [image] * count, uuid=uuid)
    write(p, image_row(1, "too-few"), image_row(2, "right"), image_row(3, "too-many"),
          row("[Image #1] [Image #2]Inspect", uuid="literal"))
    assert [r["uuid"] for r in evidence(p, "Inspect", image_count=2)] == ["right"]
    assert [r["uuid"] for r in evidence(p, "[Image #1] [Image #2]Inspect")] == ["literal"]
    write(p, {"type": "attachment", "uuid": "queued-images",
              "attachment": {"type": "queued_command",
                             "prompt": "[Image #1] [Image #2]Inspect"}})
    assert [r["uuid"] for r in evidence(p, "Inspect", image_count=2)] == [
        "right", "queued-images"]


def test_meta_tool_result_interruption_and_background_rows_are_not_placement(tmp_path):
    p = tmp_path / "session.jsonl"
    sent = "continue"
    write(p, row(sent, isMeta=True), row(sent, isCompactSummary=True),
          row(sent, isSidechain=True), row(sent, interruptedMessageId="i"),
          row([{"type": "tool_result", "content": sent}]),
          {"type": "assistant", "message": {"content": sent}},
          row(sent, uuid="ordinary"))
    assert [r["uuid"] for r in evidence(p, sent)] == ["ordinary"]
    task = "<task-notification><task-id>t1</task-id><summary>continue</summary></task-notification>"
    write(p, row(task), queue(task, "enqueue"))
    assert not evidence(p, task)


def test_mixed_row_requires_two_hundred_normalized_characters(tmp_path):
    p = tmp_path / "session.jsonl"
    sent = "x" * 193 + " end 17"
    assert len(sent) == 200
    write(p, row("old text" + sent, uuid="mixed"),
          row(sent + sent, uuid="doubled"),
          row("old text " + sent.replace("17", "18"), uuid="wrong"),
          queue("old text " + sent, "enqueue"))
    assert not evidence(p, sent, allow_mixed=False)
    assert not evidence(p, sent[1:])  # 199 chars, strict equality only
    found = evidence(p, sent.replace(" end", "  \n\tend"))
    assert [(r["uuid"], r["match"]) for r in found] == [
        ("mixed", "mixed"), ("doubled", "mixed")]


def test_native_images_without_text_placeholders_are_still_structured(tmp_path):
    p = tmp_path / "session.jsonl"
    img = {"type": "image", "source": {"type": "base64", "data": "AA=="}}
    write(p, row([img, img, {"type": "text", "text": "Inspect"}], uuid="native"),
          row("Inspect", uuid="text-only"))
    assert [r["uuid"] for r in evidence(p, "Inspect", image_count=2)] == ["native"]


def test_compact_summary_cannot_supply_long_containment_or_short_equality(tmp_path):
    p = tmp_path / "session.jsonl"
    long = "x" * 250
    short = "short exact message"
    write(p, {"type": "system", "subtype": "compact_boundary"},
          row("summary prefix " + long + " summary suffix", isCompactSummary=True),
          row(short, isCompactSummary=True),
          row(short + "another short message", origin={"kind": "human"},
              promptSource="typed"),
          row(long, uuid="real-long"),
          row(short, uuid="real-short"))
    assert [e["uuid"] for e in evidence(p, long)] == ["real-long"]
    assert [e["uuid"] for e in evidence(p, short)] == ["real-short"]
