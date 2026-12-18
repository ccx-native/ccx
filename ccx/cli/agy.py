"""CLI commands for agy (Antigravity CLI) workers."""

from __future__ import annotations

import json
import sys

from ccx.constants import EXIT_ERROR

# Commands an agy worker supports; every other worker command is refused.
SUPPORTED = frozenset({
    "new", "send", "wait", "report", "peek", "stop", "kill", "set", "resume",
    "context", "models", "steer", "compact", "usage", "answer",
})
# Commands the shared code runs for agy targets too (mixed engines allowed).
SHARED = frozenset({"fork", "report", "history", "events", "follow"})


def _emit(value) -> None:
    print(json.dumps(value, indent=2, ensure_ascii=False))


def _fail(message: str, code: int = EXIT_ERROR) -> None:
    print(message, file=sys.stderr)
    raise SystemExit(code)


def _waiting_exit(result: dict) -> None:
    """Exit 4 when the turn ended on a question, naming how to answer."""
    if result.get("state") != "waiting":
        return
    from ccx.constants import EXIT_WAITING
    print(f"[ccx] {result['worker']} is waiting for an answer: "
          f"ccx peek {result['worker']} --status, then ccx answer", file=sys.stderr)
    raise SystemExit(EXIT_WAITING)


def refuse(command: str) -> None:
    _fail(f"ccx {command}: {command} is not supported for agy workers")


def _client():
    from ccx.agy.client import AgyClient
    return AgyClient()


def _prompt(args, *, required: bool) -> str | None:
    from ccx.cli.codex import _prompt as prompt_from_args
    return prompt_from_args(args, required=required)


def _refuse_flags(command: str, args, *names: str) -> None:
    for name in names:
        value = getattr(args, name, None)
        if value not in (None, False, [], ()):
            flag = "--" + name.replace("_", "-")
            _fail(f"ccx {command}: {flag} is not supported for agy workers")


def _caps(args) -> dict | None:
    from ccx.claude.usage import _caps_from_args
    return _caps_from_args(args)


def _run(command: str, function):
    from ccx.errors import CcxError
    try:
        return function()
    except CcxError as error:
        _fail(f"ccx {command}: {error}", error.exit_code)


def handler(args, store):
    """The handler for ``args`` when it targets agy, else None."""
    command = args.cmd
    if command == "new":
        return cmd_new if args.engine == "agy" else None
    if command == "models":
        return cmd_models if args.engine == "agy" else None
    if command == "usage":
        return cmd_usage if getattr(args, "engine", None) == "agy" else None
    if command in SHARED or (command == "peek" and getattr(args, "status", False)):
        return None
    targets: list[str] = []
    extra = getattr(args, "extra_shorts", None) if command == "peek" else None
    if extra:
        from ccx.store.discovery import resolve_worker
        for value in [args.target, *extra]:
            try:
                targets.append(resolve_worker(value))
            except Exception:
                return None
    for field in () if extra else ("target", "targets"):
        value = getattr(args, field, None)
        if isinstance(value, str):
            targets.append(value)
        elif isinstance(value, list):
            targets.extend(v for v in value if isinstance(v, str))
    if not targets:
        return None
    engines = set()
    for target in targets:
        try:
            engines.add(store.resolve(target).engine)
        except Exception:
            return None  # let the command report the bad target its own way
    if "agy" not in engines:
        return None
    if len(targets) > 1:
        return lambda _args: _fail(f"ccx {command}: name one agy worker at a time")
    if command not in SUPPORTED:
        return lambda _args: refuse(command)
    return globals()[f"cmd_{command}"]


def cmd_new(args) -> None:
    _refuse_flags("new", args, "agent", "append_system_prompt", "allowed_tools",
                  "disallowed_tools", "add_dir", "permission_mode", "sandbox",
                  "approval_policy", "var", "vars_from", "notify_parent", "settle")
    if args.permissions not in (None, "full"):
        _fail("ccx new: agy workers run with full permissions only")
    prompt = _prompt(args, required=False)
    wait = bool(args.wait)
    if wait and prompt is None:
        _fail("ccx new: --wait needs a prompt")
    result = _run("new", lambda: _client().create(
        cwd=args.cwd, name=args.name, model=args.model, effort=args.effort,
        prompt=prompt, worker_id=args.worker_id, wait=wait, timeout=args.timeout,
        caps=_caps(args)))
    if args.json:
        _emit(result)
        return
    print(result["worker"])
    if wait and result.get("reply") is not None:
        print(result["reply"])
        _waiting_exit(result)
    elif wait:
        report = result.get("report") or {}
        _fail(f"ccx new: turn did not complete: {report.get('note') or report.get('status')}", 6)


def cmd_send(args) -> None:
    _refuse_flags("send", args, "var", "vars_from", "notify_parent", "settle")
    text = _prompt(args, required=True)
    wait = not args.no_wait
    from ccx.errors import DeliveryRejected, TurnIncomplete
    try:
        result = _client().send(args.target, text, wait=wait, timeout=args.timeout,
                                delivery_id=args.delivery_id, caps=_caps(args))
    except DeliveryRejected as error:
        _fail(f"ccx send: {error}", error.exit_code)
    except TurnIncomplete as error:
        if args.json:
            _emit({"worker": args.target, "status": error.turn_status or "incomplete",
                   "error": str(error), "turn_id": error.turn_id, "settled": False})
        else:
            print(f"ccx send: {error}", file=sys.stderr)
        raise SystemExit(error.exit_code)
    except Exception as error:
        from ccx.errors import CcxError
        if isinstance(error, CcxError):
            _fail(f"ccx send: {error}", error.exit_code)
        raise
    if args.json:
        _emit(result)
        return
    print(result["worker"])
    print(f"delivery_id: {result['delivery_id']}")
    if result["settled"]:
        print(result["reply"] or "")
        _waiting_exit(result)


def cmd_answer(args) -> None:
    _refuse_flags("answer", args, "notify_parent")
    from ccx.cli.commands._common import _has_structured_answer_args, _resolve_prompt_source
    from ccx.errors import CcxError
    try:
        text = _resolve_prompt_source(args, "text", "answer",
                                      required=not _has_structured_answer_args(args))
    except CcxError as error:
        _fail(f"ccx answer: {error}", error.exit_code)
    wait = bool(args.wait)
    result = _run("answer", lambda: _client().answer(
        args.target, text, request_id=args.request_id,
        options=[tuple(pair) for pair in args.option or []] or None,
        text_answers=[tuple(pair) for pair in args.text_answer or []] or None,
        wait=wait, timeout=args.timeout))
    if args.json:
        _emit(result)
        return
    print(result["worker"])
    print(f"delivery_id: {result['delivery_id']}")
    if result["settled"]:
        print(result["reply"] or "")
        _waiting_exit(result)


def cmd_wait(args) -> None:
    _refuse_flags("wait", args, "next_turn", "after_turn", "known_input", "settle",
                  "wake_grace")
    result = _run("wait", lambda: _client().wait(args.target, timeout=args.timeout))
    if args.json:
        _emit(result)
    else:
        last = result.get("last_turn") or {}
        line = f"{result['worker']}: {result['status']}"
        if last.get("status"):
            line += f" (last turn {last['status']}"
            line += f": {last['error']})" if last.get("error") else ")"
        print(line)
    if result["timed_out"]:
        raise SystemExit(6)
    if (result.get("last_turn") or {}).get("status") in ("failed", "interrupted"):
        raise SystemExit(6)
    if result["state"] == "waiting":
        from ccx.constants import EXIT_WAITING
        raise SystemExit(EXIT_WAITING)


def cmd_peek(args) -> None:
    result = _run("peek", lambda: _client().peek(args.target))
    if args.json:
        _emit(result)
        return
    print(f"{result['worker']}: {result['state']}  model={result.get('resolved_model') or result.get('model') or 'default'}")
    pending = result.get("pending_input")
    if pending:
        print(f"awaiting=question request_id={pending['request_id']}")
        for number, question in enumerate(pending["questions"], 1):
            labels = " | ".join(option["label"] for option in question["options"])
            print(f"  {number}. {question['question']}" + (f" [{labels}]" if labels else ""))
    last = result.get("last_turn") or {}
    if last.get("status") and result["state"] != "busy":
        print(f"last turn: {last['status']}" + (f" ({last['error']})" if last.get("error") else ""))
    items = result["items"]
    if args.tail is not None:
        items = items[-args.tail:]
    width = args.max_chars or (None if args.full else 600)
    for item in items:
        kind = item["kind"]
        if kind == "user":
            label = "steer" if item.get("prompt_kind") == "steer" else "prompt"
            print(f"> {label} ({item.get('delivery_id')})")
        elif kind == "agent" and not args.tools_only:
            text = item["text"]
            if width and len(text) > width:
                text = text[:width] + "…"
            print(f"agent: {text}")
        elif kind == "tool" and not args.text_only:
            extra = f" exit={item['exit_code']}" if item.get("exit_code") is not None else ""
            print(f"tool {item.get('name')}: {item.get('title') or ''} [{item.get('status')}{extra}]")
        elif kind == "permission" and not args.text_only:
            print(f"permission {item.get('decision')}: {item.get('title')}")
        elif kind == "truncated":
            print(f"… earlier output of this turn not shown ({item['skipped_bytes']} bytes"
                  + (f", {item['skipped_events']} events" if item.get("skipped_events") else "")
                  + ")")
        elif kind == "turn-end":
            print(f"turn {item.get('status')}" + (f": {item['error']}" if item.get("error") else ""))


def cmd_steer(args) -> None:
    text = _prompt(args, required=True)
    result = _run("steer", lambda: _client().steer(
        args.target, text, delivery_id=args.delivery_id, caps=_caps(args),
        timeout=args.timeout))
    if args.json:
        _emit(result)
        return
    print(result["worker"])
    print(f"delivery_id: {result['delivery_id']}")
    if not result["accepted"]:
        _fail(f"ccx steer: delivery {result['delivery_id']} was not steered "
              f"(status: {result['delivery_status']})", 5)
    if result["duplicate"]:
        print(f"already steered (delivery {result['delivery_status']})")
    else:
        print("steered into the running turn")


def cmd_compact(args) -> None:
    _refuse_flags("compact", args, "notify_parent", "settle")
    result = _run("compact", lambda: _client().compact(
        args.target, wait=not args.no_wait, timeout=args.timeout,
        operation_id=args.operation_id))
    if args.json:
        _emit(result)
        return
    print(f"{result['worker']}: compact {result['operation_status']} "
          f"(operation {result['operation_id']})")
    if result["compacted"]:
        before = result["tokens_before"]
        print((f"context before: {before} tokens; " if before is not None else "")
              + "the compacted size shows after the next turn")


def cmd_usage(args) -> None:
    for flag in ("summary", "cached", "tokens", "set_source"):
        if getattr(args, flag, None):
            _fail(f"ccx usage: --{flag.replace('_', '-')} is not supported for agy")
    from ccx.agy.client import AgyClient
    result = _run("usage", AgyClient.usage)
    if args.json:
        _emit(result)
        return
    print("agy usage (each group shares its limits)")
    for window in result["windows"]:
        resets = f"  resets {window['resets_at']}" if window.get("resets_at") else ""
        print(f"  {window['group']:<24} {window['label']:<3} "
              f"{window['used_percent']:5.1f}% used{resets}")


def cmd_stop(args) -> None:
    result = _run("stop", lambda: _client().stop(args.target))
    if args.json:
        _emit(result)
    elif result["requested"]:
        print(f"{result['worker']}: stop requested for {result['turn_ref']}")
    else:
        print(f"{result['worker']}: {result['reason']}")


def cmd_kill(args) -> None:
    timeout = args.timeout if args.timeout else 15.0
    result = _run("kill", lambda: _client().kill(args.target, timeout=timeout))
    if args.json:
        _emit(result)
    else:
        print(f"{result['worker']}: stopped")


def cmd_resume(args) -> None:
    result = _run("resume", lambda: _client().resume(args.target))
    if args.json:
        _emit(result)
    else:
        print(f"{result['worker']}: {result['state']}")


def cmd_set(args) -> None:
    _refuse_flags("set", args, "permissions", "restart")
    client = _client()
    results = []
    if args.name is not None:
        from ccx.workers import WorkerClient
        results.append(_run("set", lambda: WorkerClient().set_name(args.target, args.name)))
    if args.model is not None:
        model = None if args.model in ("", "default") else args.model
        results.append(_run("set", lambda: client.set_model(args.target, model)))
    if args.effort is not None:
        effort = None if args.effort in ("", "default") else args.effort
        results.append(_run("set", lambda: client.set_effort(args.target, effort)))
    if not results:
        _fail("ccx set: nothing to set (use --name, --model or --effort)")
    if args.json:
        _emit(results[-1] if len(results) == 1 else results)
        return
    final = results[-1]
    if "model" in final:
        print(f"{final['worker']}: model={final['model'] or 'default'} "
              f"effort={final['effort'] or 'default'} (next turn)")
    else:
        print(f"{final['worker']}: name={final['name']}")


def cmd_context(args) -> None:
    result = _run("context", lambda: _client().context(args.target))
    if args.json:
        _emit(result)
        return
    tokens = result.get("tokens_used")
    if tokens is None:
        print(f"{result['worker']}: no context measurement yet")
    else:
        print(f"{result['worker']}: {tokens} of {result.get('window_size')} tokens "
              f"({result.get('percent_used')}%)")


def cmd_models(args) -> None:
    from ccx.agy.client import AgyClient
    models = _run("models", lambda: AgyClient.models(refresh=bool(args.refresh)))
    if args.json:
        from ccx.workers import _agy_models_catalog
        _emit([_agy_models_catalog(False)])
        return
    print("agy models")
    for entry in models:
        efforts = ", ".join(entry["efforts"]) or "-"
        print(f"  {entry['id']:<32} {entry['name']:<28} efforts: {efforts}")
