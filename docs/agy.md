# Antigravity workers

Antigravity workers run Google's `agy` CLI, with Gemini and the other models it
offers. The core commands are the same as for Claude and Codex workers: create
one with `ccx new --engine agy`, then `send`, `steer`, `wait`, `report`, `peek`,
`answer`, `compact`, `stop` and `kill`. Fewer of the extras are available. This
page covers what's different.

## Creating one

```bash
G=$(ccx new --engine agy --cwd ~/repo --model gemini-4-neon --effort high \
      "Inspect the failing tests")
ccx wait "$G" && ccx report "$G"
```

- **Install and sign in first.** `agy` must be on your `PATH` and signed in;
  check that it starts on its own. ccx uses that login as it is. It reads no
  credentials and changes nothing in agy's own configuration.
- **Models** use the ids from `ccx models --engine agy`, which also lists the
  efforts each model takes. An unknown model or effort is refused before
  anything is created. Without `--model` and `--effort`, agy's own default
  decides.
- **Project context** works as it does in agy: the worker reads its project
  files and configuration from its folder.
- **Permissions** are always full. `--permissions restricted` is refused. See
  [Permissions](permissions.md).
- `ccx set` changes the name any time, and the model and effort while the worker
  is idle or stopped. They apply from its next turn.

The handle is `agy:<uuid>`.

## One process per turn

An Antigravity worker has nothing running between turns. Each turn starts its
own `agy` process, which resumes the conversation, runs the turn and exits.

- An idle worker uses no memory and has no idle timeout. Its conversation stays
  in agy, and the next `send` continues it.
- `stop` cancels the running turn, and agy stops the command it was running.
- `kill` ends the turn and leaves the worker `stopped`. `send` or `resume`
  brings it back.
- `ccx shutdown --engine agy` ends every running Antigravity turn.

## Reading a worker

`peek`, `report`, `context` and `events` work as on the other engines. `context`
shows tokens used and the window percentage.

## Questions

When agy asks a question, the turn ends and the worker becomes `waiting`.
`ccx wait` exits with code 4, and `ccx peek` shows the question and its options.

```bash
ccx answer "$G" "blue" --wait
ccx answer "$G" --option 1 "blue" --option 2 "small"   # several questions at once
```

The answer starts a new turn. A plain `ccx send` to a waiting worker is taken as
a free-text answer.

## Steering and compacting

- `steer` adds your message to the running turn. agy takes it together with
  what it was already doing, and the turn's reply covers both. It is refused
  when no turn is running.
- `compact` runs agy's own `/compact` as a turn. It keeps the worker's last
  reply, and `ccx report` still prints it afterwards. The smaller context size
  shows only after the next turn.
- A steer is refused while a compact runs, and a compact is refused while a
  question is waiting.

## Usage and caps

```bash
ccx usage --engine agy
```

agy meters its models in groups, each with its own 5-hour and 7-day windows.
`ccx usage` prints every group. Reading usage starts no turn and spends
nothing.

`--cap-5h` and `--cap-7d` on `new`, `send` and `steer` apply to the group of the
worker's model:

- **Already over the cap:** the message is refused before it's delivered. Exit
  code 7. It is also refused if usage can't be read at that moment.
- **Reached during the turn:** ccx checks once a minute and interrupts the
  turn. The worker stays idle, and the next `send` continues it.

`--cap-opus` is Claude-only.

## Waiting from another agent

Antigravity workers send and receive no notifications: `--notify-parent` and
`--settle` are refused. Whoever starts one waits with `ccx wait`.

That includes a Codex parent, which ccx lets block on these workers. Codex
moves a long command to the background after about a minute, so wait in short
calls and repeat while the worker is busy:

```bash
ccx wait "$G" --timeout 45
```

An Antigravity worker can run `ccx` itself to start its own workers, and waits
for them with `ccx wait`.

## Not supported

These are refused with `... is not supported for agy workers`:

- `attach`, `fork` and `import`.
- `history` and `logs`. Read a worker with `peek` and `report`, or in Python
  with `conversation()`.
- `approve`, `reject` and `respond`: there are no permission requests or MCP
  forms to answer.
- The background-work summary: agy doesn't report commands left running.
- Variables (`--var`, `--vars-from`, `ccx vars`) and controllers.
- `reconcile`, `notify`, `wait --next-turn` and `wait --after-turn`.
- Images. An image path in a message stays text.
- [RPC](rpc/README.md). Use the CLI or the [Python API](python/README.md).

## Known limitations

- **Don't use the same conversation from `agy` itself.** While a ccx worker owns
  a conversation, opening it in agy's own interface can leave the two with
  different histories. ccx can't detect this.
- **agy's protocol can change.** ccx talks to `agy acp`. Tested with agy 1.5.29.
- **A long quiet turn is normal.** agy can run a command for minutes without
  reporting anything. ccx has no inactivity timeout; use `ccx peek`, and `stop`
  if it's stuck.
- **A killed turn can leave a command running.** `stop` ends agy's command with
  the turn. If the turn process itself dies or has to be killed, a command it
  started may keep running.
- **A steer sent just as agy asks a question** can leave the question shown as
  pending after it was overtaken. Answer it or send a new message.
- **Worker journals grow.** ccx keeps each worker's events and conversation in
  its store and doesn't prune them yet.
- **No thinking text.** `peek` and the conversation show messages and tool
  calls, not the model's reasoning.
- **Deleting conversations in agy** (`agy conversations clean`) leaves each
  one's `brain/<id>` folder in agy's data directory.
