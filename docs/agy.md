# Antigravity workers

Antigravity workers run Google's `agy` CLI, with Gemini and the other models it
offers. The core commands are the same as for the other engines: create one with
`ccx new --engine agy`, then `send`, `steer`, `wait`, `report`, `peek`,
`compact`, `fork`, `stop` and `kill`, plus `answer` as on Claude. Fewer of the extras
are available. This page covers what's different.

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
- `ccx set` changes the name, model and effort any time. Model and effort apply
  from the next turn.

The handle is `agy:<uuid>`.

## One process per turn

An Antigravity worker has nothing running between turns. Each turn starts its
own `agy` process, which resumes the conversation, runs the turn and exits.

- Idle workers run no process and have no idle timeout. The next `send` resumes
  their conversation.
- `stop` asks agy to cancel the running turn. agy normally stops the command it
  was running too.
- `kill` ends the turn and leaves the worker `stopped`. `send` or `resume`
  brings it back.
- `ccx shutdown --engine agy` ends every running Antigravity turn.

## Reading a worker

`peek`, `report`, `history`, `context` and `events` work as on the other
engines. `context` shows tokens used and the window percentage. In `history`, a
compaction is one line with no summary to print, and a turn started by `answer`
shows your answers.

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
- `compact` runs agy's `/compact` as a turn. `report` keeps the last reply. The
  new context size appears after the next turn.
- A steer is refused while a compact runs, and a compact is refused while a
  question is waiting.

## Forking a conversation

`ccx fork "$G"` makes a new worker with an independent Antigravity conversation
and a snapshot of the source's history. Start from a settled worker that has
already opened a conversation. Answer any pending question before forking, and
close the source in agy's own interface if it is open there.

The fork takes the source's working directory, model and effort by default.
Add a prompt and `--wait` to run a first turn on the child. A promptless
fork starts no model turn. The installed agy must advertise ACP session
forking. This was verified with agy ACP 1.6.0.

Supply `--worker-id` with a UUID you keep if you need to retry after an
interruption. A confirmed fork reuses the original snapshot, even after the
source moves on. If agy loses its reply before CCX can confirm the child,
CCX reports an incomplete fork and preserves the ID to prevent submitting
the native fork twice.

## Usage and caps

```bash
ccx usage --engine agy
```

agy meters its models in groups, each with its own 5-hour and 7-day windows,
and this prints every group. Plain `ccx usage` leaves Antigravity out. Reading
usage starts no turn and spends nothing.

`--cap-5h` and `--cap-7d` on `new` and `send` apply to the group of the worker's
model:

- **Already over the cap:** the message is refused before it's delivered, with
  exit code 7. If usage can't be read at that moment, it is refused too (exit
  code 3).
- **Reached during the turn:** ccx checks once a minute and interrupts the
  turn. A waiting `send` exits 7. The worker stays idle, and the next `send`
  continues it.

A cap needs to know the worker's model: pass `--model`, or use caps after the
worker's first turn. A cap on a `steer` is only checked before the steer is
delivered. `--cap-opus` is Claude-only.

## Waiting from another agent

Antigravity workers have no notifications. `--notify-parent` and `--settle` are
refused. Use `ccx wait`.

That includes a Codex parent, which ccx lets block on these workers. Codex
moves a long command to the background after about a minute, so wait in short
calls and repeat while the worker is busy:

```bash
ccx wait "$G" --timeout 45
```

An Antigravity worker can run `ccx` itself to start its own workers, and waits
for them with `ccx wait`.

## Not supported

These features are unavailable:

- `attach` and `import`.
- `logs`. Read a worker with `peek`, `report` and `history`, or in Python with
  `conversation()`.
- `approve`, `reject` and `respond`: there are no permission requests or MCP
  forms to answer.
- Variables (`--var`, `--vars-from`, `ccx vars`) and controllers.
- `reconcile`, `notify`, `wait --next-turn` and `wait --after-turn`.
- Images. An image path in a message stays text.
- The background-work summary: agy doesn't report commands left running.
- [RPC](rpc/README.md). Use the CLI or the [Python API](python/README.md).

## Known limitations

- **Don't use the same conversation from `agy` itself.** While agy has a
  worker's conversation open in its own interface, ccx refuses to start a turn.
  Close it there first. Turns you run there between ccx turns don't show in
  `ccx report`.
- **agy's protocol can change.** ccx talks to `agy acp`. Tested with agy 1.5.29.
- **A long quiet turn is normal.** agy can run a command for minutes without
  reporting anything. ccx has no inactivity timeout; use `ccx peek`, and `stop`
  if it's stuck.
- **A killed turn can leave a command running.** If the turn's process dies or
  has to be killed, a command it started may keep running.
- **A steer sent just as agy asks a question** can leave the question shown as
  pending after it was overtaken. Answer it or send a new message.
- **Worker journals grow.** ccx keeps each worker's events and conversation in
  its store and doesn't prune them yet.
- **No thinking text.** `peek` and the conversation show messages and tool
  calls, not the model's reasoning.
