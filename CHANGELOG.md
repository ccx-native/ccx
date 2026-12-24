# Changelog

All notable changes to ccx are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Codex conversation items now show async messages and their questions.
  `message.completed` tells you when a completed message is ready to read.
  Use `question_reply` with `turn.deliver` to answer in the same format as
  Codex's apps. A turn's final answer takes precedence over mid-turn messages.
- Reports have `earlier_answers`. When a steer reaches Codex after the turn
  has answered, Codex answers again in the same turn: `text` is still the last
  answer, and `earlier_answers` keeps the ones before it.
- `CCX_INSTANCE_FILE` (Linux): for VMs restored from one snapshot, it lets
  ccx tell VM starts apart, so a new VM never signals an unrelated process
  that reuses an earlier VM's process ID. Once a store has been used with it,
  ccx refuses that store to processes without it. Unset, nothing changes.

### Fixed

- A Claude worker that compacts by itself in the middle of a turn no longer
  shows as `idle` while it keeps working. Before, a wait could return early
  and a message could be sent into the running turn.
- Claude workers whose host died mid-turn now show as failed and can receive a new message.
- ccx now works with its root on Linux NFS, including Amazon EFS. Some
  store locks failed there with "Bad file descriptor" (codexd could not
  start, and some sends and settlements failed) because NFS needs a
  writable file for an exclusive lock.
- A message to a stopped Codex worker could fail with "Codex could not
  resume to an idle state ... unloaded during resume" when codexd was
  unloading the worker at that moment, for example a few seconds after
  a read had touched it. The failed attempt also marked the worker as
  killed. CCX now waits for the unload to finish and resumes the worker,
  and only marks a worker killed when it was.
- A message sent to a Claude worker right after answering its question
  (`input.answer`, `ccx answer`) could become the answer itself. Claude keeps
  its question box on screen until it receives ccx's answer, and the message
  was typed into that box, so the question was answered with the message's
  text, the real answer was lost, and the message ran a second time later.
  The same could happen right after approving or rejecting a permission.
  CCX now waits until Claude has received the answer, plus one second,
  before it types the next message.
- When a Claude worker crashes or is killed in the middle of a turn, the
  calling worker is now notified, with status `unknown` and the reason.
  Before, that notification waited forever.
- The notification service no longer keeps a CPU core about 15–25% busy
  while it waits. It rereads a notification only when the worker's files
  change, or every 10 seconds. It also removes old delivered notifications
  every hour, not only when it starts.
- Asking for the reply of one Claude turn (`worker.report` with `turn_ref`,
  or `worker.wait` with `include_report`) no longer fails with "No verified
  completed reply" when the turn was started without `ccx send`, for example
  by a notification, and a steer joined it, arrived just after it ended, or
  failed. The reply is now read from the conversation.
- Asking for the reply of one Codex turn no longer fails with "This is a
  compaction turn" when Codex compacted the context automatically during that
  turn. Only a turn that did nothing but compact has no reply.
- When a Claude worker stops before it confirms a message, a caller waiting
  for a notification about it is now told the message failed and may have
  run, once its delivery deadline passes. Before, it waited until someone
  checked that message. The same now applies to a Codex message whose
  delivery deadline passes while the Codex service is not running.
- Sending to a Claude worker with a time limit longer than 10 minutes no
  longer fails with `invalid_request`.
- Starting several Claude workers at once no longer leaves a worker stuck at
  Claude's folder trust prompt until its start times out. Another Claude
  saving `.claude.json` at the same moment could drop the trust that CCX had
  just written. CCX now writes it while holding the lock Claude uses for
  that file, which makes this rare. Claude still saves without the lock when
  the lock is busy, so if the prompt appears anyway for a folder CCX trusted,
  CCX selects "Yes, I trust this folder" and the worker starts. CCX never
  answers the prompt for a folder it did not trust. If Claude holds the lock
  past the request's time limit, nothing is written and the request can be
  retried; a worker being created can be retried with the same ID.
- Retrying the creation of a Claude worker whose first start failed now
  starts it again. Before, every retry failed with "Claude startup is not
  confirmed". This happened when Claude stopped at a prompt before starting
  its session, for example the folder trust prompt after two workers started
  at the same moment, or when the worker's process ended during startup.
  CCX starts it again only when the worker's processes are gone and its
  conversation is still empty, and trusts the folder again first.
- A Codex message sent in `auto` mode is no longer refused when a turn
  starts while it is being sent; it joins that turn. It is also delivered
  when the Codex service stopped during a turn: CCX starts the service
  again instead of refusing.
- When a new Claude turn takes a queued message, and that turn's prompt
  includes an image, the message is now reported as part of the new turn.
  Before, it was reported as part of the turn that had already finished.
  The same now applies when the worker stopped before CCX saw the new turn.
- A Claude message with an image whose text names the image, such as
  "explain [Image #1]", is no longer reported as not delivered when CCX
  checks it after the worker stops.
- Sending to a Codex worker no longer makes the Codex service reread every
  earlier message to that worker. With a long history this took about a
  second of CPU per message; it now reads only new or changed messages.
- After most automatic compactions, Claude's summary appeared in the
  conversation as if the user had written it. It is now part of the
  compaction item, as after other compactions. If ccx can't tell which
  compaction a summary belongs to, the summary is a `system-text` item with
  `nativeType: "compact_summary"`.
- When a Claude worker compacts after answering a prompt that ccx didn't
  send, `ccx report` still gives the answer. Before, it said there was no
  reply. The worker can also be forked, instead of being refused as busy.

## [0.4.1] - 2026-12-02

### Fixed

- On WSL and macOS, a message to a Claude worker no longer picks up the image
  in your clipboard. In ccx 0.4.0, a send to an idle Claude worker could make
  Claude attach that image to the message. ccx then didn't recognize the
  message and sent it a second time.
- A message to a Claude worker that ends in `[I` or `[O`, or has one where
  ccx splits a long message, now arrives whole. Claude dropped those two
  characters, so ccx sent the message twice and then reported it failed.
- A Codex send no longer fails with "Codex response did not match this
  worker" (exit 6) after the message was delivered. ccx 0.4.0 read every
  earlier message of the worker before confirming a send, which took about a
  second on workers with a long history. It no longer does, and if the Codex
  daemon still answers late, `ccx send` waits for the recorded result.

## [0.4.0] - 2026-12-01

### Added

- RPC `turn.send` accepts `literal_text: true`, which sends the text exactly as
  written: a line that is only an image path stays text.
- RPC `turn.deliver` sends one message, or steers one with `mode: steer_only`
  or `auto`, and waits until it lands, not for the reply. It returns
  `delivered` with `placement` (`new_turn` or `current_turn`) and `turn_ref`,
  or `failed` with `code`, `reason` and `may_have_run`. After a lost reply or
  a timeout, repeat the call with the same delivery ID to get the same result.
  `system.info` with `include_features: true` lists it.

### Changed

- A steer sent during a Claude tool call now reaches Claude when that call
  ends. Before, it arrived one tool call later.
- You can steer a busy Claude worker several times in a row. Up to eight
  steers can wait behind the one being delivered. They arrive in order, each
  with its own delivery ID. Before, another steer was refused until the first
  arrived. `ccx stop` now goes through while steers wait. It cancels the
  steers ccx hasn't pasted yet. A steer ccx already pasted may still run, as a
  new turn after the stop, so it ends as `delivery-failed` with
  `may_have_run: true`.
- Every Claude send and steer now ends within 20 minutes. ccx pastes a
  message at most twice. If it doesn't show up after 30 s of idle time
  (before, 5 s), ccx pastes it once more. A steer that the running turn didn't
  take is pasted again as a new message once that turn ends
  (`started-next-turn`). If ccx still can't confirm the message, the delivery
  ends as `rejected` with code `delivery-failed`; `may_have_run: true` says it
  may have run. Before, it could stay `unknown` or pending.
- A delivery that may have run exits 6 in `ccx send`, `ccx steer` and
  `ccx reconcile`, with "don't resend". Python `send()` and `steer()` raise
  `SendIndeterminate` or `SteerIndeterminate`. Exit 5 still means the message
  was refused and didn't run.
- A Codex delivery now ends within 30 s. If ccx had already sent it and Codex
  doesn't confirm it by then, it ends as `delivery-failed` with
  `may_have_run: true`, and a later confirmation doesn't change that. Old Codex
  deliveries that never ended are closed the same way when the new Codex
  daemon starts.
- A Codex send refused before it reached Codex, for example while the worker
  was resuming, is now recorded as `rejected` under its delivery ID. Send it
  again with a new ID. Before, nothing was recorded and the same ID could be
  retried.
- After upgrading, run `ccx shutdown --engine codex` before sending to Codex
  workers. It stops them and keeps their history. Until then ccx refuses
  those sends.
- After upgrading, restart running Claude workers: `ccx kill <id>`, and the
  next send revives the worker with its history. Until then ccx refuses sends
  and steers to them (exit 3, "restart it: ccx kill <id>"), and nothing is
  sent.
- Claude workers send the next message about 0.5 s after startup or the
  previous turn ends, down from 4–5 s. Claude Code's hook helper starts
  about 100 ms faster before each turn and around each tool call.

### Fixed

- When ccx can't confirm that Claude received a message, the worker no longer
  refuses every later send until `ccx kill`. The delivery ends (see Changed)
  and later messages go through.
- ccx pastes a message into an idle Claude worker only after clearing its
  input box worked. If the clear fails, that message fails instead. Before, a
  failed clear could leave old text that joined the next message.
- A steer that Claude took in during a later turn, for example one started by
  a background task, is now reported on that turn (`started-next-turn`).
  Before, it was reported on the turn it was aimed at, which had already
  ended.
- If Claude Code changes how it records messages, ccx no longer sends each
  message twice. When Claude accepted a message but ccx can't find it in the
  transcript, the delivery ends as `delivery-failed` (event
  `semantic_matcher_unmatched` in the worker's events).
- A message with a bidirectional text mark (such as U+200F, common in Arabic
  or Hebrew text) now reaches Claude. Claude Code ignored the first Enter while
  one was in its input box, so ccx gave up with `not_submitted`. ccx now
  removes these marks before sending; Claude Code removed them anyway.
- A message with U+2028 or U+2029 line separators is now confirmed delivered.
- A send refused after Claude started a turn with different text now says so
  for as long as the refusal lasts. Before, the reason changed to a generic
  one after five minutes.
- A message to a Claude worker that contains an invisible character, such as
  U+2060 copied in with other text, no longer leaves the worker refusing every
  later send until `ccx kill`. Claude Code removes these characters, so ccx
  couldn't confirm the message arrived. ccx now also ignores whitespace layout
  and compatibility forms when it checks.
- An `auto` send now restarts an idle Claude worker whose host was killed
  without shutting down, for example by a container restart. Before, it failed
  with `unavailable` until a `new_turn_only` send restarted it.
- An invalid `turn.send` mode now gets an error that names the valid modes,
  `new_turn_only` and `auto`. Before, it pointed to `turn.steer`, which is not
  an RPC operation.
- When `CCX_ROOT` is too long for socket paths, ccx now always uses
  `/tmp/ccx-u<uid>`. This fixes unreachable workers when shells and services
  have different `XDG_RUNTIME_DIR` settings.
- An `auto` send to Claude during compaction or a question now gets a busy
  refusal, and you can send it again with the same delivery ID once the
  worker is free. Before, ccx asked you to reconcile and refused every later
  send with that ID.
- `ccx fork` of a Codex worker no longer refuses with "source has a pending
  original send" forever after a send whose reply was lost. Once a later send
  to that worker is accepted, the lost one no longer blocks.
- `ccx fork` of a stopped Codex worker no longer refuses with "native thread
  is not idle" once Codex has unloaded its conversation.
- A Claude send refused during compaction now gives `compaction-busy` instead
  of `busy`.
- A report for a Codex compaction turn now says there is no reply
  (`invalid_request`, reason `compaction_turn`). Before, it said the worker
  was unavailable.

## [0.3.0] - 2026-11-13

### Added

- Messages can carry images, for Claude and Codex workers alike. In `new`,
  `send`, `steer` or `fork`, a line that is only the absolute path of an
  existing .png, .jpg, .jpeg, .gif or .webp file is sent as an image. Other
  lines stay text, including a path inside a sentence.

### Changed

- On a Claude worker, a message that is only a `~/` image path now stays text;
  use an absolute path to send the image.

### Fixed

- A Claude worker now waits for each image to load, up to 15 seconds, before
  ccx presses Enter. Before, a large image could get the send rejected because
  Enter arrived while the image was still loading.

## [0.2.0] - 2026-11-12

### Added

- `ccx models` lists the models Claude and Codex offer: the id to pass to
  `--model`, the display name, the model a Claude alias such as `opus` points
  to now, and the efforts each model supports. `--json` prints the lists as
  JSON, and `WorkerClient.models()` returns them in Python. Lists are kept for
  24 hours, and Claude's is fetched again after a Claude Code update;
  `--refresh` fetches them now.
- `ccx history` reads past conversations of the workers you name as text, or
  searches them. With no options it shows recent turns as an outline;
  `--turns` reads exact turns or one message; `--grep`, `--cmd` (the commands
  a tool call ran) and `--errors` list matching messages, newest first, each
  with its address (`#TURN.N`, the same numbers as `ccx logs`). `--role`,
  `--since`/`--until`, `-C` and the `chat`, `trace` and `map` views narrow
  and shape the output. Reasoning is never shown. Codex histories are read
  from Codex's local history database when possible, which takes
  milliseconds instead of minutes on long threads.
- Up to 8 terminals can use `ccx attach` on the same Claude worker. They
  share its screen and can all type, and Ctrl-Z detaches only that terminal.
  The screen takes the smallest size among them.
- `ccx logs` items on Claude workers carry their own time (`startedAtMs`, and
  `completedAtMs` for tool calls), injected Claude rows are marked `meta`, and
  Codex notification results keep their `namespace`.

### Changed

- Claude hosts no longer re-read a worker's whole transcript after every turn.
  Context and model readings update from what Claude wrote since the last
  reading, so long-lived workers stay fast and use little memory.
- Steering a busy Claude worker no longer rescans its whole transcript while
  waiting for Claude to accept the message.
- `ccx peek` on a Claude worker reads only recent turns, as Codex peek
  already does: the last two prompts, or more when they hold less than peek
  shows. Turns in that window show no turn number. `--since-turn` still
  reads the whole history.
- `ccx report` and `ccx logs --tail` read long transcripts from the end much
  faster.
- On Claude workers, a steer or task notification that arrives while Claude is
  working now stays in that turn, as it already did on Codex. Claude turn numbers
  in `ccx logs` and `ccx peek --since-turn` change once.

### Deprecated

- `ccx logs --format rendered` prints a deprecation note and will be removed.
  Read a conversation as text with `ccx history`; programs keep the default
  JSON. `CcxClient.logs()` in Python is unchanged.

### Removed

- The per-worker `transcript.json` file and the worker record's
  `transcriptJson` field. `ccx logs` still renders the conversation on demand.

### Fixed

- A Claude worker now gets a fresh idle timeout when its last background
  task finishes. Before, if the timeout had run out while the task was
  running, the worker stopped right away, before Claude could act on the
  result.
- A Claude worker no longer lists another worker's background task as its
  own when a command such as `ccx peek other-worker` prints that task.
- Reading a Claude conversation no longer fails when a message queued during
  a turn carries an image.
- A crashed Codex worker's `lastError` now includes Codex's own error
  message, such as a rate limit, when there is one. Before, it said only
  "Codex thread system error".
- `ccx events --follow` no longer waits for the next heartbeat to report a
  worker whose process stopped.
- A message to a Claude worker with an image file name on its own line (for
  example `image.png` where a screenshot was) no longer arrives out of order
  and leaves the worker refusing every later send until `ccx kill`. Such a
  name is now sent as plain text; only a message that is just an image path
  is still attached as the image. When Claude starts a turn whose text
  doesn't match the message, the refusal now says so.

- `ccx stop` on a Claude worker no longer refuses while a steer is waiting
  for the next tool boundary. The turn stops and the steer runs as the next
  turn. It still asks you to retry while a message is being handed to Claude.
- `ccx logs --tail` on a Claude worker no longer numbers turns from the start
  of the tail. As with Codex, tail turns carry no turn number and the output
  is marked source-limited.
- On a busy machine, Codex commands no longer fail with "codexd presence is
  inconclusive" after one slow reply from codexd. CCX keeps asking until the
  command's time budget runs out, and the error says how long it waited.
  It still never starts a second codexd while it cannot tell whether one is
  running.
- `ccx stop` now stops a Codex turn that a notification started. CCX checks
  that it is the worker's live turn, as it already did for Claude, instead
  of refusing because no `ccx send` started it. A damaged record of an older
  message no longer blocks it either.
- Reporting one exact Codex turn (`report(turn_ref=...)` in Python) no
  longer refuses with "not confirmed complete" when the turn was steered
  and no `ccx send` started it. It also no longer refuses for a gap in CCX's
  local record of the worker: Codex's own history of that exact turn is
  enough, unless the record says the turn ended differently.
- `ccx logs` no longer shows an empty first turn on recent Claude workers, and
  no longer includes Claude Code's session records, which held account and
  organization IDs.

## [0.1.0] - 2026-11-03

First public release.

- `ccx` CLI: create, send, steer, wait, report, fork, import, attach, stop and kill
  persistent Claude Code and Codex workers, on Linux, macOS and WSL2.
- Python API (`WorkerClient`, `CcxClient`, `CodexClient`) and durable controllers.
- Local JSON protocol (`ccx rpc`, `ccx rpc --serve`) for other languages.
- Shared worker variables, parent notifications, permission and question
  brokering, usage readings and caps.
- The `ccx` agent skill (`ccx skills install`).
