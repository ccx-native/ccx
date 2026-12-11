# RPC operations

Accepted parameters and result summaries for protocol version 2.
See [requests and retries](protocol.md) for the envelope and error handling.

Use full worker handles as `target`; full bare UUIDs are also accepted.
Names and short prefixes are not accepted. In the tables, **bold parameters**
are required; all other parameters are optional. Every operation accepts
outer `timeout_ms`, not a timeout inside `params`.

## System and workers

| Operation | Parameters | Result |
|---|---|---|
| `system.info` | `include_features` | `protocol_version`, `ccx_version`; opt-in `features`. |
| `worker.create` | **`engine`**, **`cwd`**, `worker_id`, `name`, `model`, `effort`, `permissions`, `idle_timeout`, `sandbox`, `approval_policy` | `worker` (handle), `worker_view` (status), `created`, `reconciled`. |
| `worker.fork` | **`target`**, `worker_id`, `name`, `model`, `effort` | `worker`, `worker_view`, `created`, `reconciled`. |
| `worker.inspect` | **`target`** | `worker`, `worker_view` (recorded status) and `transcript_locator`. |
| `worker.wait` | **`target`**, `include_report`, `report_max_chars`, `next_turn`, `after_turn`, `known_input` | Live `status`, `reason`, `timed_out`, `pending_input`, `active_turn_ref`, `worker`, `worker_view`, optional report. |
| `worker.kill` | **`target`** | `killed`, `changed`, `interrupted`, `resumable`, `state`. |
| `worker.compact` | **`target`**, **`operation_id`** | Compaction `status`, `compacted`, `recommended_action`, context before/after. |
| `worker.compact.status` | **`target`**, **`operation_id`** | Status of the saved compaction; does not start another one. |

`engine` is `claude` or `codex`. `worker_id`, when supplied, must be a canonical
lowercase UUIDv4. `cwd` must identify an existing directory. `permissions` is
`full` (default) or `restricted`. `idle_timeout` is nonnegative seconds.

Codex-only `sandbox` accepts `read-only`, `workspace-write` or
`danger-full-access`; `approval_policy` accepts `untrusted`, `on-request` or
`never`. Do not combine those options with `permissions`.

Wait's `next_turn`, `after_turn` and `known_input` are Claude-only.
`after_turn` and `known_input` require `next_turn: true`.
`report_max_chars` requires `include_report: true`.
See [workers and turns](workers.md) for live versus recorded state.

## Turns and input

| Operation | Parameters | Result |
|---|---|---|
| `turn.send` | **`target`**, **`text`**, **`delivery_id`**, `mode`, `literal_text`, `notify_parent`, `caller_metadata` | `delivery` and optional `notification`. |
| `turn.deliver` | **`target`**, **`text`** or **`question_reply`**, **`delivery_id`**, `mode`, `literal_text`, `notify_parent`, `caller_metadata` | Terminal `delivery` result; waits for placement, not completion. |
| `turn.reconcile` | **`target`**, `delivery_id`, `turn_id`, `hold_while_pending` | `delivery`; sends no message. Supply exactly one delivery or turn id. |
| `turn.cancel` | **`target`**, **`cancellation_id`**, **`turn_ref`** | `cancellation` with status and recommended action. |
| `input.answer` | **`target`**, **`request_id`**, **`response_id`**, **`answers`**, `notify_parent` | `input` and optional `notification`. Claude questions only. |
| `input.decide` | **`target`**, **`request_id`**, **`response_id`**, **`decision`**, `reason` | `input`. Permissions on both engines; `reason` is Claude-only. |
| `input.respond` | **`target`**, **`request_id`**, **`response_id`**, **`action`**, `content` | `input`. Claude MCP forms only. |

`literal_text: true` sends `text` exactly as written: a line that is only an
image path stays text instead of becoming an image. A retry with the same
`delivery_id` must use the same value. Either way, Claude workers receive text
without bidirectional marks (U+200E, U+202A...) and with U+2028/U+2029 as
line breaks, as Claude Code itself would keep it.

`mode` is `new_turn_only` (default) or `auto`. Claude reconciliation requires
`delivery_id`; `turn_id` lookup is Codex-only. Use the saved delivery id for
recovery on either engine. Input's `params.request_id` identifies the pending
input, separately from the outer RPC request id.

### Terminal delivery

`turn.deliver` accepts `new_turn_only` (default), `steer_only`, or `auto` on
both engines. A successful response contains a canonical worker handle and a
`delivery` with exactly one terminal status:

- `delivered`: `delivery_id`, `placement` (`new_turn` or `current_turn`),
  and `turn_ref`. The native input was placed; the turn need not be complete.
- `failed`: `delivery_id`, `code`, `reason`, and `may_have_run`. CCX stopped
  trying; failure after possible native submission is not proof of non-arrival.

Both results release the operation's input ownership. The same delivery ID and
specification reattach to that operation, not a second message. If the RPC
times out or disconnects, reissue `turn.deliver` with that ID and the original
parameters. A caller timeout is not a terminal failure. Use a longer caller
budget for long-running queued steers (the engine's own deadline is bounded).
Claude permits at most two physical attempts, and Codex never blindly resends
an ambiguous native submission.

`turn.send` and `turn.reconcile` retain the V2 receipt vocabulary. An attempted
but unconfirmed terminal failure projects as `rejected` with
`rejection_code: "delivery-failed"`, retained ownership timestamp,
`may_have_run: true`, `pending: false`, and `recommended_action: "none"`.
This compatibility projection closes the legacy input slot; it must not be
treated as a provider's proof of non-delivery. Historical Claude semantic
receipts in state `abandoned` use the same read-time projection, without
rewriting the original receipt or historical hot journal.

To discover the additive operation, call `system.info` with
`include_features: true` and check for `"turn.deliver"` in `features`. Older
binaries may refuse that parameter. The default `system.info` shape is
unchanged. `"turn.deliver.question_reply"` and `"message.completed"` name the
additions below.

### Question replies

To answer a Codex question mid-turn, find the `assistant-text` item with
`questions` in [conversation pages](reading.md#conversation-pages). Send
`question_reply` in `turn.deliver` in place of `text`.

```json
{"protocol_version":2,"request_id":"answer-1","op":"turn.deliver","params":{"target":"codex:12345678-1234-4abc-8def-123456789abc","delivery_id":"answer-7","mode":"auto","question_reply":{"item_id":"call_abc","answers":[{"index":0,"answer":"eu-west-1"}]}}}
```

Use each question's `index` from the item. You can answer any subset, once
per question. ccx looks for the question in the worker's 500 newest items
(or in `turn_id`, if you supply it), then in Codex's local history.

ccx sends the same answer message as Codex's apps. With `mode: "auto"`, the
answer joins a running turn or starts a new one. To retry, reissue with the
same `delivery_id` and answers. If the question can't be read at that moment,
`turn.reconcile` with the `delivery_id` still reports the outcome.

See [retry identities](protocol.md#retry-identities) and
[answering input](input.md) for safe recovery and payload examples.

## Reads and transport

| Operation | Parameters | Result |
|---|---|---|
| `worker.report` | **`target`**, `max_chars`, `turn_ref` | Report fields directly in `result`, including `text`, `earlier_answers`, `outcome`, `truncated`, `has_final_message`. |
| `conversation.page` | **`target`**, `cursor`, `source_record_target`, `max_tool_result_bytes` | `records`, `older_cursor`, `completeness`. |
| `transcript.read` | **`locator`**, `cursor`, `limit`, `max_tool_result_bytes` | `turns`, `next_cursor`, `has_more`, `source_changed`, `completeness`. |
| `worker.events` | **`target`**, `after_cursor`, `tail`, `limit`, `kinds`, `wait_ms` | `events`, `next_cursor`, `has_more`, `gap`, `timed_out`, `runtime`. |
| `worker.telemetry` | **`target`**, `after_cursor`, `limit` | `turns`, `compactions`, `totals`, `coverage`, `next_cursor`, `has_more`. |
| `account.usage.read` | **`engine`** | `provider`, `observed_at_ms`, `windows`. |
| `notification.inspect` | **`event_id`** | `notification` state. |
| `request.cancel` | **`cancel_request_id`** | `cancelled`, `reason`, `cancel_request_id`; serve mode only. |

See [history, events and usage](reading.md) for paging and bounds, and
[persistent mode](persistent.md) for read cancellation.

## Known limitations

- No `system.capabilities` operation is available. Handle `unsupported` and
  use the documented engine restrictions above.
- RPC does not expose every CLI or Python feature. Unknown operations and
  unknown parameters are rejected.
- Antigravity (`agy:`) workers are refused as `unsupported` by every operation.
