# LOCAL-CHANGES.md

Fork-delta manifest for this repository. Upstream is
`zeroclaw-labs/zeroclaw`; upstream tags are merged periodically into `main`,
the fork's single line (the deployed binary is built from it). This file exists
to keep those merges cheap:
it names every file this fork touches, why, and how to resolve the conflicts
that recur.

Keep this file updated in the same PR as any fork-local change.

## Why this fork diverges

This fork carries the session-threads overhaul: turning ZeroClaw's implicit,
append-only session store into a first-class "threads" surface with lifecycle
events, verb parity across key families, scoped TTLs, ownership stamping, a
web threads UI, and a sessions CLI.

Context that shapes the design:

- The primary client is Claude Code driving the CLI and REST surfaces, so the
  CLI (`zeroclaw sessions`) and REST verb parity matter more than dashboard
  polish.
- Discord is the interim chat channel, so channel-composite session keys
  (`discord.<agent>_<room>_<sender>`) must be first-class citizens of every
  listing, TTL, and deletion surface, not an afterthought behind `gw_` keys.

Architecture documentation for the overhaul:
`docs/book/src/architecture/session-lifecycle.md`.

## Deploy build

The binary at `~/.cargo/bin/zeroclaw` on ubuntu-ai-amd is built from `fork/main` in a
throwaway worktree. Local `~/zeroclaw` `main` lags `fork/main` by hundreds of commits: never
build the deploy from it.

```
git -C ~/zeroclaw fetch fork
git -C ~/zeroclaw worktree add --detach ~/zeroclaw-deploy-<tag> fork/main
cd ~/zeroclaw-deploy-<tag> && cargo build --release --locked --features tools-compat,channel-mqtt
```

- `tools-compat`: `codex_cli`, `claude_code`, `web_search_tool` and `browser` are not in
  `default`.
- `channel-mqtt`: the MQTT -> SOP listener is not in `default-channels`. Without it the daemon
  still reports the mqtt component healthy but never subscribes, so MQTT-triggered SOPs
  (`jarvis-events`, `order-prep`) never run. The 2026-10-23 v0.8.6 deploy dropped it this way;
  restored 2026-11-25. Check a build with `strings <binary> | grep -c rumqttc` (must be > 0).

Swap the binary by rename (keep the old one as `zeroclaw.bak-<reason>-<ts>`) and restart with
`systemctl --user restart zeroclaw` after checking `session_metadata` for running turns.

## Change inventory

### `crates/zeroclaw-gateway/src/ws.rs` — a turn outlives its client's socket

The turn-forwarding `select!` used to call `cancel_token.cancel()` when the client's socket ended,
which upstream added to stop a disconnected socket hot-looping the branch (#6514). The side effect
was that any client disconnect killed the turn and stored the partial reply with
`[interrupted by user]` appended — so a phone that changed network, or was backgrounded long
enough for the OS to abort its socket, lost the answer it was waiting for and was told it had
interrupted itself.

A `client_gone` flag with `if !client_gone` guards on that arm and on the ping arm stops the branch
being polled, which is what #6514 actually needed, while the turn runs on. It finishes, is
persisted, and the next connection backfills it over `/api/sessions/{id}/messages`.

Conflict note: upstream edits to this `select!` will land on the guarded arms. Keep the guards;
do not restore `cancel_token.cancel()` on the disconnect path.

### Reconnect rejoins the running turn (`turn_resume`, gateway)

The turn outliving its socket (above) still left the phone blind: a socket that
reconnected mid-turn got nothing of the running turn, since it streamed only into
the old socket, and `send_turn_frame` drops every frame after one write over 5 s.
Measured 2026-09-18 (comfy session `e5a406ad`, 22:51-22:56 UTC): the phone
reconnected 32 s in, its thinking froze mid-word for 4.5 minutes, the reply only
came back from history after `done`, and the later thinking/tool rows were lost.

A per-session hub now mirrors every frame of the running turn. A socket that
connects with `session_id` while that session's turn is running gets, right after
`session_start`, `{"type":"turn_resume","frames":[…]}`: the whole turn from its
first frame (adjacent `chunk` deltas merged, adjacent `thinking` merged, never
across a `tool_call`/`tool_result`; an `approval_request` only while still
pending), then the rest of the turn live. Pending approvals and steering are
per session, so the resumed socket can answer a parked approval or steer. The
consumer is zc-codex app 0.8.31+ (`android/src/zeroclaw.rs` `turn_resume` arm,
test `a_turn_cut_by_a_reconnect_is_replaced_by_the_gateways_replay`); older
apps ignore the frame.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/ws_hub.rs` (NEW) | `TurnHub` keyed by `session_key`: ordered replay buffer, live `broadcast`, `pending_approvals`, steering. `begin`/`push`/`finish` from the turn; `attach` snapshots and subscribes under one lock so an observer gets each frame exactly once. Registry reclaims idle, unreferenced sessions on insert. |
| `crates/zeroclaw-gateway/src/ws.rs` | `handle_socket` takes `pending_approvals` from the hub and, if a turn is running, runs `observe_running_turn` before the first-message path. `process_chat_message` takes `&hub`: `begin` at turn start, `push` beside every streamed frame (also after the client is gone), `finish` with `done`/`aborted`/`error`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `pub mod ws_hub;` |

Conflict note: every `send_turn_frame` of a turn frame in `process_chat_message` has a
`hub.push`/`hub.finish` next to it. Upstream edits that add a frame type or a terminal path
must add the matching hub call, or a reconnect will replay an incomplete turn (no compile
error). A new turn-failure code must also be told to zc-codex, which ends the turn on
`PROVIDER_ERROR`/`AUTH_ERROR`/`AGENT_ERROR`.

### Steering a turn never read runs next or is refused, never dropped (gateway)

A `message` frame sent while a turn runs is steering. The agent
(`turn_streamed_with_steering_state`) reads its steering channel only between rounds,
checks it once more after the last round, and returns. Anything accepted after that
check was acknowledged by nothing and processed by nothing: on the driving socket until
`tokio::join!(turn_fut, forward_fut)` completed, and on a resumed socket until
`hub.finish`, which is longer. The agent also leaves steering unread when it reaches
`max_tool_iterations` or is cancelled. A resumed socket additionally ignored `steer`'s
refusal, so a full queue or a finished turn dropped its message silently too. Verified
from source on 2026-09-23.

Every steer now goes through `TurnHub::steer`, and each turn ends by draining its
channel under the same lock (`take_unread_steering`), so every message is either drained
or refused, never both and never neither. What a `done` or `error` turn left unread runs
as the next turn on the same session, joined in arrival order with a blank line, through
the same `process_chat_message` a fresh `message` takes. Steering stays open between the
two turns, and resumed sockets stay attached (`finish_chained`). What an aborted turn left
unread does not run, because the operator stopped the turn or deleted the session. Each
such message is answered with `STEERING_CLOSED` carrying its text in `content`, on the
driving socket and on every resumed one. A resumed socket's steer refused because the
session had stopped taking steering runs as that socket's next turn, and a full queue
answers `STEERING_QUEUE_FULL` there as it already did on the driving socket.

zc-codex needs no change. It starts a turn on that turn's first frame (`translate`), so a
chained turn renders as a new turn after `done`, and it already treats `STEERING_*` as
refusals that do not end a turn. It does not read `content` yet.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/ws_hub.rs` | `steer` returns `Result<(), TrySendError<String>>`, handing a refused message back. `take_unread_steering` drains under the steering lock and closes steering unless a chained turn will read what it took. `finish_chained` ends a turn without ending the session's run; `announce` fans out a frame without buffering it. The live broadcast carries `LiveFrame { text, last }`, so an observer detaches on `last` instead of on any `done`/`aborted`/`error` type. |
| `crates/zeroclaw-gateway/src/ws.rs` | The steering channel is per socket (`handle_socket`) and outlives a turn. `process_chat_message` returns the unread steering, joined, and both call sites loop on it under the same session guard. The `done`/`error` arms end through `finish_or_chain`; the aborted arm calls `refuse_unread_steering` before `aborted`. `observe_running_turn` returns the messages the session refused as closed, which run as that socket's first turn. The forward loop and the observer share `steering_refused_frame`. |
| `crates/zeroclaw-runtime/src/agent/agent.rs` | Tests only. `turn_streamed_with_steering_reads_messages_queued_before_it_starts_in_order` covers steering that reached a chained turn between turns (read in round 0). `..._leaves_what_it_never_read_in_the_channel_at_its_round_limit` and `..._when_cancelled` pin the contract the gateway drain relies on. |

Conflict note: every terminal path of `process_chat_message` must end through
`finish_or_chain` or `refuse_unread_steering`, never a bare `hub.finish`. A refusal before
the turn begins (`SESSION_RESTORE_UNAVAILABLE`, a local admin's deleted session) goes
through `refuse_turn`, which on a chained turn refuses that turn's steering and then ends
the hub, so observers get a terminal frame. A bare `finish`
closes steering without draining it, and since the channel belongs to the socket, what it
held surfaces in that socket's next turn or is lost with the socket, with no compile
error. A new steering path must go through `TurnHub::steer`, not a raw sender, because
the drain is only complete when every send happens under the steering lock.

### A socket reloads history that turns it did not run left behind (gateway)

Each `/ws/chat` socket seeds its agent once, from the session store at connect, and then
keeps that history in memory. A socket that connected while a turn was running watched it
through `turn_resume` but never received it, because the turn is persisted only when it
ends, after that load. Every later turn on the socket reached the model without the
exchange it had just shown. The same held for turns chained behind it from unread
steering, and for any turn another socket ran on the session. Verified from source on
2026-09-23.

The hub now counts finished turns (`turns_finished`), and `finish` and `finish_chained`
count each one after it is persisted. A socket records the count just before its
connect-time load. Before each turn it runs, holding the session guard, it compares: if
the count moved, it clears the agent's history (`Agent::clear_history`) and seeds it from
the store as at connect, forwarding a `history_trimmed` frame if seeding trims. After its
own turns it records the count again, so they never trigger a reload. A reload leaves the
same history a fresh connect would have: chat rows plus the stored tool context of the
newest `keep_tool_context_turns` turns (next section). Rows written
outside a WebSocket turn, such as cron `app.<alias>` deliveries and REST message posts, do
not move the count and are still not picked up by a connected socket.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/ws_hub.rs` | `finished: AtomicU64` and `turns_finished()`; `finish` and `finish_chained` count each turn. |
| `crates/zeroclaw-gateway/src/ws.rs` | `handle_socket` takes the hub before the connect-time load and records `synced_turns` there. `resync_history` runs once the session guard is held, at both places a turn starts, and the count is recorded again after the turn and anything chained behind it. Test `a_socket_that_resumed_mid_turn_answers_with_that_turn_in_its_history`. |

### A new socket's agent gets the earlier turns' tool calls and results back (gateway)

A socket's agent keeps every turn's tool calls and results in memory, but every new socket
(phone reconnect, interrupt, idle rebuild, `resync_history`) was seeded from the session
store, and `persist_conversation_messages` stored only `ConversationMessage::Chat`. The
agent lost what its tools had returned (file labels, written prompts, check results) and
went back to re-read skills and receipt files. Measured 2026-09-27 on the comfy agent:
turn-start requests went from `SUATTATATATAUATTATATATAU` on a live socket to `SUAUAUAU`
after any reconnect.

Each turn's tool calls and results are now stored beside the transcript, never in it: a
third table, `session_tool_context`, one serialized `ConversationMessage` per row, placed
after the `sessions` row it followed. `load`, `load_with_timestamps`, the message count,
FTS search, `GET /api/sessions/{id}/messages`, `zeroclaw sessions show` and the session
tools read only `sessions`, so what clients see is unchanged. A socket seeds from
`load_conversation` through `Agent::seed_conversation_history_with_event`, which trims to
the message cap exactly as the live history does (tool calls and results count as messages
there too, so a long session seeds fewer, fuller turns than a text-only reseed did, the
same turns a live socket holds).

Bounds. Only the newest `keep_tool_context_turns` turns (runtime profile, resolved at use)
keep their tool context, at seed time and in storage (`retain_tool_context_turns` after
each turn); older turns seed as chat text, as before. A turn starts at a user chat row,
the boundary whole-turn trimming uses. The live agent itself never reads that knob (only
the channel orchestrator does, as an on/off), so with comfy's 50 the message cap binds
first and a reseed matches the live history. Each stored text (result, call text,
arguments, reasoning) is cut with the runtime's `truncate_tool_result` to the profile's
`max_tool_result_chars` if set, else 16,000 chars; over-long arguments are wrapped as
`{"truncated_arguments": …}` so they stay JSON. Inline `data:…;base64,` payloads, whole
`[IMAGE:data:…]` markers included, become `[truncated inline data removed]`. A call is
stored only with all its results, and a result only with its call, so an interrupted turn
never seeds an unpaired call.

Writes go through `SessionBackend::append_turn`, one transaction that checks the metadata
row first, so a session deleted mid-turn is not resurrected by its chat rows or its tool
context. `delete_session`, `clear_messages`, `replace_messages`, both TTL sweeps and
`remove_last` (for the row it removes) delete the tool context too. Sessions stored before
this change have none and seed exactly as before; the JSONL backend keeps the trait
defaults (chat rows only). Rolling back to an older binary leaves the table unused.

| File | Why |
|---|---|
| `crates/zeroclaw-infra/src/session_backend.rs` | `append_turn`, `load_conversation`, `retain_tool_context_turns`, with chat-only defaults. |
| `crates/zeroclaw-infra/src/session_sqlite.rs` | `session_tool_context` table; the three methods; `append_on` returns the row id; every deleting path deletes tool context. |
| `crates/zeroclaw-gateway/src/session_tool_context.rs` (NEW) | `ToolContextLimits::for_agent`, `storable_turn` (pairing, caps, inline-data removal), `retain_recent_tool_context`. |
| `crates/zeroclaw-gateway/src/ws.rs` | `persist_conversation_messages` takes the limits and writes through `append_turn`; connect and `resync_history` seed through `seed_from_store`; the connect frame's `message_count` still counts chat rows. Tests `a_reconnecting_socket_is_seeded_with_the_previous_turns_tool_calls_and_results`, `a_reconnect_seeds_tool_context_only_for_the_newest_keep_tool_context_turns`, `seeding_tool_context_trims_to_the_message_cap_like_the_live_history`, `an_interrupted_turn_keeps_its_finished_tool_round_for_the_next_socket`, `persisting_into_a_deleted_session_writes_neither_rows_nor_tool_context`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `mod session_tool_context;` |

The RPC chat path (`rpc/dispatch.rs`) still seeds chat rows only; it has no tool-context
writer.

**Transcript readers can ask for the tool context (2026-09-28).** Clients that show a
session (Mastertech's Ai tab, zc-codex history) saw only chat text, so a session run from
the phone showed no tool calls or thinking anywhere else. `GET
/api/sessions/{id}/messages?tool_context=true` returns `load_conversation_with_timestamps`
flattened into the same row shape: an `AssistantToolCalls` entry becomes an assistant row
whose `content` is the runtime's history envelope (`{"content", "tool_calls",
"reasoning_content"}`), each tool result a `tool` row (`{"tool_call_id", "content",
"tool_name"}`), every row with its own `created_at`. Without the parameter the response is
unchanged. Storage now keeps tool context for the newest
`max(keep_tool_context_turns, 50)` turns (`ToolContextLimits::stored_turns`); seeding still
trims to `keep_tool_context_turns`, and `0` still stores none. The thinking a turn streams
after its last tool call is stored as a call-less `AssistantToolCalls` note just before the
answer (`with_final_reasoning`, from the forward loop's `TurnEvent::Thinking` deltas);
`retain_recent_tool_context` never seeds a note.

| File | Why |
|---|---|
| `crates/zeroclaw-infra/src/session_backend.rs` | `TimestampedConversationMessage`; `load_conversation_with_timestamps` with a chat-only default. |
| `crates/zeroclaw-infra/src/session_sqlite.rs` | `load_conversation_with_timestamps` stamps chat and tool-context rows; `load_conversation` wraps it. Test `the_timestamped_conversation_stamps_every_row_in_order`. |
| `crates/zeroclaw-gateway/src/session_tool_context.rs` | `STORED_TOOL_CONTEXT_TURNS`, `stored_turns`, `with_final_reasoning`; notes skipped at seed. Tests `final_reasoning_is_stored_before_the_answer_and_never_seeded`, `stored_turns_outlast_the_seeded_ones`. |
| `crates/zeroclaw-gateway/src/ws.rs` | `persist_turn` stores the final thinking and retains `stored_turns`; the forward loop collects thinking since the last tool call. Test `transcript_readers_see_tool_context_and_final_thinking_in_order`. |
| `crates/zeroclaw-gateway/src/api.rs` | `SessionMessagesQuery`, `transcript_rows`. |

### Session lifecycle SSE events

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/session_events.rs` (NEW) | Builds and emits `source: "sessions"` frames (`session_created` / `session_update` / `session_closed`) onto the event bus. |
| `crates/zeroclaw-gateway/src/sse.rs` | `is_public_sse_event` additionally admits frames with `source == "sessions"`. |
| `crates/zeroclaw-gateway/src/ws.rs` | Emits created/update/closed at connect, turn-state transitions, and disconnect. |
| `crates/zeroclaw-gateway/src/api.rs` | Emits lifecycle frames from REST rename/delete handlers. |
| `crates/zeroclaw-gateway/src/lib.rs` | Wires the emitter through `AppState` / module declarations. |

### REST verb parity for non-`gw_` keys

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/api.rs` | Shared id resolution (verbatim key, then `gw_<id>`, then `rpc_<id>`, then `cc_<id>`) replaces the per-handler `gw_` hard-coding and the underscore heuristic in the messages handler. |

### Scoped hourly TTL sweeps

| File | Why |
|---|---|
| `crates/zeroclaw-infra/src/session_backend.rs` | Prefix/family-scoped stale-cleanup API alongside the existing `cleanup_stale`. |
| `crates/zeroclaw-infra/src/session_sqlite.rs` | SQLite implementation of the scoped cleanup. |
| `crates/zeroclaw-gateway/src/lib.rs` | Startup one-shot unscoped sweep becomes an hourly task sweeping `gw_` rows via `gateway.session_ttl_hours`. |
| `crates/zeroclaw-channels/src/orchestrator/mod.rs` | Hourly sweep of channel-composite rows via `channels.session_ttl_hours` (previously a dead knob with zero readers). |
| `crates/zeroclaw-config/src/schema.rs` | Doc-comment updates for both TTL knobs (behavior, scoping, `0` = disabled). |

### Origin principal, resume guard, device scoping

| File | Why |
|---|---|
| `crates/zeroclaw-infra/src/session_backend.rs` | `origin_principal` in session metadata contract. |
| `crates/zeroclaw-infra/src/session_sqlite.rs` | Additive `origin_principal` column migration and read/write support. |
| `crates/zeroclaw-gateway/src/ws.rs` | Stamps the auth-subject principal on first append; refreshes `last_activity` on resume; refuses cross-agent resume unless `adopt=true` (replaces unconditional alias re-stamp). |
| `crates/zeroclaw-gateway/src/api.rs` | Honors `gateway.scope_sessions_to_device` on listing and on every id-addressed session verb (non-matching sessions answer 404). |
| `crates/zeroclaw-gateway/src/sse.rs` | Withholds `source == "sessions"` frames from unauthenticated streams and whenever device scoping is enabled. |
| `crates/zeroclaw-config/src/schema.rs` | New opt-in `gateway.scope_sessions_to_device` knob (default `false`). |
| `crates/zeroclaw-tools/src/sessions.rs` | Session-id resolution delegates to the shared `zeroclaw-infra` helper (gains the `rpc_` arm). |

### Web threads UI

| File | Why |
|---|---|
| `web/src/components/ThreadsPanel.tsx` (NEW) | Read-only browser for the session families upstream's `SessionPicker` does not show: channel conversations, `cc_` Claude Code, and `rpc_`/TUI. Transcript viewer; live-updates from SSE lifecycle events. |
| `web/src/lib/ws.ts` | `adopt` plumbing on the chat socket. |
| `web/src/contexts/AgentContext.tsx` | `startNewThread` (ownership-refusal escape hatch over upstream's `startNewSession`). |
| `web/src/pages/AgentChat.tsx` | Hosts the panel; `/new` and the ownership banner route through `startNewThread`. |
| `web/src/pages/Dashboard.tsx` | Consumes `session_created` / `session_update` / `session_closed` frames (upstream already subscribed; the frames now exist). |
| `web/src/lib/api.ts` | Client calls for the session REST verbs. |
| `web/src/types/api.ts` | Session/thread payload types. |
| `web/src/lib/i18n.ts` | Threads UI strings (web text contract). |


### Claude Code session ingestion (`cc_` family)

| File | Why |
|---|---|
| `crates/zeroclaw-config/src/schema.rs` | New `claude_code.hook_secret` knob (default unset; `#[secret]`): enables session ingestion on `/hooks/claude-code`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `AppState.claude_code_hook_secret_hash` (hashed at boot, plaintext never stored); registers the transcript backfill sub-router with its own 8 MiB body limit. |
| `crates/zeroclaw-gateway/src/api.rs` | Reworked `handle_claude_code_hook` (dual payload shapes, `X-ZC-Hook-Secret` auth, ingestion into `cc_<session_id>` rows) plus the new `handle_claude_code_transcript` backfill handler. |
| `crates/zeroclaw-gateway/src/api_config.rs`, `crates/zeroclaw-gateway/src/api_sections.rs` | Test `AppState` literals gain the new field. |
| `web/src/components/ThreadsPanel.tsx` | Read-only "Claude Code" group for `cc_` keys above the TUI group. |
| `web/src/lib/i18n.ts` | `threads.claude_code` string key. |
| `docs/book/src/architecture/session-lifecycle.md` | `cc_` family row plus "Claude Code sessions" subsection (hook contract). |
| `docs/book/src/gateway/api.md` | Claude Code hook endpoints table under session endpoints. |

### `zeroclaw sessions` CLI

| File | Why |
|---|---|
| `src/sessions_cli/` (NEW) | `zeroclaw sessions` subcommands over the shared backend: list, show, search, rename, delete. |
| `src/main.rs` | Subcommand registration and dispatch. |
| `crates/zeroclaw-runtime/locales/en/cli.ftl` | Fluent strings for the CLI output (CLI text policy). |

### Webhook channel

| File | Why |
|---|---|
| `crates/zeroclaw-channels/src/webhook.rs` | Two deltas. The listener binds a configurable address (`channels.webhook.bind_address`) instead of a hard-coded one, and a webhook post is treated as a direct message so it reaches the agent without a mention. `WebhookChannel::new` therefore takes one more parameter than upstream's; the two call sites live in `orchestrator/mod.rs`. |
| `docs/book/src/channels/webhook.md` | Documents the bind address. |

### Render delivery from Comfy job receipts (gateway)

The phone client rendered whatever `[IMAGE:…]` path the model wrote, and the
model wrote it wrong most of the time (fabricated `renders/output/cg_<uuid>.png`
names, gallery epochs rebuilt from memory). The gateway now rewrites the reply at
turn end from the durable job receipts (`comfy-gen where --deliverable`), before
it is persisted and before the `done` frame carries it. Needs `ZEROCLAW_COMFY_GEN`
in the service environment and a comfy-gen with `where --since --deliverable`.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/render_delivery.rs` (NEW) | `rewrite()`: drop every model-written image marker when the receipts show a render this turn (otherwise only unservable ones), prepend the verified files one per line; `reconcile()` applies it to `outcome.response` and the assistant `Chat` rows in `new_messages` (only the last row gains markers, so a backfill shows each render once). |
| `crates/zeroclaw-gateway/src/session_jobs.rs` | `run` split into `run`/`run_args`; `deliverables()` invokes `where --session S --since T --latest 64 --deliverable` and `deliverables_from()` validates the reply (absolute, no `..`, valid job id, index < 64). |
| `crates/zeroclaw-gateway/src/ws.rs` | Captures `turn_started_unix` next to `turn_id`; calls `render_delivery::reconcile` in the `Ok(outcome)` arm before `persist_conversation_messages`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `mod render_delivery;` |

Companion change in `zeroclaw-homelab/comfy-gen`: `jobs::delivered()` completes and
caches the receipt from the render process itself (so the lookup never races the
observer), and `where` grew `--since` / `--deliverable`.

### Render experiment rating (gateway)

The zc-codex app rates A/B render comparisons from its Jobs tab, which replaces the retired
Discord vote source for the recipe promotion gate. The gateway only authorizes the paired device
and runs the helper named by `ZEROCLAW_COMFY_EXPERIMENTS` (`zeroclaw-homelab/learning/experiments.py`)
with a fixed argument array; the helper owns what a verdict means. Unset, both routes answer 501.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/session_experiments.rs` (NEW) | `GET /api/sessions/{id}/experiments` runs `list`. `POST /api/sessions/{id}/experiments/{name}/pick` maps the body through `pick_args()`: `{"winner":0\|1}` to `--winner`, `{"verdict":"keep"\|"reject"}` to `--both` (rated equal, or both bad), `{"verdict":"unrated"}` to `--clear`; any other body is a 400 before the helper runs. |
| `crates/zeroclaw-gateway/src/session_jobs.rs` | `authorize` and `run_args` are `pub(crate)`, so both helpers share one auth check and one no-shell, capped-stdout process contract. |
| `crates/zeroclaw-gateway/src/lib.rs` | `mod session_experiments;` and the two routes. |

### Cron output reaches the phone (`app.<alias>` delivery, richer `cron_result`)

A scheduled job's output had two destinations: a chat channel, or nowhere. The
phone app (`zc-codex`) is where this deployment actually reads its automations,
so the runs now land there two ways. Durably: `delivery.channel = "app.<agent
alias>"` writes the run into a gateway session, and the app lists sessions
already — no channel account in between, and the session can be replied to like
any other. Live: the `cron_result` frame the gateway broadcasts to every
`/ws/chat` client (`is_global_chat_event`) now names the job and the run row, so
a client can raise a notification and open the run without a follow-up fetch.

The frame carried `job_id`, `success`, `output` and a timestamp; a `job_id` is a
uuid, which is the wrong thing to put in a notification title, and the `output`
was unbounded on a broadcast that reaches phones.

| File | Why |
|---|---|
| `crates/zeroclaw-channels/src/orchestrator/mod.rs` | `deliver_to_app_session()` and `is_app_delivery_channel()`, taken before the registry/config lookup because `app` is not a configured channel: appends the announcement as an assistant row, stamps `agent_alias` (without it `/api/sessions` drops the row as an orphan and the app never lists it), and names the session from its id the first time only. |
| `crates/zeroclaw-runtime/src/cron/scheduler.rs` | `CronResultEvent` builds the one frame both the scheduled loop and a manual trigger send; `MAX_CRON_EVENT_OUTPUT_BYTES` (8 KiB) bounds it with `truncated`/`output_bytes` rather than a marker; `ScheduledRunReport`/`PersistedRun` carry the name, agent, run id, status and duration out of the run; `app_delivery_body()` heads an app delivery with the job's name and its own timezone's hour. |
| `crates/zeroclaw-runtime/src/cron/store.rs` | `insert_run_and_prune()` and both persist paths return the inserted `cron_runs.id`, which is what `run_id` names. |
| `crates/zeroclaw-runtime/src/cron/mod.rs` | `app` joins the delivery channels the cron tool schemas accept; a bare `app` is refused at add time, since the session it would write to is listed per agent. |
| `crates/zeroclaw-gateway/src/api.rs` | `POST /api/cron/{id}/run` answers with `run_id`, so a manual run and its broadcast collapse into one row on the client instead of being matched by timestamp. |
| `crates/zeroclaw-infra/src/session_sqlite.rs` | `PRAGMA busy_timeout = 5000`. WAL keeps a reader out of a writer's way but not a second writer, and SQLite's default timeout is zero — the loser gets `database is locked` immediately. A cron delivery is a second writer against a store the gateway is already using. |

The frame is deliberately still `session_id`-less: that is what keeps
`is_global_chat_event` forwarding it to every socket. The app half is
`zc-codex` `da220d7` (0.8.41), which reads every new field and degrades to the
old shape when the gateway is older.

### Provider truncation surfacing

Unrelated to the session overhaul; carried here because it is a one-file
provider fix this deployment depends on.

| File | Why |
|---|---|
| `crates/zeroclaw-providers/src/compatible.rs` | Adds `finish_reason` to the non-streaming `Choice` (upstream omits the field entirely) and surfaces a `length` stop on both the streaming and non-streaming paths as a `WARN` plus a visible notice appended to the reply. |

### Stream guard releases bracketed prose (runtime)

Unrelated to the session overhaul. The streaming text guard holds everything from
a `[` or `{` onward until it parses as JSON, so a text-form tool call never
leaks into the stream. Prose never parses, so a reply that opened with an avatar
tag (`[ACT emotion="playful"]`) reached `/ws/chat` as one chunk just before
`done`. Measured 2026-09-18: the `default` agent streamed one chunk per reply,
`research` 60-70.

| File | Why |
|---|---|
| `crates/zeroclaw-tool-call-parser/src/protocol_detect.rs` (runtime's `agent/turn/protocol_detect.rs` before v0.9.1) | `bracket_candidate_is_prose()`: a held `[`/`{` candidate is prose when its first JSON value is a syntax error, or a complete value that is not a known-tool envelope. An incomplete value (serde EOF) and a growing `[tool_call]` opener are not. |
| `crates/zeroclaw-tool-call-parser/src/stream_guard.rs` | Step 9 of `evaluate_pending` releases such a candidate's opening delimiter and re-scans the rest. Upstream moved the guard here in #12445. |
| `crates/zeroclaw-runtime/src/agent/turn/stream_guard.rs` | Now upstream's thin adapter plus `prose_bracket_tests`, which drive the guard through it. `prose_bracket_tests` cover avatar tags, prose brackets, a suppressed known-tool envelope and an incomplete one. |

### A blocked shell command asks the operator instead of dead-ending

Upstream gives a shell command three ways to be refused, and two of them ignore
`approved` entirely: a command outside `allowed_commands`, and a high-risk command
under `block_high_risk_commands`. The model gets a refusal it cannot act on, and
the operator is never asked — even on a phone that is attached and waiting. The
third, the medium/high `!approved` arms, never fired here at all, because `shell`
is in every profile's `auto_approve` and the runtime therefore stamps
`approved = true` on every shell call (`set_runtime_approved_arg`).

Now a command the policy would refuse is escalated into a real approval prompt and
put to the operator over the same route `turn_resume` uses. Opt-in and derived, not
a new knob: it follows `risk_profile.approval_route` being set, so a profile with
somewhere to ask asks, and every profile without one — plus every shipped preset —
refuses exactly as before. That is deliberate: `presets::balanced` contracts "a
hard block, not an approval prompt", and this must not quietly redefine it.

The floor is unchanged and is NOT promptable: a runtime with no shell access, the
shell tool's own dialect-aware forbidden-path scan (`shell.rs`, which never sees
`approved`), full autonomy (which never prompts, so `approved` there has no human
behind it), and PowerShell — whose `--%` stop-parsing token and provider-prefix
quoting (`E'nv:'PATH`) can hide what a command does from the person approving it.
An approval is only meaningful if the operator can see what they are approving.

The escalation also refuses, rather than asks, when a command hides its target
behind `$`, a backtick (or `%` under cmd). Found the hard way on 2026-09-19: the
path scan matches path-SHAPED arguments, so `F="/tmp/x" && printf ok > "$F"` looks
like an assignment token and an indirection, not a path. It reported nothing at
escalation time and again at execution time, and an approved run wrote outside
the workspace.

That rule lives in `operator_can_override`, and it must live there and nowhere
else. Putting it in `shell_command_needs_operator_approval_for_shell` instead is
the obvious-looking move and it is wrong: that function only decides whether to
ASK. Returning `false` from it means "no approval needed", not "refuse" — the
refusals are lifted by `operator_can_override`, which would still know nothing
about the command. A rule added to the asking side alone therefore removes the
prompt and leaves the command running, with nobody asked. That was measured on
the live daemon, not theorised: the probe above ran to completion with no
approval_request on the socket, and an in-workspace `D="…" && rm -rf "$D"`
deleted the directory the same silent way — strictly worse than the laundering
the rule was written to stop.

Two consequences worth keeping. Not asking is only safe when it means refusing,
so both halves must consult one predicate; and the regression test asserts the
refusal, not merely the absence of a modal, because a test that checks only for
"no prompt" passes happily while the command executes.

**The underlying scan is still blind to indirection** — hardening it to resolve
assignments and expansions would change execution for every agent, not just the
routed ones, and is deliberately left as separate work.

Variable indirection is its one proven blind spot, and probing the live daemon on
2026-09-19 mapped the edge: a relative escape (`> ../../../../../../tmp/x`), split
quoting (`> "/tm""p/x"`) and a glob (`> /tm?/x`) are all caught by the scan and
refused without a modal, so it resolves traversal and treats a quote-split or
globbed token as path-shaped. Every hidden-target shape tried — `"$F"`, `` ` ` ``
and `$(…)` — now fails closed with a refusal rather than silence, and the ordinary
escalations still ask: a literal `rm -rf <workspace>/…` prompts and runs when
approved, and a long literal command prompts, survives a socket drop and
reconnect, and records a decline as the operator's.

Because those refusals stand regardless, nothing that hits them is escalated —
asking spends a person's attention on a question whose answer cannot be honoured.
That includes the path floor, which is easy to under-estimate: `workspace_only`
makes it an ALLOWLIST, so with `allowed_roots = []` every path outside the agent's
workspace is refused even though it is nowhere in `forbidden_paths`. Measured
2026-09-19 against the live gateway: an APPROVED `rm -rf /tmp/zc-test-dir` still
came back "Path blocked by security policy". `shell_command_needs_operator_approval`
therefore consults `forbidden_workspace_path_argument_for_shell` — the same scan
`shell.rs` runs — and declines to ask. The same `rm -rf` inside the workspace does
prompt, and runs when approved: the risk tier is liftable, the confinement is not.

| File | Why |
|---|---|
| `crates/zeroclaw-config/src/policy.rs` | `operator_approval_route` on `SecurityPolicy` (set only by `from_profiles`, from `risk_profile.approval_route.is_some()`); `operator_can_override()` gates the allowlist and high-risk-block refusals on it + supervised + non-PowerShell; `shell_command_needs_operator_approval[_for_shell]()` mirrors exactly the refusals an approval can satisfy. |
| `crates/zeroclaw-runtime/src/approval/mod.rs` | `ApprovalManager` carries the agent's `SecurityPolicy` (`with_shell_policy`) and answers `shell_command_needs_operator()`. `derive_for_risk_profile` deliberately does NOT inherit it — a delegate runs another profile whose `allowed_commands` are not ours. |
| `crates/zeroclaw-runtime/src/agent/agent.rs` | Attaches the policy to the manager it builds. |
| `crates/zeroclaw-runtime/src/agent/turn/approval_gate.rs` | Escalates `Approved` → `Prompt` for such a command, and downgrades an `AlwaysApprove` on an escalated call to a one-shot `Yes`, so one tap on a `mkdir` cannot session-allowlist `shell` and pre-approve a later `rm -rf`. |

An approval frame also carries the arguments untruncated, because the same
reasoning applies one layer out: `summarize_args` redacts by key AND cuts every
value at 80 characters, so the phone was being asked to approve a shell command
it could only partly see. `TurnEvent::ApprovalRequest` gained an `arguments`
field and the three `/ws/chat` frame builders emit it. It is not the raw object
— `approval::redact_args` applies the same `looks_like_secret_key` redaction as
the summary and drops only the truncation, because this reaches a phone modal
and its notification text, which can render on a lock screen. The ACP/RPC
mapping in `rpc/dispatch.rs` deliberately ignores the field (`..`): widening that
surface is a separate decision.

| File | Why |
|---|---|
| `crates/zeroclaw-api/src/agent.rs` | `TurnEvent::ApprovalRequest.arguments: Option<Value>`, documented as redacted-but-untruncated. |
| `crates/zeroclaw-runtime/src/approval/mod.rs` | `redact_args()` beside `summarize_args` so one redaction list serves both and they cannot drift. |
| `crates/zeroclaw-gateway/src/ws_approval.rs` | Populates it from `ChannelApprovalRequest.raw_arguments`, which the WS path previously dropped on the floor. |
| `crates/zeroclaw-gateway/src/ws.rs` | All three `approval_request` frame builders emit `arguments`. |

Consumed by the zc-codex app from 0.8.35, which renders `arguments.command` in
full for `shell` approvals and falls back to `arguments_summary` when absent.

Conflict note: the escalation in `approval_gate.rs` and the two `operator_can_override`
calls in `policy.rs` are one mechanism — keep them together. Dropping only the
escalation while keeping the policy relaxation is the dangerous half: `shell` is
auto-approved, so every risky command would arrive with `approved = true` and run
without anyone being asked. Tests pinning this: `supervised_operator_approval_lifts_the_*`,
`full_autonomy_approval_does_not_lift_the_allowlist_or_the_block`, and
`needs_operator_approval_matches_what_validate_would_refuse`.

### MCP calls to one server overlap, and time only their own round trip (tools)

With `parallel_tools = true` a sweep step issues several `mastertech__*` calls at
once, but the client serialized every HTTP and SSE request to a server behind one
lock, and each call's `tool_timeout_secs` deadline started before it queued for that
lock. One hung call held the lock for its full 120 s and every call queued behind it
timed out on time it spent waiting (91 such timeouts in the 2026-09-24 audit of the
shop box). The server was not the bottleneck: rmcp 3.4.0 runs every request of a
session as its own task.

| File | Why |
|---|---|
| `crates/zeroclaw-tools/src/mcp_client.rs` | `serial_gate` is built for `sse` only; stdio and streamable HTTP multiplex by JSON-RPC id. `send_request` wraps only `transport.send_and_recv` in `timeout(call_timeout, …)`, so waiting for the gate or for a recovery is never charged to the call, and `dispatch_rpc` no longer carries one deadline across attempts. Tests: `queued_call_timeout_excludes_time_spent_waiting_for_the_gate` (paused clock; fails against the old code) and `http_tool_calls_to_one_server_run_concurrently`. |
| `crates/zeroclaw-tools/src/mcp_transport.rs` | `HttpTransport::send_and_recv` checks the recovery barrier after taking the epoch permit (a pending recovery sends nothing), and records a response's `Mcp-Session-Id` before releasing the permit, so an overlapping response cannot overwrite the session a recovery just negotiated. Test: `http_transport_sends_nothing_while_recovery_is_pending`. |

### A cron agent run the tool loop stopped is an error (runtime)

A cron agent run that used all `max_tool_iterations` rounds got a tools-free summary
and returned `Ok`, so it was stored as `ok` with the stop reason as a last line of
prose. A run the loop detector broke was stored as `error` but then retried twice,
repeating whatever side effects it had already had.

| File | Why |
|---|---|
| `crates/zeroclaw-runtime/src/agent/turn/outcome.rs` | `ToolLoopStopped { stop: ToolLoopStop, partial_output }` and `tool_loop_stopped()`. `Display` keeps the exact strings the old `bail!`s produced, so text matchers elsewhere are unaffected. |
| `crates/zeroclaw-runtime/src/agent/turn/knobs.rs`, `max_iter.rs` | `MaxIterationBehavior::SummaryThenStop`: ask for the summary as `GracefulSummary` does, then fail the turn with it as `ToolLoopStopped`. A failed summary becomes a note in `partial_output`; cancellation passes through. |
| `crates/zeroclaw-runtime/src/agent/turn/results_collect.rs` | The circuit breaker and the identical-output abort return `ToolLoopStopped`. |
| `crates/zeroclaw-runtime/src/agent/loop_.rs` | `AgentRunOverrides::max_iteration_behavior` reaches both `run_tool_call_loop` call sites in `run`. |
| `crates/zeroclaw-runtime/src/cron/scheduler.rs` | `run_agent_job` passes `SummaryThenStop` and turns `ToolLoopStopped` into `(false, "agent job stopped: <reason>\n\n<summary>")`; `execute_job_with_retry` does not retry that prefix. Tests drive a scripted provider through `execute_and_persist_job` and read `cron_runs`: `agent_run_that_hits_max_tool_iterations_is_recorded_as_error_once`, `agent_run_stopped_by_the_loop_detector_is_recorded_as_error_once`, `agent_run_that_finishes_within_the_cap_is_still_ok`. |
| `crates/zeroclaw-runtime/src/tools/spawn_subagent.rs` | Sets the new override field to the default. |

### Cron delivery can be failures-only (`delivery.mode = "on_failure"`)

`announce` delivered every run, so the only way to be told about a failure was to be
told about every success too, and nothing else alerted on a failed run.

| File | Why |
|---|---|
| `crates/zeroclaw-runtime/src/cron/scheduler.rs` | `deliver_if_configured` sends an `on_failure` job's output only when the run did not succeed. Tests: `on_failure_delivery_sends_failed_runs_only`, `on_failure_delivery_requires_a_channel_and_target`. |
| `crates/zeroclaw-runtime/src/cron/mod.rs` | `validate_delivery_config` accepts `on_failure` with the same channel/target rules as `announce`. |
| `crates/zeroclaw-runtime/src/tools/cron_add.rs`, `cron_update.rs` | The `delivery.mode` enum lists `on_failure`. |
| `crates/zeroclaw-config/src/schema.rs` | `DeliveryConfigDecl.mode` doc. |

The dashboard's cron page is unchanged: it can create only `none`/`announce` jobs and
shows an `on_failure` job's delivery as `none` (read-only; it never rewrites it).

### `allowed_tools` names MCP tools like any other tool (tools, runtime)

Upstream (#7547) auto-admitted every `<server>__<tool>` name once a risk profile's
`allowed_tools` was non-empty, so an allowlist of read tools still offered and ran
`mastertech__remote_exec_start` and `mastertech__plugin_deploy_remote`. A non-empty
list now admits exactly the names it contains; `excluded_tools` still subtracts; a
cron job's per-run list still intersects with the profile's.

| File | Why |
|---|---|
| `crates/zeroclaw-tools/src/tool_search.rs` | `ToolAccessPolicy::is_tool_allowed` drops `\|\| name.contains("__")`. This one policy gates eager registration, the deferred prompt section, `tool_search` search/select/activation, pinned resources and `mcp_resources`/`mcp_prompts`. Tests: `risk_profile_allowlist_admits_only_the_mcp_tools_it_names`, `excluded_tools_*`. |
| `crates/zeroclaw-runtime/src/tools/delegate.rs` | `delegate_admits_with_mcp` (its own copy of the exception) becomes `delegate_admits`. |
| `crates/zeroclaw-runtime/src/tools/scoped.rs` | Tests at the assembly boundary against a mock `mastertech` MCP server, eager and deferred: `risk_profile_allowed_tools_registers_only_the_listed_mcp_tools`, `risk_profile_allowed_tools_keeps_unlisted_mcp_tools_out_of_tool_search`, `excluded_tools_subtract_a_listed_mcp_tool_and_leave_others`, `cron_allowed_tools_intersects_with_the_risk_profile_list`. |
| `crates/zeroclaw-runtime/src/agent/loop_.rs`, `crates/zeroclaw-channels/src/orchestrator/mod.rs`, `crates/zeroclaw-gateway/src/lib.rs` | Tests and doc comments that pinned the auto-admit. |
| `crates/zeroclaw-config/src/schema.rs`, `docs/book/src/tools/mcp.md`, `docs/book/src/tools/overview.md` | The documented contract. |

Skill tools with `kind = "mcp"` are unchanged: a skill that names an MCP target is an
explicit grant and still reaches it (the shop's skills declare no tools).

### A loop-detector repeat means the same call (runtime)

Measured on the shop box (trace 2026-09-17..24): five of eight `shelf_triage` breaks
were the no-progress detector counting per-service lookups with different arguments
that all returned the same empty result, and the ping-pong detector compared tool
names only, so per-item `record_shelf_candidate`/`ensure_order_records` pairs could
trip it. The exact-repeat detector already keyed on name plus arguments; the other
three breaks were genuine (`list_waiting_services` with identical arguments five
times running).

| File | Why |
|---|---|
| `crates/zeroclaw-runtime/src/agent/loop_detector.rs` | `ToolCallRecord::same_call` (name and arguments). Ping-pong needs the same two calls alternating; no-progress needs the same call returning the same result five or more times, non-contiguously (contiguous runs stay with exact-repeat and `max_repeats`). Tests: `per_item_calls_with_identical_acknowledgements_never_trip_the_detector`, `no_progress_ignores_distinct_arguments_with_identical_results`, `ping_pong_ignores_alternation_with_varying_args`. |
| `crates/zeroclaw-runtime/src/agent/turn/results_collect.rs` | Tests: distinct arguments with identical output pass; the same call repeated still breaks. |

This narrows upstream #7681, which targeted near-duplicate shell commands with
different arguments and identical output. Those are now bounded by
`max_tool_iterations` and, when set, `pacing.loop_detection_min_elapsed_secs`.

### Rolling trace trim runs once per quarter window (log)

`rolling` counted and rewrote the whole trace on every event once it was at the cap:
with `log_persistence_max_entries = 20000` that rewrote a 310 MB file about 2,900
times a day (~0.9 TB/day on the shop box), and a trim that failed or a process that
died mid-trim left its temp file behind (3.1 GB of `runtime-trace.tmp.*`).

| File | Why |
|---|---|
| `crates/zeroclaw-log/src/writer.rs` | **Since v0.9.1 only the stale-temp sweep is fork code:** upstream #13201 / #12643 adopted the quarter-window trim and the failed-trim cleanup, and the fork's `rolling_high_water` code and its three trim tests were dropped for upstream's. Before v0.9.1: the worker counts appends and trims back to `max_entries` only once the file holds `max_entries + max_entries / 4` lines, counting the file once at startup. A failed trim removes its temp file, and writer init removes `<stem>.tmp.<pid>.<nanos>` files not written for ten minutes. Tests: `rolling_trims_only_after_a_quarter_window_past_max_entries`, `rolling_appends_below_the_high_water_mark_keep_the_same_file`, `rolling_counts_lines_already_in_the_file_at_startup`, `init_removes_stale_rolling_trim_temp_files`. |
| `crates/zeroclaw-config/src/schema.rs`, `docs/book/src/ops/observability.md`, `docs/book/src/architecture/logging.md` | The window and cleanup contract; `rotating` added to the mode list. |

### Per-session routing headers: `{session_hash}` in `extra_headers` (providers)

A LiteLLM pool keeps a conversation on one backend (and its prompt cache) only when
every call carries the same session id. Upstream sends `extra_headers` verbatim, so
one config value pinned every conversation of an agent together. Ours replaces
`{session_hash}` in a header value with the SHA-256 hex digest of the active
`TOOL_LOOP_SESSION_KEY`, per call; the raw session or channel id never leaves the
box. A call with no active session omits a templated header; literal headers are
unchanged. `~/.zeroclaw/config.toml` relies on it (`zc-comfy`, `zc-curator`,
`zc-director-{session_hash}`).

| File | Why |
|---|---|
| `crates/zeroclaw-providers/src/compatible.rs` | `resolved_extra_headers()` resolves the template; `http_client()` and `streaming_http_client()` use it. The three streaming entry points take `for_current_session()`, a clone with the headers resolved before the spawned stream task leaves the turn's task-local scope. Test: `session_headers_isolate_conversations_and_survive_streaming_tasks` (two sessions differ, one session keeps its id across a compacted streaming call, an unscoped call omits the header, literal headers pass through, the configured template is not mutated). |
| `docs/book/src/providers/configuration.md` | The `{session_hash}` contract and an `x-litellm-session-id` example. |

### Shell output of listed programs carries image attachments (`[shell_tool] attachment_commands`, runtime)

Upstream #10938 stopped reading `[IMAGE:...]` lines in tool text: only tools that
declare attachments put an image in front of the model, and `shell` declares none.
An agent that renders through a CLI over `shell` and then inspects the render lost
its sight of it. Ours adds `[shell_tool] attachment_commands`, empty by default
(upstream behaviour). When a command runs a listed program in command position
(after `NAME=value`, `env`/`nice`/`nohup`/`time`/`exec`/`command`/`timeout` and their
flags and numeric arguments), each whole stdout line `[IMAGE:<absolute path>]`
naming an existing png/jpg/jpeg/webp/gif/bmp file is declared as an image
attachment; duplicates count once and more than 8 distinct images declare none
(the listing rule of the pre-#10938 promotion). The marker text stays in the body,
so a reply can still copy it for channel delivery. `~/.zeroclaw/config.toml` lists
`comfy-gen`.

| File | Why |
|---|---|
| `crates/zeroclaw-config/src/schema.rs` | `ShellToolConfig::attachment_commands`. |
| `crates/zeroclaw-runtime/src/tools/shell.rs` | `with_attachment_commands`, `command_runs_listed_program`, `listed_program_image_attachments`. Tests: `listed_program_matches_in_command_position_only`, `listed_program_image_lines_become_attachments`, `listed_program_image_listing_declares_none`, `shell_declares_images_only_for_listed_programs`. |
| `crates/zeroclaw-runtime/src/tools/mod.rs` | The registered `shell` tool takes the root config's list. |

### Local admin needs this run's admin token (gateway)

Upstream admits any loopback caller on `/admin/reload`, `/admin/shutdown` and
`/admin/sop/*` as the local CLI. A reverse proxy or tunnel on the same host relays
remote callers from loopback, so on a gateway published that way those routes
answered remote callers with no credential. Ours requires the current
`X-ZeroClaw-Admin-Token` on every local admin route: the per-run token the gateway
writes owner-only to `gateway-admin.token` in its data directory. The CLI reads and
sends it. Remote administration is unchanged (`gateway.allow_remote_admin` plus a
paired bearer). Upstream v0.9.0 still allows loopback without a token.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/lib.rs` | `require_gateway_admin_token`; `AdminReloadGate::RequireLocalToken` replaces `Allow`; shutdown and the pairing-code routes require the token too. Tests: `admin_reload_gate_loopback_requires_local_token`, `admin_mutations_refuse_proxied_loopback_without_current_admin_token`. |
| `crates/zeroclaw-gateway/src/api_sop.rs` | `/admin/sop/*` take the same gate. |
| `src/main.rs` | `gateway_local_admin_client`: loopback hosts only, sends the token, follows no redirects. Tests: `gateway_local_admin_client_requires_local_host_and_token_file`, `gateway_admin_cli_sends_owner_file_token_and_does_not_follow_redirects`. |
| `crates/zeroclaw-config/src/pairing.rs` | Header documentation. |
| `crates/zeroclaw-runtime/locales/en/cli.ftl` | Two CLI messages. |
| `docs/book/src/ops/network-deployment.md` | Local admin needs the token; proxies must not inject it. |

### Every workspace Markdown file is readable and editable through `/api/personality` (gateway)

Agents like `director` (workspace `~/comfy-gate/director`) keep notes such as `OWNER.md`,
`SCREENPLAY.md` and `queue/*/report.md` beside the fixed personality files, and the zc-codex
Memory tab could not see them. `GET /api/personality?agent=<alias>&all=true` now also lists every
other `.md` file in the workspace by relative path (shallowest first, `complete: false` past 2,000
files); without `all` the index is upstream's. Hidden entries (`.prev-*`, `.git`),
`node_modules`, `target`, `__pycache__` and symlinks are not listed, and depth stops at 8 folders.
`GET`/`PUT /api/personality/{*filename}` serve those paths: an existing regular file whose
canonical path stays inside the workspace, saved only with `expected_mtime_ms`. Allowlisted names
keep upstream's behavior, including creating a missing file.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/api_personality.rs` | `AgentQuery.all`, `Target`, `is_workspace_markdown_path`, `resolve_workspace_file`, `list_workspace_markdown`, `FILE_ROUTE`. Tests: `validate_filename_admits_workspace_markdown_paths_only`, `workspace_listing_skips_hidden_skipped_symlinked_and_root_allowlisted_files`, `workspace_files_resolve_only_inside_the_workspace`, `file_route_carries_nested_paths_and_leaves_templates_static`. |
| `crates/zeroclaw-gateway/src/lib.rs` | The file route is the `{*filename}` wildcard (`api_personality::FILE_ROUTE`) instead of `{filename}`. |

### The phone's Films cards (gateway)

Logan picks the nightly films from the zc-codex Films tab: he keeps or drops women from casting
sheets and orders films (one of his women, a place, one to three acts). As with the rating card,
the gateway only authorizes the paired device and runs the helper named by `ZEROCLAW_FILM_CARDS`
(`comfy-gate/director/cards.py`) with a fixed argument array. The helper owns what all of it means
and answers every call with the whole snapshot. Unset, every route answers 501.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/session_films.rs` (NEW) | `GET /api/sessions/{id}/films` runs `list`; `POST …/films/casting` runs `cast` (the helper draws in the background, so the 12 s `run_args` limit holds); `POST …/films/casting/{sheet}/pick` maps `{"index","verdict"}` through `pick_args()`; `POST …/films/orders` maps `{"woman","place","acts","notes"}` through `order_args()`; `POST …/films/orders/{order}/cancel`. Values go in as `--name=value` so phone text never becomes an option; ids must be the helper's shapes (`valid_id`). A helper's non-zero exit is a 400 carrying its stderr (the `Comfy job observer: ` prefix stripped); anything else from it is a 502. Tests: `a_keep_or_drop_is_one_fixed_helper_call`, `an_order_cannot_smuggle_options_or_run_long`, `ids_are_the_helpers_own_shapes`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `mod session_films;` and the five routes. |

### Render-complete alerts: a local admin socket on `/ws/chat`, and alert turns that carry their files (gateway)

The comfy agent queues a render, polls `comfy-gen video-status --wait 60`, and ends its turn
when the render outlives it, so nobody was told when it finished. comfy-gen's notifier
(`comfy-notify.service`, `zeroclaw-homelab`) now opens a socket on the originating `gw_`
session once a render is final and sends one alert message, and the agent answers it with
the result. Two gateway pieces make that possible.

**Local admin socket.** `/ws/chat` accepts `X-ZeroClaw-Admin-Token` from a loopback peer, the
gate `/admin/*` uses (`require_localhost` plus `require_gateway_admin_token`), so a same-host
proxy or tunnel still needs the owner-only `gateway-admin.token`. Such a socket:

- needs no paired token and no `?agent=`, and runs as the session's stored `agent_alias`;
- takes `session_id` as the stored key `gw_<uuid>` or the bare `<uuid>`;
- only resumes. Without a `session_metadata` row it gets
  `{"type":"error","code":"SESSION_NOT_FOUND"}` and a normal close before anything is
  written: no `set_session_agent_alias`, no name, no `session_created`. A stored agent that is
  missing or no longer configured gets `SESSION_AGENT_UNKNOWN`, an unreadable store
  `SESSION_RESTORE_UNAVAILABLE`. It checks again before stamping and before every turn (under
  the session permit), so a session deleted while the socket is open is refused rather than
  recreated by the `running` state write. When the refused turn is steering chained behind
  the previous one, that steering is answered `STEERING_CLOSED` (its text in `content`) on
  this socket and every resumed one, and the hub ends with the refusal frame;
- stamps no `origin_principal` and carries no approval subject. With
  `gateway.scope_sessions_to_device = true` it is refused like any caller without a device
  principal (`session_owned_by_other_device`); ubuntu-ai-amd runs with scoping off;
- otherwise behaves as a resumed socket: `session_start` with `resumed: true`, `turn_resume`
  and steering while a turn runs, and the same error codes.

A wrong token, or the header from a non-loopback peer, is ignored and the request takes the
normal auth path unchanged.

**Alert turns carry their files.** A turn run by a local admin socket whose message's first
line starts with `[comfy-gen] finished:` gets a marker for each `file: <path>` line:
`[VIDEO:…]` for mp4/webm/mov/mkv, `[IMAGE:…]` for png/jpg/jpeg/webp/gif. A path counts only if
it is absolute, already canonical (no symlink anywhere in it, no `.` or `..`, as
`session_media::read_image` requires), an existing regular file, and under the agent workspace
or the session's comfy-jobs outputs (`<CG_JOBS_DIR, else install root/comfy-jobs>/records/<sha256 of
the session key>/outputs`, where `jobs::delivered` caches images). A marker counts only as a
whole line that is exactly `[VIDEO:<path>]` or `[IMAGE:<path>]` after trimming, the form
zc-codex (`media_tag`) renders and `session_media` serves; an inline, lowercase or padded one
does not. Missing markers go on top, one per line, in alert order. `done.full_response` gains
each one it lacks. The persisted rows gain each one no assistant row of the turn has, on the
last assistant row (a turn without one gains one), so a turn continued by steering carries it
once. A line zc-codex would also show as that file (a padded or wrong-kind marker, the bare
path) is dropped where a marker is added, so the file renders once.
`render_delivery::reconcile` keeps every marker for an alerted path, even on a turn that
rendered. Refused paths are logged. The same text from any other socket gets none of this,
and neither does steering chained behind a turn on the local admin socket: only the message
that socket sent is an alert.

Not built: idle sockets observing turns another socket runs. zc-codex sees an alert turn
through its state poll and history refresh.

| File | Why |
|---|---|
| `crates/zeroclaw-gateway/src/render_alert.rs` (NEW) | `is_alert`, `delivery_roots`, `alerted_files` (path checks), `ensure_markers`. Tests `only_the_first_line_marks_an_alert`, `delivery_roots_are_the_agent_workspace_and_the_sessions_job_outputs`, `alerted_files_keep_only_canonical_media_files_inside_the_roots`, `a_message_without_the_alert_header_names_no_files`, `missing_markers_go_on_top_in_alert_order_and_are_added_once`, `a_marker_the_model_already_wrote_is_not_duplicated`, `only_a_whole_line_canonical_marker_counts_as_delivered`, `a_line_a_client_shows_as_the_file_gives_way_to_the_marker_line`, `a_steered_turn_carries_each_marker_once_across_its_rows`, `a_marker_of_the_wrong_kind_or_path_does_not_count`, `only_the_last_assistant_row_gains_markers_and_a_turn_without_one_gets_a_row`, `no_alerted_files_changes_nothing`. |
| `crates/zeroclaw-gateway/src/ws.rs` | `handle_ws_chat` takes the peer address as `Option<Extension<ConnectInfo<SocketAddr>>>` and branches to `handle_local_admin_socket` before the dashboard and paired-token paths; `is_local_admin`, `with_chat_protocol` (shared protocol echo), `local_admin_target`, `session_not_found_frame`, `SocketCaller.local_admin`. `handle_socket` refuses a missing session at the resume guard and again before stamping, and skips `set_session_agent_alias` for a local admin. `process_chat_message` takes `local_admin` and `chained` (set by both call sites for every turn after the first of a chain): it refuses a turn on a deleted session through `refuse_turn`, as it now does `SESSION_RESTORE_UNAVAILABLE`, and its `Ok` arm runs `alerted_files` (only when not `chained`), `reconcile(.., protected)`, then `ensure_markers` before persisting. Fixtures `ParkedTurnFixture::spawn_local_admin`, `serve_chat_local_admin`, `ChainProbeBackend`. Tests `a_local_admin_socket_resumes_an_existing_session_as_its_stored_agent`, `the_admin_header_counts_only_from_loopback_with_this_runs_token`, `a_local_admin_socket_never_creates_or_stamps_a_missing_session`, `an_alert_turn_on_a_local_admin_socket_carries_every_alerted_file`, `an_alert_sent_on_a_normal_socket_gets_no_markers`, `steering_chained_on_a_local_admin_socket_is_not_an_alert`, `a_chained_turn_on_a_deleted_session_refuses_its_steering_and_ends_the_run`, `a_chained_turn_that_cannot_restore_history_refuses_its_steering_and_ends_the_run`. |
| `crates/zeroclaw-gateway/src/render_delivery.rs` | `rewrite`, `rewrite_with` and `reconcile` take `protected` paths whose markers are always kept. Test `a_protected_marker_survives_a_turn_that_rendered_and_is_not_added_twice`. |
| `crates/zeroclaw-gateway/src/lib.rs` | `mod render_alert;` |

Conflict note: keep `peer` optional in `handle_ws_chat`. A required `ConnectInfo` fails every
upgrade on a router served without connect info, which the `ws.rs` test servers are. A new
`set_session_*` call in `handle_socket`'s connect block must be skipped for `local_admin`: those
writes upsert, so a local admin socket would recreate a deleted session with no compile error.
A new `render_delivery::reconcile` call site must pass the alerted paths. A new
`process_chat_message` call site must pass `chained = true` for every turn after the first of
a chain; otherwise another socket's steering chained on a local admin socket gets the alert
path, and a refused chained turn leaves the hub running.

Companion change in `zeroclaw-homelab/comfy-gen`: the notifier that writes the alert text and
connects with the admin token, read fresh from `gateway-admin.token` on every attempt because
the token rotates on every gateway start.

### Per-file bootstrap cap is a runtime-profile setting (`bootstrap_max_chars`, config, runtime)

Upstream hardcodes the per-file cap on injected workspace files (AGENTS.md,
SOUL.md, TOOLS.md, ...): 6000 chars with `compact_context` (the default), 20,000
without. Turning `compact_context` off to get the larger cap also changes the
prompt layout (tool descriptions, shell-dialect and channel sections), and
20,000 is itself a ceiling: on 2026-12-15 the director's AGENTS.md (6,499) was
cut at 6000 and comfy's TOOLS.md (19,922) was 78 chars under 20,000.

| File | Why |
|---|---|
| `crates/zeroclaw-config/src/schema.rs` | `runtime_profiles.<name>.bootstrap_max_chars` (`None`/`0` = built-in default), `effective_bootstrap_max_chars()`, and `ResolvedRuntime.bootstrap_max_chars`. |
| `crates/zeroclaw-runtime/src/agent/system_prompt.rs` | `bootstrap_max_chars_for(compact_context, override)`: the one place the per-turn cap is chosen. |
| `crates/zeroclaw-runtime/src/agent/loop_.rs`, `agent/turn/mod.rs`, `crates/zeroclaw-channels/src/orchestrator/mod.rs` | The four prompt builders call the helper instead of picking the constant themselves. |
| `crates/zeroclaw-runtime/src/doctor/mod.rs` | `doctor` measures against the same cap, and drops the "set `compact_context = false`" hint when an explicit cap is set. |
| `docs/book/src/ops/troubleshooting.md` | Names the setting as a fix. |

### Documentation

| File | Why |
|---|---|
| `docs/book/src/architecture/background-work-lifecycle.md` | Cron run statuses, stopped runs, and `on_failure` delivery. |
| `docs/book/src/architecture/session-lifecycle.md` (NEW) | Deep-dive: store, key families, sessionless surfaces, lifecycle, fork surfaces. |
| `docs/book/src/SUMMARY.md` | Registers the new page under Architecture. |
| `docs/book/src/architecture/runtime-state-and-persistence.md` | Chat/channel-sessions row: scoped TTL sweeps and `origin_principal` note. |
| `docs/book/src/gateway/api.md` | "Session endpoints" section: REST verbs, id resolution, SSE lifecycle types. |
| `LOCAL-CHANGES.md` (NEW) | This manifest. |

## Merge runbook

```bash
git fetch origin
git switch -c upstream-merge/<tag> main   # short-lived; delete after merging
git merge <tag>          # e.g. v0.8.6
# resolve, validate (cargo test, then a release build), then:
git switch main && git merge --ff-only upstream-merge/<tag>
```

New-file additions never conflict: `crates/zeroclaw-gateway/src/session_events.rs`,
`crates/zeroclaw-gateway/src/session_tool_context.rs`,
`crates/zeroclaw-gateway/src/ws_hub.rs`, `crates/zeroclaw-gateway/src/render_alert.rs`,
`src/sessions_cli/`, `docs/book/src/architecture/session-lifecycle.md`,
`web/src/components/ThreadsPanel.tsx`, and this file are fork-only paths.
Conflicts concentrate in the shared files below.

| Hotspot | What ours adds | Resolution guidance |
|---|---|---|
| `crates/zeroclaw-config/src/schema.rs` | `gateway.scope_sessions_to_device` near the gateway section; doc-comment edits on both `session_ttl_hours` knobs | Keep both sides; upstream adds fields to the same structs frequently. Re-run schema-derived generators if the merge touches them. |
| `crates/zeroclaw-gateway/src/ws.rs` | Principal stamping, adopt guard, and event emission around `handle_socket` connect/resume and the per-turn state writes; the local-admin branch at the top of `handle_ws_chat` and the `local_admin` guards in `handle_socket` and `process_chat_message` | Keep both; ours wraps upstream's resume and state-transition points rather than replacing them. Re-check any upstream change to `set_session_agent_alias` call sites against the adopt guard and the `local_admin` skip. |
| `crates/zeroclaw-gateway/src/api.rs` | Shared session-id resolution helper plus event emission in the session handlers | Prefer ours inside `handle_api_session_*`; take upstream elsewhere in the file. If upstream rewrites a session handler, re-apply id resolution and event emission on top. |
| `crates/zeroclaw-gateway/src/lib.rs` | Hourly TTL task replacing the one-shot startup sweep; `session_events` module wiring | Take upstream for unrelated router/daemon churn; keep our sweep task and module wiring. Watch for upstream edits to the old startup `cleanup_stale` block, which we removed. |
| `crates/zeroclaw-channels/src/orchestrator/mod.rs` | Channel-family TTL sweep near the shared-store setup in `start_channels` | Keep both; ours is additive next to store construction. |
| `web/src/lib/i18n.ts` | Threads UI string keys | Union of both key sets; conflicts are line-adjacency noise. |
| `crates/zeroclaw-gateway/src/lib.rs` AppState | — | v0.8.5 **removed** `webhook_secret_hash` in favour of `configured_gateway_webhook_secret_hash(state)` resolved from live config. Every AppState literal (including ~20 test literals in `api.rs`) must drop it and keep `claude_code_hook_secret_hash`. |
| `crates/zeroclaw-channels/src/webhook.rs` | Bind address + direct-message treatment | Keep both; re-apply on top of upstream's rewrite. **After every merge, grep for `WebhookChannel::new` and `WebhookConfig {` across the tree.** The fork's `bind_address` is parameter 3 of 11 and a field of `WebhookConfig`, so any call site or literal upstream adds shifts every later argument by one — a new positional site fails to compile, but one that upstream later grows an 11th argument for would compile with `secret` landing in `auth_header`. v0.8.5 added two such sites: `orchestrator/mod.rs` (test helper) and `zeroclaw-runtime/src/daemon/mod.rs` (`webhook_only_config_is_supervised`). |
| `web/src/lib/ws.ts` | `adopt` flag | v0.8.5 moved session-id storage out of `ws.ts` into `web/src/lib/chatSessions.ts` (`getActiveSessionId` / `setActiveSessionId`) and made `sessionId` a required `WebSocketClientOptions` field. Keep only `adopt` here; repoint any `setSessionId` importer at `chatSessions`. |
| `src/main.rs` | `sessions` subcommand arm | Keep both arms; upstream adds subcommands in the same match. |
| `crates/zeroclaw-gateway/src/dashboard_core.rs` | `session_messages` passes `SessionMessagesQuery` (tool context) to the fork's handler | Keep the extra argument if upstream rewrites the wrapper. |
| `crates/zeroclaw-runtime/src/tools/delegate.rs` | Exact-name `delegate_admits` and the critic `sub_hooks` on the delegated child loop | Take upstream's file and re-apply both: upstream still auto-admits `__` names and passes `hooks: None`. |

## v0.8.6 merge record (2026-10-23)

`v0.8.6` (`c47322131`, 576 commits) merged into `main` at `860268793`: 40 files conflicted.

**Superseded by upstream** (resolved toward upstream):
- `66f4d6d993` → #10538. Upstream's `client_gone` / `detach_mid_turn`; the fork's 5 s stalled-write detach is kept.
- `bb25160b01` → upstream's `session_queue.generation()` / `PersistedWatermark`. The hub's finished-turn count is retired.
- `d377d6bc14` / `1e01dfc6d3` → `TurnStop{LoopDetector|IdenticalOutput|MaxIterations}`.
- `30688df629` runtime half → #11617 / #11725 / #11181.

**Re-ported onto upstream's shape:**
- Turn-hub replay with parked approvals (`7d80609b4b`).
- Unread steering, chained or refused (gateway half of `30688df629`).
- Tool context across reconnects (`c06ca51976`, `21cdc2d564`); seeding now lives in `restore_agent_history`.
- Cron `on_failure` (`1e82289e88`), `app.<alias>` / `cron_result` (`61b879223b`) and the gate (`0394f8afd5`, `f076d7b557`), rebuilt on `CronDeliveryOutcome` / `DeliveryDisposition` and admission.
- `SummaryThenStop` via `StoppedTurnOutput`.
- Stream-guard bracket prose (`5e0223ab0e`) as step 9 of `evaluate_pending`.
- Loop-detector same-call keying (`a73fd57a80`) over upstream's Block cap.
- Shell-approval escalation (`26120e6e8b`, `34df5789e7`, `f1e815668f`) interleaved with upstream's Windows path check.
- Critic hook (`95cc7bb502`, `4aa4a21287`) on `HookRunner::from_root_config`, plus delegate `sub_hooks`.
- `compatible.rs` truncation notice, empty-turn resample and `{session_hash}` headers (`d98fed2775`, `a7fca88b03`, `66bd57418a`).
- Web-tools helper (`7460214d33`), now sharing the registry's constructors.

**Kept as is:**
- `892cd610c8` (exact-name MCP admission).
- `8fe9bf02ea` (rolling trim; upstream's `rolling` still rewrites per append).
- The session set, now with **both** owner columns.
- `/api/complete`, experiment rating, render delivery, memory corrections / clear scoping, the `cc_` family.

**New in this merge:**
- `agent::run` passes a `HookRunner` when `hooks.enabled`. Upstream passes `None`, so cron, one-shot, CLI and sub-agent tool calls never reached `webhook_audit` or the critic.
- `zeroclaw-runtime` sets `#![recursion_limit = "256"]`, because that HookRunner deepens the `cron_run` / `delegate` futures past the default `Send` proof depth.
- `zeroclaw-gateway` sets `#![recursion_limit = "256"]` too: the `/ws/chat` `handle_socket` future overflows the default `Send` proof depth when the crate is built under a root without the limit (`cargo web build` failed with E0275 at `ws.on_upgrade`).

**Silent mis-merges found and fixed:**
- `approval/mod.rs`: git moved the fork's `shell_policy: None` into upstream's `for_new_turn` and dropped it from `derive_for_risk_profile`, with no conflict marker.
- Test literals missing fork fields (`GatewayConfig.web_tools_enabled`).
- Fork tests using the removed `config.write()` and the 2-arg `PairingGuard::new`.

**Validation:**
- `cargo +1.98.0 clippy --workspace --exclude zeroclaw-desktop --all-targets --features tools-compat -- -D warnings` is clean. 1.98.0 is upstream CI's pin; 1.99's new lints fire only on upstream-identical code.
- `cargo fmt --check` is clean except upstream's own `tests/architecture/release_workflow.rs`.
- Tests ran on 1.99.1 with an isolated `HOME`. **Never run the fork's tests with the real HOME:** they create fixture agents in the live `~/.zeroclaw`.
- `zeroclaw-desktop` needs GTK dev libraries and is excluded on headless hosts.
- Build production binaries with ≥1.98.1: 1.98.0 has the P-critical vtable miscompile (rust-lang/rust#161441).

**Open follow-ups:**
- `run_approval_manager` (`loop_.rs`) and the turn-level managers attach no shell policy. Pre-existing on fork `main`; it only matters for profiles with an `approval_route`.
- The structured non-streaming `chat` path in `compatible.rs` lacks the truncation notice and resample.
- The native dispatcher still uses `normalize_tool_arguments` rather than upstream's schema-aware `recover_structured_arguments`.
- `TurnHub::turns_finished` is unused.
- Stale doc comments: `turn/knobs.rs:16`, the schema doc for `loop_detection_no_progress_min_calls`, and the `__` auto-admit wording in `tool_search.rs` tests and `schema.rs`.

## v0.9.0 merge record (2026-11-13)

`v0.9.0` (`6c78ba59b`, 120 commits) merged on top of fork `main` `accbaeecb` and the
admin-token hardening (`4fee567eb`): 10 files conflicted.

**Superseded by upstream** (resolved toward upstream):
- `418d409a5` (boot-time `reclaim_orphaned_running`) → #11523's `recover_abandoned_turns`,
  which runs under the cross-process config-ownership guard before the daemon starts and
  settles the same rows (state `error`, turn id kept). The fork's trait method, SQLite
  implementation, daemon call and three tests are removed.

**Re-ported onto upstream's shape:**
- `delegate.rs`: upstream's file (bounded-registry rewrite, typed target-memory
  replacements, new tests) with exact-name MCP admission (`delegate_admits`, `892cd610c`),
  the fork's three admission tests, and the critic `sub_hooks` on the delegated child loop
  (`4aa4a2128`) re-applied.
- `ws.rs`: the fork's turn-hub loop (chained steering, `send_turn_frame`, reconnect replay)
  with upstream's dashboard `SessionWatch` threaded through it. `handle_socket` takes
  upstream's `SocketCaller` plus `adopt`; `process_chat_message` takes the watch. For a
  signed-in socket the turn follows upstream: a `session_lost` arm, a `session_admits_now`
  check on each client frame, and every write raced against the session ending close the
  socket with the session's code, and `end_session_mid_turn` denies its parked approvals.
  A signed-in viewer that left or whose session ended chains no unread steering
  (`finish_or_chain_admitted`). A signed-in socket that rejoins a running turn
  (`observe_running_turn`) closes when its session ends, and its messages wait for its own
  turn instead of steering. Upstream's between-turn arms merged unchanged. A paired-token
  socket carries no watch, so nothing changes for it.
- `/api/sessions` list, delete, rename and abort route through upstream's `dashboard_core`
  wrappers, which hand every caller but a scoped account to the fork's
  `api::handle_api_session_*`. `dashboard_core::session_messages` passes the fork's
  `SessionMessagesQuery` through.
- Web: `AgentContext` keeps the adopt flow and ownership guard beside upstream's per-socket
  conversations, with one `socketGeneration` counter for both. `AgentChat` takes upstream's
  header and `canSend` gating and keeps the threads button (operator pages only), the
  jump-to-bottom toolbar and the approval lock. `Sidebar` takes both import sets.

**Kept as is:**
- Session-store tool context (`append_turn`, `load_conversation`) beside upstream's
  `append_authorized` / `set_session_name_authorized`, which only the RPC core path uses.
- The fork's media, jobs and experiments session routes, `claude_transcript_router`, and
  `render_delivery` beside upstream's `relay_ingress`.

**Checked for silent mis-merges:** upstream added no `WebhookChannel::new` call site (all 20
take the fork's 11 arguments); no `contains("__")` admission came back in
`ToolAccessPolicy` or `delegate_admits`; `/admin/sop/*` still go through
`RequireLocalToken`.

**Validation** (Windows 11, Rust 1.98.1, isolated `ZEROCLAW_CONFIG_DIR`; fork CI does not run on PRs):
- `cargo check` and `cargo clippy` (`--workspace --all-targets --exclude zeroclaw-desktop`) and
  `cargo fmt --check` are clean apart from pre-existing Windows-only dead-code warnings.
- Unit tests: `zeroclaw` bin 511/511, lib 287/287; channels 2051/2051; infra 345/345;
  runtime 6029/6045 (the 16 tunnel tests spawn `sh`/`sleep`); config 1946/1948 (Windows
  code page; the harness's `ZEROCLAW_CONFIG_DIR`); gateway 1004/1009 (three Windows-only
  tests, and two web-tools search tests that need `tools-external`, which only `ci-all`
  enables). All 103 `ws::tests` pass, upstream's signed-in session tests included.
- Web: `tsc -b` clean after `cargo web gen-api`; every unit test script passes
  (`sessionLifecycle` 63/63); `vite build` succeeds.
- Found by the tests and fixed in the merge: the signed-in session-end gaps in `ws.rs`;
  the admin CLI test's paircode mock lacked `"success": true` (it had never passed); an
  `#[allow(clippy::too_many_arguments)]` that the auto-merge moved onto the wrong function
  in `max_iter.rs`.

**Open follow-ups:**
- `zeroclaw config migrate` (schema v4) on each host after its first v0.9.0 start; the
  shop box and the warehouse controller configs use none of the retired keys.

## v0.9.1 merge record (2026-12-15)

`v0.9.1` (`3dfe4a2932`, 536 commits over v0.9.0) merged into `main` from branch
`upstream-merge/v0.9.1`: 30 files conflicted (87 hunks).

**Superseded by upstream** (resolved toward upstream):
- Approval arguments (`4f1b6ca5f5`) → #12883. Both sides had picked `TurnEvent::ApprovalRequest.arguments`. The gateway now uses upstream's `display_arguments`: secret keys are redacted at any depth (`redact_args` only did the top level), values are never truncated, and the field is omitted above 16 KiB instead of sent as `null`. `approval::redact_args` is no longer called outside its tests.
- Rolling trace trim (`8fe9bf02ea`) → #13201 / #12643; only the stale-temp sweep is kept.
- `agent_scoped.rs` `supersede`: git kept both impls (E0201). Upstream's, which delegates to `supersede_for_agent` (#12782), is kept.
- `looks_like_secret_key` is upstream's `zeroclaw_infra::redact` copy (same list).

**Re-ported onto upstream's shape:**
- Stream-guard bracket prose (`5e0223ab0e`) moved with the guard into `zeroclaw-tool-call-parser` (#12445).
- Shell `attachment_commands` (`fe3f91f0ba`) now decorates the `ToolResult` of upstream's shared `run_shell_command` (#11456 memory watchdog).
- Shell-approval escalation (`26120e6e8b`, `34df5789e7`, `f1e815668f`) on upstream's `ShellGrammar` checks (#11994); `operator_can_override` still takes the dialect.
- Web-tools bridge: `web_search_tool()` gains #12894's SearXNG CA path and the Firecrawl, Autom and Sofya overrides.
- `/ws/chat`: upstream's `ask_user` / `escalate_to_human` capability (#12886), session titles (#13174), `context_display`, and the live-agent checks are ported into the turn-hub chains. Questions are per socket and fail at once on detach or session end, unlike parked approvals; `channel_message` frames are live-only. A turn whose agent is no longer dispatchable is refused through `refuse_turn`, chained steering included.
- Admin routes: upstream's `request_is_local` (a request relayed by a trusted forwarding proxy is not local, #12792 / #12281) plus the fork's local admin token, on `/admin/shutdown`, `/admin/reload` and `/admin/sop/*`.
- Cron `cron_result` frames are gated on upstream's `announce_delivery_decision` (#11918), so a quiet `NO_REPLY` run sends no frame to the app. `deliver_announcement` checks app delivery before upstream's disabled-instance refusal (#12502).
- Session metadata reads `principal_id, origin_principal, title`; the `title` migration follows `origin_principal`.

**Dropped:**
- Upstream test `a_prompt_queued_behind_a_running_turn_is_refused_after_the_agent_is_disabled`: under the fork, a second socket's prompt during a running turn becomes steering, so "queued behind the permit" cannot happen.

**Silent mis-merges found and fixed:**
- `max_iter.rs`: `finish_after_max_iterations` lost #12506's `tool_context` parameter and its pass-through.
- `shell.rs`: a closing brace after `is_existing_image_file`.
- AgentContext.tsx: `transitionToSession(id, true)` → `{ force: true }` (upstream changed the second argument to an options object).
- Test literals and call sites: `origin_principal` in `acp_session_store.rs`, `delegate_admits_with_mcp` → `delegate_admits` (the fork has no MCP exception), `sop_admin_request` → `sop_admin_dispatch`, and the `memory_learning` example's embedding import.
- Fix beyond the merge: the authorized session delete in `session_sqlite.rs` now also deletes the session's tool context, as every other delete path does.
- New lints from #13191 on fork code: `#[allow]` → `cfg_attr(64-bit, expect(result_large_err))`, `#[expect(too_many_arguments)]` on `WebhookChannel::new`, one collapsible `if`.

**Validation:**
- `cargo +1.98.0 clippy --workspace --exclude zeroclaw-desktop --all-targets --features tools-compat -- -D warnings` is clean. On 1.97.1 the `result_large_err` expectations, upstream's included, report as unfulfilled.
- `cargo fmt --all --check` is clean. Dashboard `tsc --noEmit` is clean.
- Tests ran with an isolated `HOME`; see the PR for the results.

## Behavior deltas vs upstream

Re-check these after every upstream merge; they are easy to silently lose:

- **The personality file route is a wildcard.** A merge that restores
  `/api/personality/{filename}` makes nested workspace paths 404 while root files keep
  working. `file_route_carries_nested_paths_and_leaves_templates_static` uses the same
  `FILE_ROUTE` constant, so a merge that keeps the constant stays covered.
- **Local admin needs the current admin token.** A merge that restores
  `AdminReloadGate::Allow` for loopback reopens `/admin/*` to any same-host proxy or
  tunnel. `admin_reload_gate_loopback_requires_local_token` pins it.
- **A local admin can resume a `gw_` session over `/ws/chat`, and nothing else.** Upstream's
  `/ws/chat` knows paired tokens and dashboard sessions only. Ours also admits a loopback peer
  with this run's admin token, resume-only and without stamping, and its
  `[comfy-gen] finished:` turns always carry their alerted files. A merge that re-stamps
  `set_session_agent_alias` unconditionally, or drops a `local_admin` guard, lets the render
  notifier recreate deleted sessions; `a_local_admin_socket_never_creates_or_stamps_a_missing_session`
  and `the_admin_header_counts_only_from_loopback_with_this_runs_token` fail when it does.
- **The WS chat path persists by append, not by whole-transcript rewrite.**
  - `persist_turn` → `append_turn` + `retain_tool_context_turns` is the post-turn writer.
  - Upstream's #9713 rewrite (`replace_conversation_state_if_exists` / `rewrite_messages_on`) deletes all of a session's tool context. Using it per turn would wipe tool context on every reconnect.
  - The stored transcript is therefore not trimmed to the agent window.
  - Pinned by `websocket_connect_trims_a_restored_history_without_rewriting_the_store`.
- **Approvals stay parked in the TurnHub when the viewer leaves.** `detach_mid_turn` logs only; upstream denies them as "unreachable operator". When a signed-in session ends, `end_session_mid_turn` denies them as upstream does; the `ws::tests::*sign_out*` and `*slow_check*` tests pin it.
- **Session metadata carries both owners.** Upstream's `principal_id` and the fork's `origin_principal`, each with an idempotent migration. The resume guard and device scoping read `origin_principal`.
- **`ApprovalManager::for_new_turn` keeps the shell policy; `derive_for_risk_profile` drops it.** Git swapped these silently in the v0.8.6 merge. If channel turns lose the policy, an auto-approved shell call reaches the policy as approved with nothing to escalate against.
- **Cron hooks.** `agent::run` builds `HookRunner::from_config_for_agent(&config, alias)`, which is `from_root_config` plus the agent-scoped critic.

- **`allowed_tools` has no MCP exception.** A merge that brings back
  `|| name.contains("__")` in `ToolAccessPolicy::is_tool_allowed` or
  `DelegateTool::delegate_admits` re-opens every MCP tool to every allowlisted
  profile with no compile error. `risk_profile_allowlist_admits_only_the_mcp_tools_it_names`
  and the `scoped.rs` `risk_profile_allowed_tools_*` tests pin it.
- **HTTP MCP requests are not serialized, and a call's timeout starts at the
  transport.** A merge that restores `serial_gate` for `http` or a `timeout_at`
  around all of `send_request` brings back queue-time timeouts.
- **Cron agent runs use `MaxIterationBehavior::SummaryThenStop`** and stopped runs
  are not retried. Upstream's `GracefulSummary` default records a capped run as `ok`.
- **Loop-detector repeats are same tool plus same arguments** in all three
  detectors; upstream's no-progress and ping-pong detectors trip on per-item calls.
- **Stale rolling-trim temps are removed at init** (`remove_stale_trim_temps`).
  Since v0.9.1 upstream trims in quarter-window batches itself (#13201); the sweep of
  temps left by a process that died mid-trim is still fork-only.
- **`shell` declares images for `[shell_tool] attachment_commands` programs.**
  Upstream's shell output is text only (#10938). `shell_declares_images_only_for_listed_programs`
  pins both sides.

- **Gateway TTL sweep is `gw_`-scoped and hourly.** Upstream runs
  `cleanup_stale` once at startup and deletes stale rows of every family,
  including channel sessions. If a merge reintroduces the startup call,
  channel history gets bulk-deleted under `gateway.session_ttl_hours`.
- **`channels.session_ttl_hours` is live.** Upstream defines it with zero
  readers. Our orchestrator sweep reads it; a merge that drops the sweep makes
  it a dead knob again with no compile error.
- **WS refuses cross-agent resume without `adopt=true`.** Upstream re-stamps
  `agent_alias` unconditionally on every connect. A merge that restores the
  unconditional `set_session_agent_alias` silently reassigns threads between
  agents again.
- ~~**`/new` in the web UI no longer deletes.**~~ **Resolved upstream in
  v0.8.5.** Upstream implemented the same non-destructive `/new` (issue #7543),
  so this delta is retired and `slashCommands.ts` is back on upstream's
  `agent.cmd_help_new` key. `/new` still routes through the fork's
  `startNewThread` rather than upstream's `startNewSession`, because only the
  threads wrapper carries the ownership escape hatch. It deliberately emits no
  success notice: hydration for the freshly minted id lands immediately after
  the handler and would overwrite one (upstream's `localMessageMutationVersionRef`
  fence only discards mutations that land *after* the fetch starts).
- **TTL sweeps have safety rules.** Scoped sweeps skip `state = 'running'`
  rows, WS resume refreshes `last_activity`, and a `running` state write
  recreates a swept metadata row so no turn is silently dropped. A merge that
  reverts the SQLite `set_session_state`/sweep predicates reopens the
  delete-mid-turn race.
- **Session SSE frames are gated.** `source == "sessions"` lifecycle frames
  are withheld from `/api/events` when the stream is unauthenticated or when
  `gateway.scope_sessions_to_device` is on; channel keys embed room/sender
  identifiers, so this gate is a privacy boundary, not an optimization.
- **The session-id resolution policy lives in `zeroclaw-infra`.** Gateway
  REST, the sessions CLI, and the agent-facing session tools all resolve
  `verbatim -> gw_ -> rpc_ -> cc_` through one helper next to the `SessionBackend`
  trait. Do not reintroduce per-surface copies.
- **`/hooks/claude-code` gains authenticated ingestion.** Upstream's handler
  logs and returns ok; ours additionally ingests `cc_<session_id>` session
  rows when `claude_code.hook_secret` is configured and the caller presents
  it via `X-ZC-Hook-Secret` (plus a transcript backfill sibling endpoint).
  With no secret configured the unauthenticated log-only behavior is
  unchanged. A merge that restores upstream's handler silently drops
  ingestion with no compile error on the config knob.
- **Hook endpoints are auth-rate-limited and wipe-safe.** Secret guessing on
  both hook endpoints goes through the gateway auth limiter (mirroring
  `/webhook`), a transcript upload that parses to zero turns never clears the
  live rows (`replaced: false`), and SQLite transcript replacement is one
  transaction (`SessionBackend::replace_messages`). The `claude_code_runner`
  tool's own hook posting is legacy/best-effort: it cannot attach the secret
  header or `?agent=`, so runner-spawned sessions do not ingest (documented
  at the `hook_url` site in `claude_code_runner.rs`).
- **`SessionPicker` owns the agent's own conversations; `ThreadsPanel` owns the
  rest.** v0.8.5 shipped upstream's own multi-conversation UI (#9353, #9355),
  which duplicated the fork's `gw_` thread list — both were mounted in
  `AgentChat` at once. The duplicate list was removed from `ThreadsPanel`
  (-269 lines net), leaving it a read-only browser for the channel, `cc_` and
  `rpc_`/TUI families. This is not cosmetic: only `SessionPicker` tracks
  `reservedSessionIds`, so only it can refuse to put two sockets on one gateway
  session. Do not re-add switch/rename/delete here — route them through
  `SessionPicker`.

- **`startNewThread` returns `boolean`.** Upstream gates every conversation
  transition on `sessionPersistence === true`; without the return value that
  gate is a silent no-op, so `/new` reports `agent.sessions_unavailable`
  instead of appearing to work. `switchThread` was removed with the duplicate
  list.

- **A `max_tokens` stop is no longer silent.** Upstream parses `finish_reason`
  but only ever compares it to `"tool_calls"`, and the non-streaming `Choice`
  has no `finish_reason` field at all — so a reply cut off at the output-token
  ceiling ships as though it were complete, and a reply whose whole budget went
  to thinking ships as nothing. Ours logs a `WARN` and appends
  `TRUNCATION_NOTICE` on both paths. The notice is emitted as an ordinary
  `StreamEvent::TextDelta`, deliberately NOT a new enum variant (that enum has
  ~168 references across 15 files), so every channel renders it unchanged. It
  carries no square brackets and no filesystem path because the Discord
  dispatcher promotes `[IMAGE:...]`-shaped text and bare paths into media
  markers; a promoted warning would replace the reply with a delivery failure.
  A merge that restores upstream's `Choice` struct drops the non-streaming half
  with no compile error.

- **`cargo test` no longer wipes this node's Tailscale serve config.**
  `TailscaleTunnel::stop()` (`crates/zeroclaw-runtime/src/tunnel/tailscale.rs`)
  shells out to `tailscale <serve|funnel> reset`, which clears the *entire*
  serve config for the node rather than just the tunnel's own port, and
  `tunnel::tailscale::tests::stop_without_started_process_is_ok` calls `stop()`
  unconditionally against the real binary. On 2026-09-05 15:12:41, a
  `cargo test --locked --workspace` during the v0.8.5 merge therefore deleted
  the `https://ubuntu-ai-amd.taile483f.ts.net → 127.0.0.1:11437` mapping that
  `claude-remote` depends on; it went unnoticed until 2026-09-11 and was
  reproduced on that date by running the single test. The fix is local and
  outside the source tree: `.cargo/config.toml` sets
  `[target.x86_64-unknown-linux-gnu] runner` to
  `~/.local/libexec/cargo-tailscale-guard/runner`, which prepends a passthrough
  `tailscale` stub to `PATH` for every test/bench/run binary — all subcommands
  reach `/usr/bin/tailscale` except `serve reset` and `funnel reset`, which
  no-op with a message on stderr. A merge that overwrites `.cargo/config.toml`
  drops the guard with no compile error and no test failure; the symptom is
  `tailscale serve status` reporting `No serve config` after a test run.

- **Bracketed prose streams.** Upstream's `StreamTextGuard` holds any reply
  from its first `[` or `{` to the end of the turn unless the held text parses
  as JSON, so avatar tags (`[ACT ...]`, `[DELAY 1]`) turned a streamed reply into
  one chunk. A merge that takes upstream's `stream_guard.rs` drops the release
  and its tests together, with no compile error; the symptom is a `default`
  agent reply arriving on `/ws/chat` as a single `chunk`.

- **Steering is never dropped at a turn's end.** Upstream accepts a mid-turn
  `message` into a channel the agent reads only between rounds, then drops the
  channel with the turn. A message accepted after the agent's last check, or left
  unread at `max_tool_iterations` or on cancel, is gone without an error frame.
  Ours runs what a `done` or `error` turn left unread as the next turn (joined in
  arrival order), and answers what an aborted turn left unread with
  `STEERING_CLOSED` plus the message in `content`. A merge that restores a bare
  `hub.finish` in the `done`/`error` arms, or a raw `steering_tx.try_send` in the
  forward loop, reopens the loss with no compile error.
  `a_steer_accepted_after_the_last_round_runs_as_the_next_turn` and
  `a_steer_an_aborted_turn_never_read_is_refused_with_its_content` in `ws.rs`
  fail when it does.

- **A new socket's agent gets its tool context back.** Upstream stores only chat
  text, so every reconnect seeds an agent that has forgotten what its tools
  returned. Ours stores tool calls and results in `session_tool_context` and seeds
  them through `load_conversation`. A merge that restores upstream's
  `persist_conversation_messages` loop over `append`, or seeds with
  `seed_history_with_event(&backend.load(..))`, drops it with no compile error;
  `a_reconnecting_socket_is_seeded_with_the_previous_turns_tool_calls_and_results`
  fails when it does. Any new SQLite path that deletes a session's rows must also
  delete its tool context. Upstream's `/api/sessions/{id}/messages` has no
  `tool_context` parameter; a merge that takes upstream's handler drops it and
  `transcript_readers_see_tool_context_and_final_thinking_in_order` still passes,
  so check the handler by hand.

- **A socket's agent reloads turns it did not run.** Upstream seeds a socket's
  agent once at connect, so a turn it watched or another socket ran never
  reaches its later prompts. Ours reloads from the session store before a turn
  whenever the hub's finished-turn count moved. A merge that drops
  `resync_history`, or moves the hub lookup after the connect-time load, reopens
  the gap with no compile error; `a_socket_that_resumed_mid_turn_answers_with_that_turn_in_its_history`
  fails when it does.

- **`{session_hash}` in `extra_headers` is resolved per call.** Upstream sends
  header values verbatim, so `zc-director-{session_hash}` would reach LiteLLM as
  that literal string and every conversation would share one session id (one
  backend, one prompt cache). A merge that takes upstream's `http_client()` /
  `streaming_http_client()` header loop over `&self.extra_headers`, or restores
  `let provider = self.clone();` in the streaming entry points (the spawned task
  then runs outside `TOOL_LOOP_SESSION_KEY` and drops the header), loses it with
  no compile error; `session_headers_isolate_conversations_and_survive_streaming_tasks`
  fails when it does.
