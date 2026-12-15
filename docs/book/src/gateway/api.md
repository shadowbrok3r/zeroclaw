# Gateway HTTP API

The gateway exposes a REST surface alongside the local CLI. Anything that can
be set with `zeroclaw config get/set/list/init/migrate` is also reachable via
HTTP, so the dashboard, third-party tooling, and the CLI all drive the same
underlying `Config` mutation core.

This page is a high-level overview. Field-level definitions, request and response shapes, and "Try it out" forms for the currently documented OpenAPI subset live at `/api/docs` on a running gateway. Those schemas come from runtime types, but the route inventory is assembled separately and does not yet cover every route registered by the gateway. The router in `crates/zeroclaw-gateway/src/lib.rs` remains the authority for the full live surface.

> Tracked under issue #6175.

## Authentication

The configuration value reads and mutations described on this page are gated
by the existing pairing and bearer authentication. Shape discovery through `/api/docs`,
`/api/openapi.json`, and config `OPTIONS` is public. A first-run pairing code is
printed when the daemon starts; subsequent authenticated calls send the derived
bearer token in the `Authorization` header. The Scalar explorer at `/api/docs`
exposes an "Authentication" panel where you paste the token before issuing
authenticated calls.

Local-bound by default. Over-the-network access requires TLS termination at
the gateway or in front of it; the per-property and PATCH endpoints are not
safe to expose unauthenticated regardless of TLS posture.

## Generic webhook request timeout

`POST /webhook` without SSE streaming waits for the agent's final JSON answer.
It uses `gateway.long_running_request_timeout_secs` (default 600 seconds), the
same request budget as manual cron runs and A2A tasks. Ordinary gateway routes
use `gateway.request_timeout_secs` (default 30 seconds).

The longer deadline covers the entire `/webhook` request until response creation,
including body extraction and the SOP-first and SSE branches. It does not set a
total lifetime for the SSE response body or change cancellation on disconnect.
Separate channel, plugin and `/sop/*` webhook admission routes retain their own
timeout behavior. Authentication, rate limits, body limits and idempotency are
unchanged.

Previously, `/webhook` used the ordinary request timeout. Existing deployments
that relied on that deadline must set the long-running timeout accordingly;
that setting also affects manual cron and A2A task routes. Timeout middleware is
configured when the gateway starts, so apply timeout changes through daemon
reload or standalone gateway restart.

Longer deadlines allow connections, including incomplete request bodies, to
remain open longer. Client and reverse-proxy timeouts are independent and may
expire first. A timeout does not prove that external tool effects were rolled
back, and an idempotency reservation does not retrieve a completed answer.

The duplicate-marker lifetime is independently controlled by
`gateway.idempotency_ttl_secs` (default 300 seconds). It is not extended while
an agent turn is active. Consequently, the default 600-second request budget
can outlast its duplicate marker: retrying the same key after expiry can start
another turn while the original is still running. Choose a marker lifetime
covering the expected request and retry window, and avoid automatic retries
of actions with uncertain outcomes. Markers are also bounded and held in
memory, so this configuration does not guarantee exactly-once processing or
survival across restarts. Rate limits do not cap concurrent turns.

## Channel-plugin webhook ingress

Builds with WASM plugin support expose `GET` and `POST /plugin/{path}` when a running,
explicitly configured channel plugin claims that path. This is a raw transport
boundary: the gateway preserves the HTTP method, raw query, body bytes, and
lowercase UTF-8 headers in a typed request to the component's `parse-webhook`
export. The component verifies its platform request with its scoped secret and
returns either normalized messages or an explicit challenge reply. The request
never runs an agent turn inline; replies never enter the agent queue.

A claimed path must be 1–64 ASCII letters, digits,
hyphens, or underscores. Duplicate or invalid claimants are rejected before the
daemon atomically publishes its runtime route map.

| Status | Public body | Meaning |
|---|---|---|
| `200` | empty or challenge text | The verified request delivered authorized messages, ignored duplicates/denied senders, or returned a response-only challenge of at most 4096 UTF-8 bytes. |
| `400` | `invalid webhook` | The guest authenticated the request but rejected its payload shape. |
| `401` | `unauthorized webhook` | Guest platform-authenticity verification failed. |
| `404` | `webhook not found` | No live plugin channel owns the path. |
| `405` | empty, `Allow: GET, POST` header | `HEAD` or another unsupported method; the component is not invoked. |
| `429` | rate-limit JSON or `webhook queue full` | The canonical per-client webhook limit or the route's bounded queue rejected admission. |
| `502` | `invalid webhook response` | A component response exceeded the 4096-byte limit. |
| `503` | `webhook unavailable` | The component, host service, or downstream channel receiver is unavailable. |
| `504` | `webhook processing timed out` | The ten-second request lifetime cancelled parsing or delivery. |

The gateway never returns guest, Wasmtime, secret, config, or downstream error
detail on this unauthenticated surface. Those details are bounded and logged
with plugin attribution. The standard 64 KiB gateway body ceiling applies.
After guest authentication, the host applies the live peer group for
`plugin.<alias>` before idempotency reservation and delivery. Stable message IDs
use route-namespaced, ownership-safe reservations: an in-flight duplicate waits
for commit or rollback instead of being acknowledged prematurely.

## Machine memory namespaces

The memory REST endpoints reserve `machine_<id>` aliases for isolated machine
memory, where `<id>` is exactly 64 lowercase hexadecimal digits. A caller such
as MasterTech derives that ID from the exact machine connection string using
SHA-256 and sends the alias in the existing `agent` field on reads, writes,
and deletes. Successful responses echo `machine_namespace`. Older gateways
reject these aliases as unknown agents before storage; clients must not fall
back to a shared alias.

These aliases use the existing private principal plane under the configured
SQLite `diagnostician` agent and the fixed `mastertech-machine-v1` namespace.
The backend enforces the principal, agent, namespace, and tenant in every
read, list, count, overwrite, and delete. Shared memories are excluded, and
identical visible keys on two machines remain independent. The memory factory
resolves the current configuration and scan/audit policy for each request.
Unsupported backends, missing configuration, and backend errors fail closed.
Existing configured agent aliases and general technician memories are unchanged.

The bearer token still grants installation administration; a namespace is a
storage boundary and does not attest device possession. The caller must bind
its chosen namespace to its authenticated session. Legacy shared machine
memories are not automatically imported into any private namespace.

Machine writes limit keys to 256 bytes, content to 32 KiB, categories to 64
bytes, and entries to 1,024 per namespace. Writes are serialized through the
count check and storage operation; updating an existing key remains possible
at the entry limit. An oversized field returns `413`; a new key at the entry
limit returns `429`. Machine recall queries are limited to 4,096 bytes.

## Discovering the surface

Two endpoints answer the question "what can I do here?":

- `OPTIONS /api/config` returns the JSON Schema for the whole-config type.
  Static per build; clients should cache against the `ETag` header. Its current
  `Allow` header still lists legacy `PUT`, which the router does not register.
- `OPTIONS /api/config/prop?path=<dotted>` returns the schema fragment for a
  specific path with `Allow: GET, PUT, DELETE, OPTIONS`. Returns 404 if the
  path doesn't exist in the schema.

`OPTIONS` returns capabilities. `GET /api/config/prop` and `GET /api/config/list` return the user's current values. Forms in the dashboard issue `OPTIONS` once at load time to learn types and constraints, then `GET` to populate fields, then `PUT`/`PATCH` to write. A compatibility `GET /api/config` also returns a whole-config snapshot with secrets masked so older bundled dashboard pages do not fail against newer gateways. New clients should prefer the per-property surface because it carries field metadata and explicit secret handling.

CORS preflight requests (those carrying `Access-Control-Request-Method`) get
the standard preflight response and short-circuit before the schema body is
returned.

`GET /api/plugins` returns the authenticated, read-only package catalog used by
the dashboard. It materializes one row per package name from host-admitted
installed manifests and the already-cached registry, using the same unpinned
registry selection rule as `plugin install`. Installed and registry records
remain separate so clients can show both versions without guessing that an
upgrade exists. The endpoint performs no registry fetch and no mutation.

The route exists in every gateway build. When WASM plugin support is absent it
returns `wasm_plugins_available: false` and an empty package source rather than
a 404. `[plugins].enabled` is reported as configuration intent, not runtime
health. Stable `issues` codes distinguish source failures from a valid empty
catalog while detailed diagnostics remain in gateway logs. Registry download
URLs and the cached registry URL are never returned; an available record only
exposes inert `name@version` install identity.

Catalog discovery runs on a blocking worker because host admission reads and
verifies installed WASM payloads. Only one scan runs at a time; a concurrent
request receives `503 Service Unavailable` and may retry. The endpoint does not
cache admitted package state between requests.

## Per-property CRUD

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/config` | Compatibility whole-config snapshot with secrets masked; new clients should prefer the per-property surface. |
| `PATCH` | `/api/config` | Apply a JSON Patch (RFC 6902) document atomically. |
| `OPTIONS` | `/api/config` | Whole-config JSON Schema (capabilities, not values). |
| `GET` | `/api/config/prop?path=...` | Read one field. Secrets return `{path, populated}` only. |
| `PUT` | `/api/config/prop` | Write one field. Body: `{path, value, comment?}`. Secrets respond with `{path, populated: true}` only. |
| `DELETE` | `/api/config/prop?path=...` | Reset one field to its default. Secrets respond with `{path, populated: false}`. |
| `OPTIONS` | `/api/config/prop?path=...` | Per-field schema fragment. |
| `GET` | `/api/config/list?prefix=...` | Enumerate every reachable path with type and category. Secret entries carry `{path, populated, is_secret: true}` and no value. |
| `POST` | `/api/config/init?section=...` | Instantiate `None` nested sections with defaults. Dynamic-map aliases are not created here; use `POST /api/config/map-key`. |
| `POST` | `/api/config/migrate` | Apply on-disk schema migration in place. Mirrors `zeroclaw config migrate`. |

## Atomic batch writes: JSON Patch

`PATCH /api/config` accepts a JSON Patch document (RFC 6902). The supported
config operations are `add`, `replace`, `remove`, and `test`. ZeroClaw also
accepts a `comment` extension for config annotations. Config operations run
against an in-memory copy; once every operation has applied,
`Config::validate()` runs once on the result. If validation passes, the new
state is persisted and swapped in. If any operation or final validation fails,
on-disk and in-memory state are unchanged. Comment annotations are applied
after the save on a non-fatal, best-effort basis.

`move` and `copy` return `400 op_not_supported` because safe reference-graph
rewriting is not part of this surface. `test` against a `#[secret]` path is
rejected with `secret_test_forbidden`: a differential outcome would be the
only signal a client could read, and that would leak the value.

Path syntax: JSON Pointer (`/agents/researcher/model_provider`) or the
dotted form (`agents.researcher.model_provider`). Both are accepted; the
server normalises.

The CLI counterpart is `zeroclaw config patch <file-or-stdin>`, which applies
the same op set against the local Config and returns the same structured
response shape (`--json` for scripts).

## Secrets: write-only over HTTP

Per-property reads never expose secret fields (those marked `#[secret]` or
`#[derived_from_secret]` in the schema). Their responses carry
`{populated: bool}` only, with no value, length, masked stand-in, or hash. The
compatibility `GET /api/config` instead serializes the whole config after
applying `MaskSecrets`, so secret fields can appear there only as masked
placeholders. Neither config read surface returns the underlying secret value.

`PUT` and `PATCH` write the new secret value and respond with
`{populated: true}`; `DELETE` clears it and responds with
`{populated: false}`. There is no HTTP path to retrieve a secret by any means.

## Stable error codes

Errors return JSON with a stable `code` field plus a human-readable `message`.
Frontends and scripts match against the code; UI matches against the path.

| Code | Status | Meaning |
|---|---|---|
| `path_not_found` | 404 | The requested property does not exist in the schema. |
| `validation_failed` | 400 | The whole-config validator rejected the proposed state. |
| `dangling_reference` | 400 | A configured alias reference (e.g. `agents.<x>.model_provider`) names a missing target (e.g. `providers.models.<type>.<alias>`). |
| `value_type_mismatch` | 400 | The submitted JSON value cannot coerce into the target type. |
| `op_not_supported` | 400 | JSON Patch op is `move` / `copy` / unknown. |
| `secret_test_forbidden` | 400 | JSON Patch `test` op targeted a secret path. |
| `config_changed_externally` | 409 | The on-disk config drifted from the in-memory copy. (See drift detection.) |
| `reload_failed` | 500 | The save succeeded but daemon reload could not pick up the new state; on-disk reverted. |
| `internal_error` | 500 | Unclassified server-side failure. |

## Live exploration

Once a gateway is running, browse to `http://<gateway-host>:<port>/api/docs` for the Scalar API explorer. The raw specification is available at `/api/openapi.json` for other compatible viewers.

The explorer's authentication panel binds to the `bearerAuth` scheme declared
in the spec, paste your pairing-derived bearer token there before issuing
live calls. The CLI shortcut for the URL is `zeroclaw config docs`.

If the Scalar bundle can't load from the CDN (offline / air-gapped install),
the page degrades gracefully and points you at the raw spec at
`/api/openapi.json` so you can use any compatible viewer
(Insomnia, Postman, Swagger UI, etc.).

## Scoped web tools

With `[gateway] web_tools_enabled = true`, paired clients can reuse an enabled agent's
existing web tools through `GET /api/agents/{agent}/web-tools` and
`POST /api/agents/{agent}/web-tools/{tool}`. The POST body is the tool's argument object.
Only `web_search_tool` and `web_fetch` are supported. The catalog returns their ordinary
tool schemas so clients can advertise them without hosted search or namespace support.

The bridge is disabled by default and requires pairing even when other gateway routes
allow anonymous requests. Every call resolves current agent policy; disabled, excluded,
read-only, and prompt-required tools cannot execute. Existing provider configuration,
fetch restrictions, hooks, execution telemetry and action limits apply. The bridge
never exposes general tool execution or provider credentials.

Replies contain `success`, `output`, `error`, `agent`, `tool`, and `truncated`.
Check `success` as well as the HTTP status. Output is limited to 32,000 characters;
truncated content includes a notice. Disable `web_tools_enabled` to revoke bridge access.

## One-shot completion

`POST /api/complete` makes a single model call through a `[[model_routes]]`
hint. It runs no agent loop or tools, opens no session, and skips the memory
autosave that `/webhook` performs. It suits callers that need a quick answer
from the local pools, such as command autocomplete. It requires the
pairing-derived bearer token.

```json
{ "hint": "quick", "system": "optional system prompt", "prompt": "...", "temperature": 0.2 }
```

`hint` defaults to `quick`. Only a hint with a configured `[[model_routes]]`
entry resolves, so a token holder cannot name an arbitrary provider. Up to
64 KiB of system and prompt text is accepted, and `temperature` must be
between 0.0 and 2.0. The reply is `{ "response": "...", "model": "...", "hint": "..." }`.
An unknown hint or a malformed body returns 400, and a provider failure
returns 502 with a sanitized error.

## Session endpoints

The gateway exposes the unified session store (see
[Session lifecycle](../architecture/session-lifecycle.md)) over REST. All
endpoints require the pairing-derived bearer token.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/sessions` | List sessions with metadata (name, agent, channel, timestamps, message count). Rows attributable to no agent or channel are skipped. |
| `GET` | `/api/sessions/{id}/messages` | Read the persisted transcript. |
| `POST` | `/api/sessions/{id}/messages` | Send a message into the session and run a turn. |
| `PUT` | `/api/sessions/{id}` | Rename the session. |
| `DELETE` | `/api/sessions/{id}` | Delete the session's message rows and metadata. |
| `GET` | `/api/sessions/{id}/state` | Per-turn state: `idle`, `running`, or `error`. |
| `POST` | `/api/sessions/{id}/abort` | Abort the session's running turn. |
| `GET` | `/api/sessions/running` | List sessions currently mid-turn. |

`{id}` resolution is uniform across all verbs: the id is tried verbatim as a
store key first, then as `gw_<id>`, then as `rpc_<id>`, then as `cc_<id>`.
Channel-composite and
RPC sessions therefore get the same verb set as gateway WebSocket sessions.

Session mutations also emit lifecycle frames on `/api/events` with
`source: "sessions"` and `type` of `session_created`, `session_update`, or
`session_closed`; the field contract is documented in
[Session lifecycle](../architecture/session-lifecycle.md#session-lifecycle-sse-events).

### Claude Code hook endpoints

Two endpoints ingest remote Claude Code sessions into the `cc_` key family.
They do not use bearer auth: they are gated by the shared secret configured
as `claude_code.hook_secret`, presented via the `X-ZC-Hook-Secret` header.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/hooks/claude-code?agent=<alias>` | Ingest one hook event (native Claude Code hook JSON or the legacy `ClaudeCodeHookEvent` shape) into `cc_<session_id>`. With no `hook_secret` configured the endpoint is log-only and unauthenticated (unchanged historical behavior). With a secret configured, a correct header ingests; a missing or wrong header answers 401. |
| `POST` | `/hooks/claude-code/transcript?session=<sid>&agent=<alias>` | Replace the session's live rows with a parsed Claude Code transcript JSONL tail (8 MiB body cap, 413 above it). Same header auth; answers 404 when no `hook_secret` is configured, 401 on a missing or wrong header. Metadata (name, agent alias) survives the replacement. |

Both endpoints validate `session`/`session_id` against `[A-Za-z0-9_-]{1,64}`
and require `?agent=` to name a configured agent; violations answer 400. See
[Claude Code sessions](../architecture/session-lifecycle.md#claude-code-sessions)
for the event mapping and contract rules.

## Chat WebSocket: questions and messages

A client of `/ws/chat` can let the agent ask it questions and send it messages.
It opts in with the `ask_user` capability in the `connect` frame, which must be
the first frame on the socket:

```json
{ "type": "connect", "capabilities": ["ask_user"] }
```

With the capability, `ask_user` (with choices or free-form) and
`escalate_to_human` (with or without `wait_for_response`) work on the
conversation. Without it, the socket behaves as if these frames did not exist:
the tools fail there, and an `ask_response` frame is answered with
`UNKNOWN_MESSAGE_TYPE`. The `poll` tool is not supported on this socket either
way.

The gateway sends a question as `ask_request`. An empty `choices` list means a
free-form question. `timeout_secs` is how long the tool waits.

```json
{ "type": "ask_request", "request_id": "<uuid>", "question": "Deploy now?", "choices": ["Yes", "No"], "timeout_secs": 300 }
```

The client replies with either an answer or a dismissal:

```json
{ "type": "ask_response", "request_id": "<uuid>", "answer": "Yes" }
{ "type": "ask_response", "request_id": "<uuid>", "dismissed": true }
```

A response carries exactly one of `answer` or `dismissed: true`. An `answer`
must be a non-empty string, and for a question with choices it must equal one of
them. An invalid response gets an `error` frame with the code
`INVALID_ASK_RESPONSE` and the question stays pending. A response for an unknown
or expired `request_id` is ignored.

A message that needs no reply, such as an escalation sent without waiting,
arrives as `channel_message`:

```json
{ "type": "channel_message", "content": "..." }
```

`ask_request` and `channel_message` can arrive before the `tool_call` or `chunk`
frames that precede them in the turn. A question does not survive a reconnect:
closing the socket, or aborting the turn, fails the waiting tool at once.

A dashboard sign-in session that is not an administrator session chats through
the daemon core instead. The capability has no effect on that path.

## Event stream contract

`GET /api/events` is a raw Server-Sent Events stream of observable runtime
events. It is not a deduplicated one-row-per-turn lifecycle timeline.

Gateway handlers, webhook handling, cron/heartbeat work, and agent-loop
observers can all publish lifecycle-shaped events into the same broadcast path.
Clients should treat the stream as an append-only observation log. If a
dashboard wants a compact turn timeline, it should group or deduplicate by the
identifiers present on the event payload rather than assuming each
`agent_start`, `llm_request`, or `agent_end` frame appears only once.

`GET /api/events/history` replays the retained recent events from the same
buffer, oldest first. It is a reconnect window for subscribers, not a separate
canonical lifecycle store.

## Session images

`GET /api/sessions/{id}/media?path=<URL-encoded-absolute-path>` serves PNG, JPEG,
WebP or GIF bytes referenced by an `[IMAGE:...]` marker in that session's persisted
assistant or tool output. It requires a paired bearer token even when dashboard
pairing requirements are disabled, and follows the same device visibility rule as
session history. User-authored markers grant no file access. Symlinks, non-regular
files, traversal paths, unsupported payloads and images above 24 MiB are refused.
Responses use `Cache-Control: private, no-store` and `X-Content-Type-Options: nosniff`.

The phone can use this endpoint through the gateway's public HTTPS origin. Files
must exist on the gateway machine; the endpoint does not proxy arbitrary URLs or
fetch files from other hosts.
