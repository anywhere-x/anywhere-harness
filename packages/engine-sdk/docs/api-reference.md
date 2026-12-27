# API reference

All methods live on `AnywhereClient`; constructor arguments are
`{ baseUrl, auth, fetch?, timeoutMs? }`. `auth` is the auth injector: the product surface uses
`jwtAuth(privateKeyPem, productId, { productAuthVersion, productKeyVersion, ttlS? })`,
signing a fresh product RS256 JWT per request (CF-16, maximum 300 seconds), with `aud: "anywhere-engine"`.
Obtain current versions through an explicit `probeProductIdentity` connection validation;
`product_revision` is a record CAS revision returned by identity, required as `expectedProductRevision` when preparing rotation.
It is not a JWT, source-principal or device identity field.
Never guess versions or refresh/replay a business request after 401. `bearerAuth(token)` injects a caller-provided
valid JWT unchanged; `noAuth()` is appropriate for anonymous endpoints. `authorizationContextId` is an explicit
constructor option required for direct engine Device operations and is copied into their request bodies.
For setup steps see the
[integration guide](./integration.md).

**Paths contain only resource and action names (SK-12)**: session ids, agent ids, process ids,
device definitions and paging cursors all go in the request body; everything is POST except
`GET /healthz` and `GET /v1/transport-key` (read endpoints are POST too). Method signatures still
take ids as positional arguments the way they always have; the SDK puts them in the body.

## Request configuration types and validation

Use a complete `config` or a recursive `config_patch` in `submitSessionInput`. Message and
compaction inputs can omit both fields to reuse the effective configuration. The engine validates
references and effective permissions when it reads the input. Seal credentials in transport
`$enc` envelopes before submission. [Execution configuration](../contracts/request-config.schema.json)

## Permission config and echo

The permission preset reference lets a product reuse a common config; the permission display name
lets a product recognise a mode it assembled itself. Both fields are part of the config contract
and must not be dropped from the request, the stored state or the echo just because they do not
take part in the decision directly. The authority is
[PM-25, PM-26, PM-28](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/03-tools/permissions.md).

| Location | Field | Semantics |
|---|---|---|
| `config.permission`, `config.subagents[].permission` | `preset` | Look up a preset the engine defines and expand it fully, merging it with explicit config; the reference is kept in the echo |
| Same | `name` | Optional product permission display name; passed through and echoed verbatim; no table lookup, no part in permission computation, rule matching or AI review |

```json
{
  "preset": "readonly",
  "name": "Code review mode"
}
```

The snippet above is a subagent `permission` fragment and is still validated against the original
parent permission ceiling; the parent's `presence`, `attitude` and `reviewer` are not changed by a
subagent preset. The preset is expanded fully and merged with explicit config first, and only then
checked for narrowing against parent permissions; if the expanded result exceeds the parent limit,
the error names the specific field that widened it. Never reject just because `preset` is present,
and never guess permissions from a name such as `readonly`. An echo must not rewrite the source
reference from the effective permissions.
Merging follows the original contract: switches, paths and the like are overridden by the
corresponding explicit value; `rules` are appended while the preset's `ask` and `deny` are kept, not
replaced wholesale.

A product-assembled mode uses `name + concrete permissions` and does not set an unknown `preset`.
When root permissions have no preset, still supply the concrete config in full:

```json
{
  "name": "Product workspace mode",
  "presence": "attended",
  "attitude": "cautious",
  "paths": { "write": { "allow": ["{workspace}", "{tmp}"] } },
  "description": "Working directory and temp directory permissions declared by the product"
}
```

`name` itself imposes no permission restriction; a subagent with no extra restriction inherits the
parent's. When `preset` is set it must be found in the engine's table, and an unknown reference
returns `INVALID_CONFIG` -- an unknown reference cannot be treated as a display name or silently
ignored. There is no custom preset registration endpoint today; the SDK only passes config
through, it neither keeps a copy of the preset default table nor expands just some of the paths on
the engine's behalf.

After reading back the permission config, an agent snapshot or a refresh, a product should keep the
`preset` and `name` it declared; a display name does not change effective permissions even when it
matches a preset name. For which fields belong to main agent global permissions versus subagent
restrictions, see the [integration guide](./integration.md#permission-preset-references-permission-display-names-and-subagents).

## Sessions and messages

| Method | Route | Notes |
|---|---|---|
| `createSessionNext(req)` | `POST /sessions/create` | Create an idle session with optional portable background and metadata. Supply a stable `request_id`. An exact retry returns the original `created` receipt. Changed content returns `REQUEST_CONFLICT`. |
| `submitSessionInput(req)` | `POST /sessions/inputs/submit` | Returns `accepted` and the request ID after durable admission. Message text and images go in `input`. Compaction uses `input.kind = "compact"` |
| `withdrawSessionInput(req)` | `POST /sessions/inputs/withdraw` | Withdraw a queued input by its original `input_request_id` and `session_id`. The receipt confirms `withdrawn` and echoes `input_request_id`. An input that has been read in, was already withdrawn, or never arrived yields `EngineError(INPUT_NOT_FOUND)`. |
| `stopSessionRun({ session_id, run_id })` | `POST /sessions/stop` | Stop the observed main-agent Run. The receipt echoes its ID and returns `accepted` or `not_active`. |
| `forkSessionFromCheckpoint(req)` | `POST /sessions/fork` | Fork from a published checkpoint. Retrying the original request returns the same destination session. |
| `rewindSessionFromCheckpoint(req)` | `POST /sessions/rewind` | Rewind an idle session to a published checkpoint. An exact retry returns the same `rewound` receipt. |
| `archiveSessionNext(req)` | `POST /sessions/archive` | Archive the session using the deployment retention period. Supply a stable `request_id`. Optional `close_active` atomically stops active work before archiving. Refusal supplies structured `ARCHIVE_BLOCKED` details. |
| `restoreSession(req)` | `POST /sessions/restore` | Restore the archived session. Retrying with the original request ID returns its `restored` receipt. |
| `deleteSession(req)` | `POST /sessions/delete` | Permanently delete an owned archived session when deployment policy permits. The receipt echoes `session_id` and `request_id` with status `deleted`. Subsequent writes return `SESSION_NOT_FOUND`. |
| `respondToSessionBlock(req)` | `POST /sessions/blocks/respond` | Answer an open approval or tool wait by session and block ID. For main-agent blocks, optionally supply `config` or `config_patch`. The update is queued atomically with the answer and takes effect at the next step boundary. The committed receipt contains `recorded` and the block ID. Closed or missing blocks return `BLOCK_NOT_FOUND`. |
| `abandonProcesses(sid, req)` | `POST /v1/sessions/processes/abandon` | Abandon background processes (removes the registry rows only, does not stop the device processes) |

## Background process timing

`processes(sessionId).records` includes optional nullable `started_at`, `finished_at` and `duration_ms`.
The first two are device-declared spawn/exit times in epoch seconds; `duration_ms` is measured with the device's
monotonic clock. Use the reported duration directly, even when wall-clock subtraction differs. `registered_at`
is registration time and can support a registration elapsed display; prefer `started_at` for actual execution.
Missing historical timing is returned as `null` and should display as “not recorded”. Never use tool completion,
inbox consumption, restart time or log timestamps as a process exit time.

A durable completion timing record requires all three valid fields committed together in the settlement origin.
The same origin survives unread inbox state, consumption and engine restart. While the original device Runtime
is alive, the engine can query process timing again after restart. If that Runtime crashes before settlement is
committed, no durable completion timing is guaranteed: `lost` or `unknown` must retain unknown exit/duration values.
The SDK does not infer these values from process state or response arrival.

## Initial background context

Read `context().background_messages` and pass that array directly to `createSessionNext`:

```ts
const source = await client.context(sourceSessionId, sourceAgentId);
const created = await client.createSessionNext({
  request_id: "create-with-background",
  background_messages: source.background_messages,
});
await client.submitSessionInput({
  session_id: created.session_id,
  input: { kind: "message", text: "Continue from this background" },
  config,
});
```

The background is saved only on the new agent's single `session.created` row and expanded as ordered context entries.
Creation does not copy source journal rows, create historical timeline cards, run tools, read the inbox or start a run.
Submit the first task and its execution configuration through `submitSessionInput`.
This differs from `forkSession`, which copies a committed journal prefix and writes a fork marker.

The exported array comes from the same active snapshot as `rev`, including summary text, user/assistant content,
complete tool-call/result batches and factual reminders. It omits system prompts, structured environment notices,
private provider continuation and assistant thinking; source summary coordinates are cleared. Export preserves incomplete
tool batches as currently committed; the product decides whether to wait, close or trim them. Creation rejects incomplete
or invalid pairing rather than dropping messages or inventing results.
One deterministic background boundary ends a nonempty export. No config is required to export already-present background.
Attachments and archived tool output remain references: files and device permissions are not copied.

Omitted, `null` and `[]` backgrounds mean no background. A repeated creation request must target the same agent with
an equivalent normalized background; changed background yields `REQUEST_CONFLICT`. Invalid message fields, system-role
messages or incomplete tool pairs yield `INVALID_ARGUMENT` without creating a partial session. The normal request size
limit applies; the array is never silently truncated. SDK non-JSON values are rejected with `TypeError` before sending.

## Session metadata

`createSessionNext` accepts product-defined session `metadata`, independently of each message's metadata:

```ts
const session = await client.createSessionNext({
  request_id: crypto.randomUUID(),
  metadata: { source: "feishu", business: { thread_id: "thread-123" } },
});
const opening = await client.readSessionTimeline(session.session_id);
console.log(opening.snapshot.metadata);
```

The object is stored on `session.created`, projected into `view_agent.metadata`, and echoed in
batched status and session observation snapshots. Omitted or `null` means undeclared, and `{}`
is preserved. Values must be standard JSON. The SDK rejects lossy inputs before HTTP. The engine
rejects invalid metadata without creating a partial session. Creation retries compare the target, background
and metadata, with object key order ignored and JSON boolean/number types kept distinct.

Session metadata is immutable creation data: message metadata does not overwrite it, it never enters model
context or background messages, and it does not control execution, permission or identity. Rebuild, archive
restore and conversation rewind, including rewind to zero, preserve it. A fork retains it with the copied
creation prefix; initializing another session with background messages alone does not inherit session metadata.
Subagents do not implicitly inherit the main agent's metadata. There is no metadata update endpoint.

## Message metadata

`submitSessionInput` accepts optional `input.metadata` for message inputs. The product defines the JSON object's keys and meaning (IB-12).

```ts
await client.submitSessionInput({
  session_id: sessionId,
  input: {
    kind: "message",
    text: "Check the build",
    metadata: { from: "feishu", channel_id: "group-123", extra: { retry: false } },
  },
});
```

The engine preserves metadata on the queued input and the committed input card. Metadata stays
outside the model context. A repeated request ID preserves the original metadata while the input
is queued. The SDK rejects invalid metadata with `TypeError` before issuing a request. Direct
requests with invalid metadata receive `INVALID_ARGUMENT`.

## Views

| Method | Route | Notes |
|---|---|---|
| `readHookDiagnostics(sid, aid)` | `POST /sessions/hooks/diagnostics/read` | Read synchronous Hook diagnostics for one agent in single mode. |
| `context(sid, aid)` | `POST /v1/sessions/context` | Model context (for debugging) |
| `readSessionTimeline(sid, options?)` | `POST /sessions/timeline/read` | Read the first screen, an older page using `before`, or a complete Run using `run_id`. A history change returns `reset.reason: "history_changed"`. Read a fresh first screen for that agent before continuing. Run cards expose the checkpoint IDs for rewind and fork. |
| `subscribeSessionUpdates(sid, options?)` | `POST /sessions/updates/subscribe` | Read the first screen and follow updates, with bounded reconnects and a fresh opening after reset. |
| `streamSessionUpdates(sid, cursor, options?)` | `POST /sessions/updates/subscribe` | Open one connection from an applied observation cursor. Acknowledge frames after applying or forwarding them. |

Pass the same `agent_id` to reads and subscriptions to select a child agent. Omitting it selects the main agent. Keep pagination and observation cursors scoped to their target agent. [Recovery policy](./reliability.md#3-session-sse-apply-updates-before-advancing-the-cursor)

## Devices (DO-01: the engine does not manage devices)

The product maintains its device catalogue and stable device IDs. Use the Device SDK to access Local IPC and HTTPS from the product host. Use `AnywhereClient` to access the device from the selected engine, including reverse WS devices connected to that engine. Set the client's `authorizationContextId` for direct device calls and pass a `WorkspaceDefinition` with the complete device definition.

```ts
const workspace: WorkspaceDefinition = {
  id: "work",
  path: "/home/me/work",
  device: { id: "dev-1", type: "local", root: "/home/me/work" },
};
// A Local device on this route runs on the engine host and requires server.local_devices: allow.
```

| Method | Route | Notes |
|---|---|---|
| `probeDevice(workspace, options?)` | `POST /v1/devices/probe` | Liveness probe. Use `capabilitiesOnly: true` to request capabilities without system info. An unreachable device returns `reachable: false`. |
| `filesList(workspace, paths)` | `POST /v1/devices/files/list` | List directories in bulk (1..200 entries, errors returned per entry) |
| `filesStat(workspace, paths, withHash?)` | `POST /v1/devices/files/stat` | Look up facts in bulk. A missing path is `exists: false`. |
| `filesRead(workspace, path, offset?, length?)` | `POST /v1/devices/files/read` | Raw bytes, up to 16 MiB per call. `fileSize` is the total length. |
| `filesWrite(workspace, path, bytes, opts?)` | `POST /v1/devices/files/write` (**multipart/form-data**: a `meta` JSON part + `content` raw bytes) | `createNew: true` requires a vacant destination. An occupied name returns `FILE_CONFLICT` and preserves the original entry. |
| `filesMkdir` / `filesDelete` / `filesMove` | `POST /v1/devices/files/mkdir` / `.../delete` / `.../move` | Directory structure operations |
| `exec(workspace, req)` | `POST /v1/devices/exec` | Run a command. A timeout returns `timed_out: true`. |

The `meta` part of `files/write` carries `{workspace, path, request_id, create_new?}` and the
explicit authorization context. The SDK fills in `request_id` and lets `FormData` set the
multipart boundary. `opts.root` selects the workspace path used to resolve relative file paths.
A write without `createNew: true` publishes the complete file with ordinary overwrite semantics.
Check the Device before issuing another write if the publication result is unknown.

For a reverse WebSocket device, construct an authenticated client with an explicit `authorizationContextId`,
then call `client.wsDevice(workspace)`. The workspace must contain a `type: "ws"` device definition with its
registered endpoint and sealed token. The resulting object offers `capabilities()`, `files.*` and `exec()`.
Operations go through that Engine. An optional `assertCurrent` callback can recheck product-owned access
before and after each operation. Capabilities describe the Runtime, including the OS and common directories.

## Background processes

| Method | Route | Notes |
|---|---|---|
| `readProcessDirectory(sid, options?)` | `POST /v1/sessions/processes/directory` | Current registrations, historical pages and cursor recovery |
| `streamProcessDirectory(sid, cursor, signal?)` | `POST /v1/sessions/processes/directory/updates` | Committed process changes from the supplied cursor |
| `stopProcess(sid, aid, pid, callId?)` | `POST /v1/sessions/processes/stop` | Stop only the current registered startup when `callId` is supplied; mismatch/missing registration returns `PROCESS_NOT_FOUND` before device access. Registered Device/Runtime identity must still match. Already finished returns `already_ended`. |
| `processLog(sid, aid, pid, offset?, options?)` | `POST /v1/sessions/processes/log` | **SSE**; `options.callId` selects the exact startup; `log` carries `next_offset` for continued reading |

Use `records?.filter(record => record.active)` for active process indicators. Each record includes
`call_id`, `registered`, and `state` (`running`, `exited`, `completed`, `failed`, `stopped`, `lost`,
or `unknown`). `exited` means the Device confirmed exit but settlement has not arrived;
`unknown` includes unreachable devices and historical starts with no recorded result. Only a
registered process confirmed running by its authorized Device has `active: true`. `processes`
remains the registry and can contain exited processes awaiting settlement. Historical records
use the startup declaration's epoch-seconds timestamp; no completion time or exit code is inferred.
`records` is optional in SDK types for older engines; a missing field does not establish liveness.
Status observations share a three-second socket IO target budget, with at most four concurrent
queries. Socket operations use the remaining budget and connected sockets close when it expires.
Synchronous system DNS resolution cannot be cancelled and connection setup can exceed that budget;
the complete list request therefore has no strict three-second response guarantee. The engine joins
started lookups rather than leaving background work. Unconfirmed registrations remain `unknown`
and inactive, and known history is returned when those lookups finish.

Pass the selected record's `call_id` separately as
`processLog(sid, record.agent_id, record.process_id, offset, { callId: record.call_id, signal })`.
An exact startup never borrows a later call's PID handle or log. If that handle was reused,
only the selected startup's captured log path can be read; a missing path yields
`PROCESS_LOG_UNAVAILABLE`. Omitting `callId` preserves active-registration selection;
without a registration, conflicting historical startups are rejected as `PROCESS_NOT_FOUND`.

## Errors

- `EngineError`: the engine refused. `code` is one of the closed codes in `ERROR_CODES` (including
  `RUN_NOT_FOUND`), `retryable` is derived from the status code and the code class, and
  `category`/`recovery` are hints for the product UI.
- `TransportError`: network failure, `retryable: true` -- the idempotency key makes resending safe.
- `ProtocolError`: the response violated the contract; retrying usually does not help.
- Truthful forms (`not_active`, `not_found`, `already_delivered`, `already_exists`,
  `already_handled`, `reachable: false`, `timed_out: true`) are **return values**, not exceptions.

## Frontend data layer (`@anywhere-x/engine-sdk/browser`)

Use `observeSession` with a transport supplied by the product backend. The observer yields the authorized snapshot, committed items and live previews. Use `observationTimeline` and `observationPreviews` to render them. Use `observationHistoryRequest` and `applyObservationHistoryPage` to merge older pages from the same observation. [Recovery policy](./reliability.md#3-session-sse-apply-updates-before-advancing-the-cursor)

## Live previews

Each connection starts with `live_snapshot`. The `live` event replaces one preview by `item_id`, and `live_remove` names previews to remove. Committed items use `replaces` to suppress previews, including late arrivals.

| Kind | Fields | Present means |
|---|---|---|
| `assistant_text` | `attempt`, `text`, `stats`, `ended_at` | This attempt's text is streaming |
| `thinking` | `attempt`, `text`, `stats`, `ended_at` | Reasoning is streaming or has just given way to text or a tool |
| `tool_call` | `call_id`, `name`, `index`, `arguments` | The model is preparing a tool call |
| `tool_output` | `call_id`, `text`, `dropped` | A foreground tool is streaming a bounded output tail |
| `model_attempt` | `label`, `attempt` | A model request is waiting for its first fragment |
| `mcp_prepare` | `name`, `label` | An external tool source is being prepared |
| `model_retry_wait` | `label`, `attempt`, `remaining_s` | A model request is waiting to retry |
| `compaction` | `label` | Context compaction is running |

The engine supplies each preview's `item_id`, target agent, Run, step and start time. Use the supplied identity as an opaque key. [Session observation](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json)

## Product model identity (CF-23)

The product writes its own model record identity into the request's `model.id` (an optional
string); the engine stores it verbatim and echoes it back as `model.id` in agent status, where an
undeclared identity is `null`. `model.name` is the actual model name and `model.provider` is the
calling protocol; neither represents the product record identity. `id` takes no part in model
calls or environment reminders, and it must not be removed for that reason.

Main agents and subagents follow the same semantics: when no subagent model is declared, the
subagent inherits the parent model and its identity; an explicit model uses its own identity and
does not get the parent identity filled in. Product pickers echo by `id`; a missing or empty value
stays unselected, and a deleted catalog entry keeps the identity and asks the user to pick again --
no reverse lookup by model name, protocol, address or order. The existing full config journal
already handles saving, reloading and forking, so no extra model identity ledger is added.

## Glossary

| Term | Meaning |
|---|---|
| Permission preset reference | `permission.preset`; looks up an engine definition, takes part in config expansion and is kept in the echo |
| Permission display name | `permission.name`; a product mode label, echoed verbatim and taking no part in permission computation |
| Effective permissions | The permissions actually used for decisions after expansion, merge with explicit config, and validation against the parent ceiling |
| Parent permission ceiling | The parent boundary that a subagent's final effective permissions must not exceed |
