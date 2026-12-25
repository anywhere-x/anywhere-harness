# Reliability guide

The SDK turns the four reliability mechanisms in the engine spec into code; products write their
retry and recovery logic from this page.

## 1. Request identity and recovery

Use the same explicit `request_id` and payload when retrying session creation. An identical
creation request for a retained session returns the original session ID.

For input submission, retain the original `request_id` before sending. The engine deduplicates
while that input is queued. If the receipt is lost, use the session snapshot and SSE to observe
the original request ID. A submission after the original input leaves the queue can create a
second input, even with the same request ID.

```ts
const requestId = crypto.randomUUID();
await client.submitSessionInput({
  session_id: sid,
  request_id: requestId,
  input: { kind: "message", text: content },
});
```

After a rewind, submit a new input only for a new user action.

## 2. Timeline history and committed versions

`readSessionTimeline(sessionId)` returns the session snapshot, timeline items, the older history
cursor `before` and the `observation_cursor` at the same committed position. Pass `before` to
read older items. Use `observationHistoryRequest(state)` before starting a page request and pass
its `epoch` to `applyObservationHistoryPage` when the response arrives. A reset invalidates
pages in flight from the preceding observation.

An `update` frame can replace the entire session snapshot and upsert committed timeline items.
Items merge by `item_id` and accept a replacement only when its `rev` increases. Live previews
are kept separately. On each connection, `live_snapshot` replaces the preview baseline.
`live` replaces a single preview and `live_remove` removes named previews. A committed item
suppresses previews named in its `replaces`, including previews that arrive later. [Session observation](https://github.com/anywhere-x/anywhere-harness/blob/main/semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json)

## 3. Session SSE: apply updates before advancing the cursor

Use `subscribeSessionUpdates` on the backend or `observeSession` with your browser relay.
These observers read the first page, apply frames in delivery order and yield the merged state.
Finish applying or displaying each yielded state before requesting the next one. The observer
acknowledges the `update` when iteration resumes and uses that cursor when reconnecting.

```ts
import { observationPreviews, observationTimeline } from "@anywhere-x/engine-sdk";

for await (const state of client.subscribeSessionUpdates(sessionId, { signal })) {
  if (state.snapshot) {
    await render(state.snapshot, observationTimeline(state), observationPreviews(state));
  } else {
    clearSession();
  }
}
```

| Event or failure | Observer behavior |
|---|---|
| `update` | Apply the entire frame and advance the confirmed cursor after the consumer processes the state |
| `live_snapshot`, `live`, `live_remove` | Apply preview changes and keep the existing confirmed cursor |
| `reset` | Clear the old observation and load a new first page, including a new cursor |
| Network failure or `closed` with `stream_unavailable` | Retry observation with a bounded reconnect policy |
| Other `closed` reasons, malformed frames or HTTP errors | End the observer with the error |

`streamSessionUpdates(sessionId, cursor, { signal })` opens one connection for a custom
consumer. Apply each `update` as a unit, call `connection.acknowledge(frame)` after application
succeeds, and use the confirmed cursor as the next request's `observation_cursor`. The product
relay forwards each event's name and data and preserves the SSE ID on each `update`.
Abort the observation signal when the consumer leaves the session.

An established subscription can survive the JWT used to open it. The engine continues to check the product's authorization while the connection is open. Reconnecting uses a fresh HTTP request with current credentials and the last applied observation cursor. Preview items are transient and each new connection supplies their current baseline.

## 4. Notifications: trigger signals only

Outbound asynchronous notifications (hooks) may be lost, duplicated or reordered (SV-04/SV-05).
After receiving one, re-read the timeline; do not treat a notification as a basis for decisions.
The SDK does not wrap hook receipt (that is an HTTP endpoint in the product backend); it only
guarantees the `dedupe_key` shape is present in the payload so it can be deduplicated.

## 5. Error classification and recovery

| Condition | Action |
|---|---|
| `TransportError` (`retryable: true`) | Retry only an operation with explicit resend safety. For a lost input receipt, observe the original `request_id` |
| `EngineError.retryable === true` (503 `DEVICE_UNAVAILABLE`) | Retry later |
| `error.category === "input"` | Change the arguments; retrying does not help |
| `error.category === "auth"` | Check the keys; retrying does not help |
| `ENGINE_UNAVAILABLE` | The engine is draining or has lost its deployment guard. Select a ready endpoint; HTTP 503 alone does not authorize automatic resend. |
| Truthful forms (`idle`/`not_found`/`already_*`) | Not errors; branch on the return value |

## 6. Large bodies and chunking

- Ordinary product JSON requests have no transport byte ceiling. Model context limits are
  enforced when messages enter the model and during compaction. File uploads retain the DO-07
  50 MiB content limit and multipart overhead bound; exceeding those limits returns
  `PAYLOAD_TOO_LARGE`. Administrator requests retain their separate contract limits. The SDK
  does no implicit client-side chunking.
- `files/read` is 16 MiB per call: `fileSize` (X-File-Size) gives the total length, and reading
  continues by `offset`.
- `exec` output limit is 1 MiB: with `truncated: true` only the beginning of the output is kept.

## Glossary

| Term | Meaning |
|---|---|
| Observation cursor | Opaque position returned by the engine and sent back verbatim when subscribing |
| Observation epoch | SDK generation used to reject history pages requested before a rebuild |
| Live preview | Transient content displayed until a committed item replaces it or the engine removes it |
