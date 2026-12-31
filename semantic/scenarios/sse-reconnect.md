---
id: sse-reconnect
title: Event-stream reconnect: the cursor goes back in the body and resumes from the committed state, a rewind resets it, a revoked key closes it
proves: [SV-03, MB-06, MB-08, V-20]
edge: [服务接口：客户端断线重连, 服务接口：SSE 客户端断开, 服务接口：客户端读得太慢，连接积压超过上限]
---


# Event-stream reconnect: the cursor goes back in the body and resumes from the committed state, a rewind resets it, a revoked key closes it

English | [中文](sse-reconnect.zh.md)

## Given

The product observes an agent using a mock model through a real HTTP connection. The main agent `m` of session `s-sse`. The product reads the history interface once to obtain the first-screen `observation_cursor`, then opens the event stream
`POST /sessions/updates/subscribe` (the body carries `session_id`, `observation_cursor` and optionally `agent_id`): the connection's first frame is a `live_snapshot` of the current previews, carrying no `id`.

## When

1. The product sends a user message whose model streams a long burst of text and then finishes.
2. While a run is still in progress, another connection subscribes with a cursor from a fresh history read, and the step then closes.
3. After the commit, the product opens the stream again with the same first-screen cursor.
4. With a stream open, the product rewinds the session to the checkpoint before the second run; then opens a stream with the `id` of an `update` frame from before the rewind, and after that with a cursor from a fresh history read.
5. Another product's token subscribes to the session, and a body that is not the request object is sent. With a stream open, the product's key version is raised in the database, and the product subscribes again.

## Then

- Every frame is one event name plus one line of JSON `data:`; only `update` frames carry an `id`, and that `id` is a cursor the server accepts in the request body (SV-03).
- While the model is still streaming, the stream receives `live` frames putting the assistant text of step 1 and appending to it, the folded text always keeping the ordered prefix; after the model finishes, one `update` carries `upsert_items` with the `assistant_message` of the same `run_id` and `step` together with the run entry of `stop_reason.kind: model_completed`, and the agent's `rev` in its snapshot is higher than the first screen's (SV-03).
- The attaching connection's first frame is a `live_snapshot` carrying the current previews in full — for a tool call, the `arguments` folded from the appends so far and its `title` — and the history read carries no `model.call.tool_call`; when the step closes, the committed `update` arrives before the `live_remove` that retires only that step's preview items (SV-03, SV-13).
- The reopened stream first receives a `live_snapshot` and then an `update` whose agent `rev` is not lower than the one already seen: what was committed after the cursor is delivered again from the database, and nothing is replayed as `live` fragments (SV-03).
- The rewind reaches the open stream as a `reset` frame with `reason: history_changed`, after which the stream ends; the `update` `id` from before the rewind is answered by the same `reset` and end; the fresh history read shows a higher `rev`, only the retained run and its reply, and the stream opened with its cursor starts from an empty `live_snapshot` (SV-03).
- Another product's token and the malformed body are each rejected with JSON 400, and no event stream is established; after the key version is raised the open stream receives `closed` with `reason: access_revoked` and then ends, and the new subscription is rejected with 401 (SK-09).

## Glossary

- **Cursor**: the opaque `observation_cursor` a first screen or an `update` frame hands out, passed back in the request body.
- **`update`**: the frame carrying the agent snapshot and the changed timeline entries of a commit; the only frame with an `id`.
- **`live_snapshot`**: the whole of the current live previews, sent as a connection's first frame.
