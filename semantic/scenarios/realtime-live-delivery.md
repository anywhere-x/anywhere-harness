---
id: realtime-live-delivery
title: The event stream pushes committed changes and progress in the making: update, live and live_snapshot
proves: [SV-03, SV-09, SV-10, SV-11, SV-12, SV-13, V-20]
edge: [服务接口：页面在模型逐字输出中途打开, 服务接口：连接记下管道末尾之后、读库之前又有提交, 服务接口：产品收到不认识的 `live` 种类, 服务接口：执行开始、结束或挂起, 服务接口：子代理开始或结束一次执行, 服务接口：后台进程结局判出, 服务接口：AI 审查员审批、收件箱等待, 服务接口：一次提交写了多行流水]
---

# The event stream pushes committed changes and progress in the making: update, live and live_snapshot

English | [中文](realtime-live-delivery.zh.md)

## Given

The session's main agent is idle. The product's conversation interface watches the event stream `POST /sessions/updates/subscribe` (body carrying
`session_id`, the first-screen `observation_cursor` and optionally `agent_id`): the identifiers all go in the body and the read interfaces use POST too
(SK-12). Several runs happen in the session: a model answer, a tool call the product stops, and a configuration change.

## When

1. The product opens the event stream with the first-screen cursor while the session has no run.
2. The product sends a user message whose model streams a long burst of text deltas, then finishes.
3. The product sends another message; the model emits a tool call and streams its arguments, and the product stops the run before the model finishes. While the run is in progress, another connection subscribes with a cursor from a fresh history read.
4. The product sends a message that changes the active workspace and the workspace list.
5. Another product's token subscribes, and a body that is not the request object is sent. With a stream open, the product's key version is raised in the database, and the product subscribes again.

## Then

- The stream opens with a `live_snapshot` whose `items` are empty (SV-03).
- Progress in the making goes through the single event name `live`, told apart by the item's `kind` and by `op`: a `put` of the assistant text of step 1 while the model is still streaming, then `append`s keyed by its `item_id` whose folded text always keeps the ordered prefix, the whole burst arriving before the model finishes (SV-13).
- The commit is pushed as one `update` carrying the agent snapshot and the changed timeline entries, with the content as it is after the commit: the `assistant_message` of the same `run_id` and `step` and the run entry of `stop_reason.kind: model_completed` are in the same `update`, and the agent's `rev` in the snapshot is higher than before (SV-03, V-20).
- Before the first fragment a `live` puts a `model_attempt` item of step 1, and a `live_remove` takes it away; the tool call arrives as a `live` `put` carrying `call_id`, `name`, `title`, `index` and the `arguments` so far, and each `append` names the field and a code-point offset equal to the text folded so far (SV-13).
- The attaching connection's first frame is a `live_snapshot` carrying the current previews in full — the `arguments` folded from the appends and the `title` — and the history read carries no `model.call.tool_call` (SV-03).
- After the stop, an `update` carries the run with `stop_reason.kind: user_stopped`, a `live_remove` retires the preview, no frame carries the internal tool-evidence marker, and no committed entry is a `model.call.tool_call` (SV-03, SV-13).
- The `update` that carries the terminal state has the message's `config_request_id` and `status: idle` in the agent snapshot, and its `workspace` equals the history interface's (SV-03).
- Another product's token and the malformed body are each rejected with JSON 400, and no event stream is established; after the key version is raised the open stream receives `closed` with `reason: access_revoked` and then ends, and the new subscription is rejected with 401 (SK-09).
- Every frame is one event name plus one line of JSON `data:`; only `update` frames carry an `id` (SV-03).

## Glossary

- **`update`**: the frame carrying a commit's agent snapshot and changed timeline entries, with the content as it is after the commit (SV-03).
- **Revision**: one per agent, raised by the transaction that changes its outward snapshot; every `update` snapshot carries the value (V-20).
- **`live`**: the single event name for progress in the making, told apart by the item's `kind` and by `op` (SV-13).
- **`live_snapshot`**: the whole of the current live previews, sent as a connection's first frame (SV-03).
