---
id: realtime-live-delivery
title: The event stream pushes committed changes and progress in the making: docs, live and heartbeats
proves: [SV-03, SV-09, SV-10, SV-11, SV-12, SV-13, V-20]
edge: [服务接口：页面在模型逐字输出中途打开, 服务接口：连接记下管道末尾之后、读库之前又有提交, 服务接口：执行结束后打开页面, 服务接口：外部工具源连不上, 服务接口：产品收到不认识的 `live` 种类, 服务接口：执行开始、结束或挂起, 服务接口：子代理开始或结束一次执行, 服务接口：后台进程结局判出, 服务接口：工具要人审批，或产品工具挂起等答复, 服务接口：AI 审查员审批、收件箱等待, 服务接口：一次提交写了多行流水, 服务接口：SSE 连接长时间没有事件]
---

# The event stream pushes committed changes and progress in the making: docs, live and heartbeats

English | [中文](realtime-live-delivery.zh.md)

## Given

The session's main agent is idle. The product's conversation interface watches the event stream `POST /v1/stream` (body carrying
`session_id`, `agent_id`, `rev`): the identifiers all go in the body and the read interfaces use POST too
(SK-12). The interface itself holds no message content, infers no "running" locally, and reads no history
interface back. Several runs happen in the session, with model output, an unreachable external tool
source, subagents, background processes and product tools.

## When

1. The product opens the event stream with `rev`: at the start it receives one `docs` with five status snapshots
   in full — `inbox` (`items` empty), `agent` (`status: idle`), `subagents`, `processes`, `pending` (all
   empty), each carrying its `rev`; no timeline entries (what it holds is already the latest).
2. The configuration has an unreachable MCP server `docs`: while preparing, a `live` (`kind: mcp_prepare`,
   carrying `label`) is received, and `remove` at the end; the `docs` after `tools.resolved` commits carries
   `agent`, with `docs` in `tool_sources` at `status: failed` and carrying the reason, and the run goes on as
   usual.
3. When the model request goes out a `live` (`kind: model_attempt`) is received, and the interface shows
   "thinking"; then `thinking` / `text` fragments each carrying their own `key` and `step`. At this point
   another page opens the event stream of the same agent: its start carries the live snapshot, the in-flight
   body and thinking are restored in full, and the fragments that follow are received on. In the `docs`
   after this step's model answer commits there is the body card of the same `step`, and the product takes
   down the live display. A commit writing several journal rows receives only one `docs`.
4. The main agent dispatches subagent `c-1`: the main agent's event stream receives a `docs` carrying
   `subagents`, with `c-1` at `status: running`; the subagent's run ends, and another is received with `c-1`
   `idle`. The subagent's verbatim output does not appear in the main agent's event stream.
5. The main agent starts a background process: a `processes` carrying it is received; after the engine's
   waiter has determined the outcome and the registration row is deleted, a `processes` not containing it is
   received.
6. The model calls the product tool `product.ask_user`; the product tool suspends and declares a `block`
   `{kind: "question", payload: {question and options}}`: a `pending` containing it is received (`kind: wait`,
   with the `block` as it is). After the user answers, the product calls the response entry with `block_id`,
   and once the end row is committed a `pending` not containing it is received. Afterwards a call that needs
   human approval likewise appears in `pending` (`kind: approval`, carrying `reason`); AI reviewer approvals
   and inbox waits do not appear.
7. The run ends: one `docs` carries an `agent` with `status: idle` and the run card merged with
   `outcome: completed` and `ended_at`; the interface collapses the process and shows the round's last body
   card by coordinates. After the end another page is opened: the connection start receives only one `docs`,
   and the live snapshot has no entry of this run at all.
8. The event stream lacks `agent_id`, or `rev` is written as `abc`: both are rejected as `INVALID_ARGUMENT`
   with JSON 400, and the event stream is not established.

## Then

- The conversation interface calls only two interfaces; changes to the inbox, agent status, subagents,
  background processes, pending responses and timeline are all pushed directly by the event stream's
  `docs`, the content being what it is after the commit, with no reading back (SV-03).
- Every snapshot and every timeline entry carries the version; one commit pushes this agent's version up
  only once, and whichever snapshot changed, that one's version is this value (V-20).
- The pending-response snapshot lists only the blocks that can only be ended by the product's response,
  selection looking at the `reviewer` and `awaiting` on the start row; whether a human is to answer is
  decided by the product by the `block.kind` it wrote itself (SV-12).
- Progress in the making goes through the single event name `live`, distinguished by `kind` (SV-13).
- When the connection has no events, a `: ping` heartbeat is received once every 15 seconds (SV-03).

## Glossary

- **Document-change event**: the `docs` on the event stream, the entries and snapshots a commit changed,
  with the content pushed along with the event (SV-03).
- **Version**: one per agent, incremented in the transaction changing its external documents; every
  snapshot and every entry records the value of the time it was changed (V-20).
- **Pending-response snapshot**: approvals and tool waits that have started, not yet ended, and can only be
  ended by the product through the response entry (SV-12).
