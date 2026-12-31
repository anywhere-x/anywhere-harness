---
id: realtime-live-delivery
title: 事件流推提交后的变化与正在发生的进展：update、live 与 live_snapshot
proves: [SV-03, SV-09, SV-10, SV-11, SV-12, SV-13, V-20]
edge: [服务接口：页面在模型逐字输出中途打开, 服务接口：连接记下管道末尾之后、读库之前又有提交, 服务接口：产品收到不认识的 `live` 种类, 服务接口：执行开始、结束或挂起, 服务接口：子代理开始或结束一次执行, 服务接口：后台进程结局判出, 服务接口：AI 审查员审批、收件箱等待, 服务接口：一次提交写了多行流水]
---

# 事件流推提交后的变化与正在发生的进展：update、live 与 live_snapshot

[English](realtime-live-delivery.md) | 中文

<a id="given"></a>

## 前提

会话的主代理空闲。产品的对话界面守着事件流 `POST /sessions/updates/subscribe`（body 带 `session_id`、
首屏的 `observation_cursor`，可选 `agent_id`）：标识符全在 body 里、读接口也用 POST（SK-12）。
会话里会跑几次执行：一次模型回答、一次被产品停止的工具调用，以及一次配置变更。

<a id="when"></a>

## 经过

1. 会话还没有执行时，产品带首屏游标打开事件流。
2. 产品发一条用户消息，模型流式输出一大段正文增量后结束。
3. 产品再发一条消息，模型发出一个工具调用并流式输出它的参数，产品在模型结束前停止执行。执行进行中，另一个连接拿重新读历史得到的游标订阅。
4. 产品发一条消息，改变生效工作目录与工作区清单。
5. 另一个产品的令牌订阅，再发送一个不是请求对象的 body。事件流开着时在数据库里调高产品的密钥版本，产品再次订阅。

<a id="then"></a>

## 应该看到

- 事件流以 `items` 为空的 `live_snapshot` 开头（SV-03）。
- 正在发生的进展只走 `live` 一个事件名，由条目的 `kind` 和 `op` 区分：模型还在流式输出时 put 上第 1 步的助手正文，随后是按其 `item_id` 追加的 `append`，折叠后的正文始终保有序前缀，整段增量在模型结束前到齐（SV-13）。
- 一次提交推成一个 `update`，带代理快照和改动的时间线条目，内容就是提交后的样子：同一 `run_id`、同一 `step` 的 `assistant_message` 与 `stop_reason.kind: model_completed` 的执行条目在同一个 `update` 里，快照里代理的 `rev` 比之前高（SV-03、V-20）。
- 第一个片段之前，一个 `live` put 上第 1 步的 `model_attempt` 条目，随后一个 `live_remove` 把它撤掉；工具调用作为一个 `live` `put` 到达，带 `call_id`、`name`、`title`、`index` 和到此为止的 `arguments`，每个 `append` 写明字段和一个等于已折叠正文码点数的偏移（SV-13）。
- 执行中接入的连接第一帧是当前实时预览整份的 `live_snapshot`——append 折叠出的 `arguments` 和 `title`——历史读面里没有 `model.call.tool_call`（SV-03）。
- 停止之后，一个 `update` 带上 `stop_reason.kind: user_stopped` 的执行条目，一个 `live_remove` 撤掉预览，没有任何帧带内部工具证据标记，也没有任何已提交条目是 `model.call.tool_call`（SV-03、SV-13）。
- 带终态的 `update` 在代理快照里带这条消息的 `config_request_id` 和 `status: idle`，它的 `workspace` 与历史接口的一致（SV-03）。
- 另一个产品的令牌和格式错误的 body 都按 JSON 400 拒绝，不建立事件流；密钥版本调高后，开着的事件流收到 `reason: access_revoked` 的 `closed` 后结束，新的订阅按 401 拒绝（SK-09）。
- 每帧一个事件名加一行 JSON `data:`；只有 `update` 帧带 `id`（SV-03）。

<a id="glossary"></a>

## 术语表

- **`update`**：携带一次提交的代理快照与改动时间线条目的帧，内容就是提交后的样子（SV-03）。
- **版本号**：每个代理一个，改动它对外快照的事务里加一；每个 `update` 的快照带着当时的值（V-20）。
- **`live`**：正在发生的进展的唯一事件名，由条目的 `kind` 和 `op` 区分（SV-13）。
- **`live_snapshot`**：当前实时预览的整份，作为连接的第一帧发出（SV-03）。
