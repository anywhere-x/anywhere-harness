---
id: sse-reconnect
title: 事件流断线重连：游标放回 body 从已提交状态续读，回退以 reset 作废，密钥被吊销以 closed 收尾
proves: [SV-03, MB-06, MB-08, V-20]
edge: [服务接口：客户端断线重连, 服务接口：SSE 客户端断开, 服务接口：客户端读得太慢，连接积压超过上限]
---

# 事件流断线重连：游标放回 body 从已提交状态续读，回退以 reset 作废，密钥被吊销以 closed 收尾

[English](sse-reconnect.md) | 中文

<a id="given"></a>

## 前提

产品通过真实 HTTP 连接观察使用模拟模型的代理。会话 `s-sse` 的主代理 `m`。产品读过一次历史接口拿到首屏的 `observation_cursor`，再打开事件流
`POST /sessions/updates/subscribe`（body 带 `session_id`、`observation_cursor`，可选 `agent_id`）：连接的第一帧是当前实时预览整份的 `live_snapshot`，不带 `id`。

<a id="when"></a>

## 经过

1. 产品发一条用户消息，模型流式输出一大段正文后结束。
2. 执行还在进行时，另一个连接拿重新读历史得到的游标订阅，随后这一步收尾。
3. 提交之后，产品用同一首屏游标再开一条事件流。
4. 事件流开着时，产品把会话回退到第二次执行之前的检查点；随后拿回退前某个 `update` 帧的 `id` 开流，再拿重新读历史得到的游标开流。
5. 另一个产品的令牌订阅该会话，再发送一个不是请求对象的 body。事件流开着时在数据库里调高产品的密钥版本，产品再次订阅。

<a id="then"></a>

## 应该看到

- 每帧一个事件名加一行 JSON `data:`；只有 `update` 帧带 `id`，这个 `id` 就是服务端接受放回 body 的游标（SV-03）。
- 模型还在流式输出时，事件流先收到把第 1 步助手正文 put 上来的 `live`，随后是对它 append 的 `live`，折叠后的正文始终保有序前缀；模型结束后，一个 `update` 的 `upsert_items` 里有同一 `run_id`、同一 `step` 的 `assistant_message`，以及 `stop_reason.kind: model_completed` 的执行条目，快照里代理的 `rev` 高于首屏的（SV-03）。
- 执行中接入的连接第一帧是当前实时预览整份的 `live_snapshot`——对工具调用，是到此为止 append 折叠出的 `arguments` 和它的 `title`——历史读面里没有 `model.call.tool_call`；这一步收尾时，已提交的 `update` 先到，`live_remove` 后到，且只撤这一步的预览条目（SV-03、SV-13）。
- 重开的事件流先收到一个 `live_snapshot`，随后是一个代理 `rev` 不低于已见值的 `update`：游标之后提交的内容从数据库重新交付，不按 `live` 片段重放（SV-03）。
- 回退到达开着的事件流时是一个 `reason: history_changed` 的 `reset` 帧，随后流结束；回退前 `update` 的 `id` 得到同一个 `reset` 和结束；重新读历史得到更高的 `rev`，只剩保留的那次执行和它的回复，用它的游标开流从一个空的 `live_snapshot` 开始（SV-03）。
- 另一个产品的令牌和格式错误的 body 都按 JSON 400 拒绝，不建立事件流；密钥版本调高后，开着的事件流收到 `reason: access_revoked` 的 `closed` 后结束，新的订阅按 401 拒绝（SK-09）。

<a id="glossary"></a>

## 术语表

- **游标**：首屏或 `update` 帧交出的不透明 `observation_cursor`，放回请求体。
- **`update`**：携带一次提交的代理快照和改动的时间线条目的帧；唯一带 `id` 的帧。
- **`live_snapshot`**：当前实时预览的整份，作为连接的第一帧发出。
