# Anywhere Harness 接口：子代理控制、钩子和诊断

[全部接口](api-index.md)。本页均使用业务 JWT 与 POST JSON。除停止子代理外，这些是按需读取，不触发执行。**普通会话可见不等于可以查看开发者上下文或流水。** 产品需单独授权，不开放面向任意 URL 的透传路由。下文的 `m`、`child-1` 要换成实际编号。

## POST /v1/sessions/subagents/stop

**用途**：只向指定子代理投递停止请求，不中断主代理。先从子代理目录确认实例和产品操作权限。

**请求**：`{"session_id":"s_123","agent_id":"child-1"}`，两项必填，使用子代理实例编号，不是配置里的定义名。**响应**：`{"status":"stopping","agent_id":"child-1"}`，仅表示已受理。等子代理状态与终态更新后再展示结果；已空闲时未必产生新的执行记录。

`NOT_A_SUBAGENT` 表示选中了主代理，不要自动改调停止主代理。`AGENT_NOT_FOUND` 重新核对目录；不能依据派遣卡标题查找另一目标。

## POST /sessions/hooks/diagnostics/read

**用途**：在 `single` 部署中排查指定代理当前进程内的同步钩子调用失败。不是钩子配置管理，也不替代异步通知的业务接收记录。

**请求**：`{"session_id":"s_123","agent_id":"m"}`，均必填。**响应**：含原编号与 `hook_diagnostics[]`，例如：

```json
{"session_id":"s_123","agent_id":"m","hook_diagnostics":[{"timing":"pre_tool","id":"policy","call_count":3,"failure_count":1,"last_failure_reason":"timeout"}]}
```

`last_failure_reason` 可为 `null`，常见值有 `timeout`、`unreachable`、`invalid response`、`cannot unseal auth secret`。`pre_compact` 可能还有脱敏的 `last_reply_title`。空数组只说明没有保留记录；不能据此断言钩子从未执行。`AGENT_NOT_FOUND` 先查目标，连接问题查网络与回调服务，认证问题查封装值。

## POST /v1/sessions/context

**用途**：授权开发者检查此刻将如何构造模型输入、读取可复用背景或查看用量构成。不是某一次历史模型请求的原文。请求 `{"session_id":"s_123","agent_id":"m"}`，均必填。

需要回灌时可选 `background_only: true`，只返回 `session_id`、`agent_id`、`rev` 和 `background_messages`，跳过模型请求组装。SDK 提供同一入口。

```ts
const { background_messages } = await client.exportBackground({
  session_id, agent_id, incomplete_tools: "complete",
});
await client.createSessionNext({ request_id, background_messages });
```

| `incomplete_tools` | 当前快照中没有已提交结果的调用 |
|---|---|
| `complete`（默认） | 每项补一个 `outcome: "unknown"` 的结果，表明导出时尚不知道结局 |
| `omit` | 仅移除这些调用，保留同批已闭合的调用及结果 |
| `preserve` | 保持原始闭合状态。返回未闭合批次时直接回灌会收到 `INVALID_BACKGROUND` |

前两种策略按调用声明排序并验证回灌格式。无法配对的真实结果保留为历史事实。以上处理只改导出副本，不改来源、不执行工具，不影响 `entries` 和 `wire`。使用 `inherit_context` 可直接在引擎内完成同样的操作。

**返回**：核对 `session_id / agent_id / rev`；`entries` 为活跃上下文条目，`system_messages` 为系统部分，`background_messages` 是可用于新建会话的有序背景格式。不要复制整个响应作为创建参数。

| `projection_status` | 如何处理 |
|---|---|
| `available` | 有 `wire`，按 `provider / model / request`、来源卡片 `cards` 和媒体状态展示，保留顺序。`token_distribution` 是估算分布，检查 `basis / complete`，不当作供应商计费 |
| `no_effective_config` | 尚无已生效配置，没提供 `wire`，不伪造默认模型 |
| `projection_unavailable` | 生成完整投影所需的数据不可用；不能自行补齐提示词或工具清单 |

`CONTEXT_TOO_LARGE` 是整次读取失败，不能把部分内容当完整上下文。这里与下一接口都可能包含普通展示已隐藏的模型输出，不发送给未获开发者授权的用户，也不记录响应正文。

## POST /v1/sessions/context-entries

**用途**：只需看当前活跃的模型消息时使用，不需要完整请求投影。请求 `{"session_id":"s_123","agent_id":"m"}`，两项必填。

**返回**：`session_id / agent_id / rev / entries[]`，条目按上下文顺序、以不透明 `id` 定位。可选 `source_anchor` 给出 `context_entry_id, seq, idx, entry_key, run_id`，用于跳到关联的时间线项。无锚点不推算坐标。此接口不返回系统提示词、`wire` 或创建背景。上下文压缩后只剩活跃部分，不可用来替代完整消息历史。

`AGENT_NOT_FOUND` 检查授权和代理编号。切换人、会话或代理后丢弃旧请求返回；不能以其他用户缓存填补读取失败。

## POST /v1/journal

**用途**：经专门授权追查某个代理的已提交事件顺序。只提供公开调试投影；不是获取内部数据库、消息列表或恢复 SSE 的入口。

**请求**：`{"session_id":"s_123","agent_id":"m","limit":100,"before_seq":501}`。前两项必填，首轮不传 `before_seq`；续读严格小于该正整数的行。`limit` 正整数，默认 100，超过 500 按 500 处理。

**响应**：`items[]` 按 `seq` 降序，包含 `type / run_id / step / payload` 等。看 `page.has_more`，用 `page.next_before_seq` 原样续查。单行正文超过 1 MiB 时保留坐标，`payload.status` 可为 `too_large`；整页正文受 4 MiB 限制，即使没到 `limit` 也可能有下一页。

`STORAGE_CORRUPTED / JOURNAL_FORMAT_UNSUPPORTED` 停止自动重试，向服务方报告脱敏的目标、序号与错误码；不得跳过异常行拼接成看似完整的历史。

## 术语表

- `wire`：引擎按当前有效配置生成的模型协议视图；不是永久存档或授权依据。
- 流水：按提交顺序记录的执行事实。调试接口只提供允许对外展示的部分。
