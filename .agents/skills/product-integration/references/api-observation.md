# Anywhere Harness 接口：列表状态、历史和实时观察

[全部接口](api-index.md) · [字段与事件 JSON Schema](schemas/observation.schema.json) · [浏览器接线](views-and-events.md)

全部使用 POST JSON 和业务 JWT。产品先从自己的目录筛选有权限的目标。**列表用会话汇总，详情用单代理观察，正文搜索只用于定位**。三者不能互相替代。

## POST /sessions/status/read

**何时用**：在产品的会话列表中补充工作状态和待答复提示，一次读取多个会话，无需逐个打开订阅。`session_ids` 必填，最多 200 个非空编号，建议先去重。不同连接或产品身份分批请求。

```json
{"session_ids":["s_123","s_456"]}
```

```json
{"items":[
  {"session_id":"s_123","result":"ok","main_agent_id":"m","lifecycle":"active","activity":"idle","pending_block_count":0,
   "summary":{"rev":3,"working":false,"agent_rev":3,"last_completed":null,"last_outcome":null,"last_activity_at":null,"attention":[]}},
  {"session_id":"s_456","result":"not_found"}
]}
```

- 按 `session_id` 关联，不能以数组位置覆盖产品记录。`not_found` 不证明用户删了会话，先核对绑定。请求整体失败时显示状态未知，不假定空闲。
- `lifecycle` 是 `active` 或 `archived`；只有前者有 `summary`。`activity` 汇总所有已登记代理；主代理空闲不排除子代理还在工作。`working` 包含已派遣的工作，`attention[]` 只列需人处理的审批或问题，按 `agent_id + block_id` 定位。`pending_block_count` 不是人工审批数。
- `last_activity_at` 为 Unix 秒或 `null`，`last_outcome` 是最近执行结局，不是会话名。版本只在相同目标和字段范围内比较。遇 `STORAGE_CORRUPTED`、`JOURNAL_FORMAT_UNSUPPORTED` 停止自动重试并交运维。

## POST /sessions/timeline/read

**何时用**：进入会话、回看历史、展开某一轮或接到重置通知。固定 `session_id`，`agent_id` 省略时使用主代理；观察子代理时三种读取和订阅都传同一编号。

| 用法 | 请求体 | 返回 |
|---|---|---|
| 首屏 | `{"session_id":"s_123","agent_id":"m","limit":20,"expand_recent":1}` | 一致的 `snapshot, items, before, observation_cursor`，可含 `complete_run_ids, subagents_after` |
| 向前翻页 | `{"session_id":"s_123","agent_id":"m","before":"older_1","limit":20}` | `{"items":[],"before":null}` 或 `{"reset":{"reason":"history_changed"}}` |
| 单轮完整条目 | `{"session_id":"s_123","agent_id":"m","run_id":"r_1"}` | `run` 执行卡和同一轮的 `items[]`，不改变订阅游标 |

`limit` 为 1–100 的整数。`expand_recent` 只用于首屏，0–100，决定最近几轮尝试展开。只把 `complete_run_ids` 明确覆盖的相应版本当作完整；展开其他已结束的轮次再按 `run_id` 读。`run_id` 不能和 `limit / before / expand_recent` 混用。

**一份空闲首屏示例**：

```json
{
  "snapshot":{
    "session_id":"s_123","main_agent_id":"m","agent_id":"m","rev":1,
    "lifecycle":"active","activity":"idle",
    "agents":[{"agent_id":"m","rev":1,"status":"idle","suspended":false,"stage":null,
      "tool_sources":[],"inherited_subagents":[],"context_usage":null}],
    "queued_inputs":[],"pending_blocks":[],"subagents":[],"subagents_rev":0
  },
  "items":[],"before":null,"observation_cursor":"obs_1"
}
```

**消费顺序**：校验返回会话、代理，整体安装首屏。`agents` 中目标的 `status` 为 `running` 时取 `run_id`；`queued_inputs` 表示未读输入，`pending_blocks` 指向等待。`items` 不是聊天字符串列表：`input` 用 `request_id` 关联提交，`assistant_message` 展示 `text`，`run` 用 `run_id` 和 `outcome` 表示结局。`input.rejected` 可能没有 Run。`seq / idx` 为已提交位置，`item_id` 是条目身份，`rev` 是该项版本。

`before:null` 表示已到底，禁止传空游标重读。历史代次变化即便 HTTP 200 也要处理 `reset`。清除旧分页和在途详情，重读首屏。`AGENT_NOT_FOUND` 不自动退到主代理；`RUN_NOT_FOUND` 核对是否已回退或目标错误。不要把其他代理的详情拼入当前列表。

## POST /sessions/updates/subscribe

**何时用**：已安装首屏，需要观察后续变化。即使首屏没有条目也可订阅。`session_id`、非空 `observation_cursor` 必填，`agent_id` 同首屏。`Accept: text/event-stream`，请求体仍是 JSON：

```json
{"session_id":"s_123","agent_id":"m","observation_cursor":"obs_1"}
```

**响应**：成功保持 HTTP 200 长连接。先检查状态与媒体类型；拒绝时按 HTTP 错误处理，不把错误 JSON 当 SSE。以空行分帧，忽略 `:` 注释，按顺序拼接多行 `data:`。首帧快照和两次持久更新示意：

```text
event: live_snapshot
data: {"items":[]}

event: update
id: obs_2
data: {"upsert_items":[{"kind":"input","item_id":"i_1","rev":2,"request_id":"input-001","run_id":"r_1","agent_id":"m","input":{"kind":"message","text":"开始"}}]}

event: update
id: obs_3
data: {"upsert_items":[{"kind":"assistant_message","item_id":"i_2","rev":3,"agent_id":"m","run_id":"r_1","text":"完成","replaces":["preview_1"]},{"kind":"run","item_id":"r_1","rev":3,"run_id":"r_1","agent_id":"m","outcome":"completed"}]}

```

| 事件 | 如何处理 | 不能做什么 |
|---|---|---|
| `live_snapshot` | 新连接的预览基线，`items[]` 整体替换，包括空数组 | 用新节点的预览版本与旧连接直接比较 |
| `live` | `agent_id, rev, op`；`put.item` 放完整项，`append` 按 `key, field, offset, text` 追加，`patch` 按 `key, set` 修订 | 追加位置按 Unicode 码点，已裁掉的前缀也计入绝对位置；缺口不能硬拼，应重连取得新预览 |
| `live_remove` | 删除 `item_ids[]` 指定的预览；正式条目 `replaces` 同样抑制迟到预览 | 把预览写成另一份历史 |
| `update` | `snapshot` 整体替换，`upsert_items` 按 `item_id` 和更高 `rev` 更新；`subagent_changes.upsert / remove` 更新目录。未提供的部分保持原状 | **只有此帧有 `id`**。整帧应用或成功交给下游后才确认；不可把 `rev`、`before`、进程游标当成 `id` |
| `reset` | 读 `reason`，关闭旧连接，作废旧状态、预览和游标，重读首屏 | 使用原游标循环连接 |
| `closed` | 只在 `reason:stream_unavailable` 时用最后确认的位置有限重连。`access_revoked` 清理并停发；`protocol_error / storage_corrupted / journal_format_unsupported` 停止并排查 | 把关流当作 Run 成功，或把失权当临时掉线 |

安装首屏时把完整观察状态与 `observation_cursor` 一起保存。首个 `update` 前断开，即使已收到 `live_snapshot`，仍用**首屏游标**。后续只有在整帧 `update` 合并成功时才把保存的位置改为它的 `id`。断线时丢弃半帧，重新核实成员授权、签发业务 JWT 并传回保存的位置。只有游标而没有相应状态时重读首屏。后端做代理时关闭缓冲、对下游慢读实施背压、下游断开或用户撤权时取消上游。只看持久结果的客户端可以不显示预览，不可跳过 `update`。

### 跨连接合并用例

同一目标、同一观察代次内，`live_snapshot.items[].item_id`、`live.op.put.item.item_id`、`live.op.append.key`、`live.op.patch.key` 和 `live_remove.item_ids[]` 使用同一个预览编号空间。正式条目用自己的 `item_id` 标识，通过 `replaces[]` 指出被它接管的**预览编号**，两者不要求相等。

1. 安装首屏或合并正式条目后，从当前持久条目汇总 `replaces[]`。历史页和详情也可能带来新的替换关系。普通断线重连不清空持久条目和替换关系。
2. 收到 `live_snapshot` 先整体替换预览表，再按已接管的编号过滤，最后一次性展示。后续 `live` 命中已接管编号时直接丢弃，不把它报成预览缺口。`live_remove` 只移除预览，不删正式条目。
3. SSE `reset` 或切换目标时才废弃这份观察状态，随新首屏重新建立替换关系。不要跨会话共享编号集合。

**验收输入**：上例 `obs_3` 已应用，正式条目 `i_2` 的 `replaces` 包含 `preview_1`。以 `obs_3` 重连，依次喂入以下两帧：

```text
event: live_snapshot
data: {"items":[{"item_id":"preview_1","agent_id":"m","kind":"assistant_text","text":"旧预览"},{"item_id":"preview_2","agent_id":"m","kind":"assistant_text","text":"下一段"}]}

event: live
data: {"agent_id":"m","rev":1,"op":{"append":{"key":"preview_1","field":"text","offset":3,"text":"迟到"}}}

```

预期 `i_2` 只显示一次，`preview_1` 在两帧后都不可见，`preview_2` 仍保留，持久游标仍为 `obs_3`。不要依赖服务端替客户端过滤重连前的预览。

## POST /sessions/subagents/read

**何时用**：主代理首屏的子代理目录未读完，或产品需要独立查看目录。它列出已派遣实例，不是 `config.subagents` 中的定义。

**请求**：`{"session_id":"s_123","limit":20}`。下一页再带非空 `after`，首屏也可从 `subagents_after` 接续。`limit` 可选，1–100。返回 `{"items":[],"after":null}`；`after:null` 到末页。行中的 `agent_id` 用于打开同会话的独立观察，`parent_call_id` 关联派遣，`result_preview` 只是一段公开预览。

`reset` 后废弃目录游标，从第一页重读。目录变化按 `subagents_rev` 处理，不能只看主代理版本。`AGENT_NOT_FOUND` 时重新确认目标和授权，不把子代理视为另一个产品会话。

## POST /sessions/search

**何时用**：从用户有权阅读的会话中定位正文。请求 `{"session_ids":["s_123"],"query":"检查"}`，需要 1–32 个不同编号。查询最多 128 字符，去两端空白后非空，不区分大小写的字面匹配；空值、重复编号或超限为 `INVALID_ARGUMENT`。

```json
{"hits":[{"session_id":"s_123","run_id":"r_1","item_id":"i_1","kind":"input","snippet":"检查结果","snippet_offset":0,"offset":0,"length":2}]}
```

每会话最近三条命中，每条仅返回首个命中位置。`snippet_offset` 相对片段、`offset` 相对原文，均从零按 Unicode 字符计。按 `run_id / item_id` 跳转后再核验目标。仅搜索未归档会话主代理的已提交公开输入和回答，不搜索会话名、工具、思考和预览。空数组不能证明会话不存在。

## 术语表

- 观察游标：已安装首屏或已应用更新的位置，只能在相同授权目标下续接。
- 预览：可能被覆盖或移除的暂时进展；持久条目是重开时可恢复的正式记录。
