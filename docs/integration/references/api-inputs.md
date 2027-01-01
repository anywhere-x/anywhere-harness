# Anywhere Harness 接口：创建、提交和执行控制

[全部接口](api-index.md) · [HTTP 认证](http-api.md) · [完整配置](request-config.md) · [观察接口](api-observation.md)

所有请求均为 POST JSON，带业务 JWT。下文的编号必须来自同一产品和原引擎连接。产品先校验操作者是否能对目标执行这项操作。会话内的主代理和子代理不是产品成员。

## POST /sessions/create

**用途**：创建持久会话和空闲主代理。不启动模型，不产生首条用户消息。用于新任务或新对话；要带已有历史前缀时另看[分叉](api-lifecycle.md)。

```json
{"request_id":"create-001","main_agent_id":"m","metadata":{"ticket":"T-731"}}
```

| 字段 | 规则 |
|---|---|
| `request_id` | 必填非空字符串，发出前保存。恢复用原编号、原内容和同一产品与引擎绑定，可重新建立 HTTP 连接 |
| `main_agent_id` | 可选，省略取 `m`，后续始终保存响应中的实际值 |
| `metadata` | 可选 JSON 对象，创建后从 `snapshot.metadata` 读取。不是会话名称、授权或模型输入 |
| `messages` | 可选普通历史消息数组。每条仅含 `role`（user、assistant 或 tool）、`content` 和可选附件引用 `attachments`。工具内容作为历史文字处理 |
| `inherit_context` | 可选来源对象。必填同一产品的 `session_id`、`agent_id`。可附 `note` 说明本次用途，`reference_id` 用于在定位信息里标识产品会话，不参与授权 |
| `background_messages` | 可选有序背景，见[背景结构](schemas/background-messages.schema.json)。已有工具调用和结果要配对；不会作为新任务执行 |

三种背景输入只能选一种。使用 `inherit_context` 时由引擎按同一快照读取已提交的活跃上下文和对应卡片位置。若存在位置，引擎写入 `metadata.source_anchor`，调用方不得传入这个键。重试用最初的来源声明，来源必须仍可访问。保留原始工具调用、参数和结果，按[背景导出策略](api-diagnostics.md)处理未闭合调用。默认 `complete`，可在 `inherit_context` 内声明 `incomplete_tools`。不会重新执行工具、复制附件文件或继承权限、环境和私有推理。

```json
{"request_id":"create-002","messages":[{"role":"user","content":"项目使用 Java 17"},{"role":"tool","content":"上次构建失败"}]}
```

```json
{"request_id":"create-003","inherit_context":{"session_id":"s_123","agent_id":"m","note":"仅供独立讨论参考。"}}
```

**成功**：`{"request_id":"create-001","session_id":"s_123","main_agent_id":"m","status":"created"}`。先把产品会话、访问关系与此回执一起保存，再向用户返回。创建成功但产品写库失败时，按[创建意图与崩溃恢复](http-api.md#创建空会话)找回同一会话。

**失败**：`REQUEST_CONFLICT` 查同号内容差异；`INVALID_BACKGROUND` 按 `error.details` 定位缺失或重复的调用结果。不要传 `name`、`title`、`product_code`、消息或 `config`。[字段契约](schemas/create.schema.json)

## POST /sessions/inputs/submit

**用途**：给会话主代理排入消息、压缩指令或单独的配置更新。`session_id` 和 `input` 必填，`request_id` 可由服务生成，但丢回执后将无法按自存编号查证，产品应提前分配。不要传子代理编号来改变接收者。

**首次消息**：[完整请求和密钥封装](http-api.md)。已有配置时，以下为三个互斥的独立请求，不是一个批量数组：

```json
{"session_id":"s_123","request_id":"input-002","input":{"kind":"message","text":"检查这次修改","title":"检查修改","metadata":{"source":"review"}}}
```

```json
{"session_id":"s_123","request_id":"compact-001","input":{"kind":"compact","instruction":"保留未完成事项"}}
```

```json
{"session_id":"s_123","request_id":"config-001","input":{"kind":"config_update"},"config_patch":{"agent":{"budget":{"max_steps":12}}}}
```

- `message.text` 必须是字符串；至少一张图片时可为空白。`title` 是这条消息的展示标题。图片项示意：`{"media_type":"image/png","data":"<标准 Base64>"}`，放入 `input.images`。限 PNG、JPEG、WebP、GIF，最多 10 张，每张解码后最多 20 MiB、合计 50 MiB。需要可用的附件落地设备和相应模型输入能力。不要传 `data:` 前缀。
- `compact.instruction` 可选；压缩不是归档或清除对话。`config_update` 必须另带 `config` 或 `config_patch`。完整配置替换，补丁逐层合并对象、整体替换数组。省略两者不等于取消上一成员的资源权限。
- **成功**：`{"request_id":"input-002","status":"accepted"}`。只说明持久入箱，配置在读入时生效；异步拒绝见 `input.rejected`。`input` 卡有原 `request_id`，跟踪其 `run_id`，不要假设每条输入创建一个新 Run。
- **失败**：`INVALID_CONFIG` 核对模型引用和配置层级；`SESSION_ARCHIVED` 需要另行恢复；`RESULT_UNKNOWN` 不自动重试。同号只在这条会话仍待处理时去重；不要依赖同号更新内容。[字段契约](schemas/submit.schema.json)

## POST /sessions/inputs/read

**用途**：提交后断网、页面重开或等待超时，按原输入编号查证。只读，不会触发重发。

**请求**：`{"session_id":"s_123","request_id":"input-002"}`。两个编号都必填，第二个是原输入请求号，不是创建号或 Run 编号。

**响应**：如 `{"request_id":"input-002","status":"read"}`。`queued` 仍在排队；`read` 已读入但不保证执行成功；`rejected` 同时给 `error_code`；`unknown` 尚不能确定。核对回显编号，再结合观察结果更新本地意图。

**注意**：`unknown`、读取失败或只有首屏未命中都不能证明没有发过。保留未确定状态，不由网关重发原提交。[字段契约](schemas/input-receipt.schema.json)

## POST /sessions/inputs/withdraw

**用途**：只撤回还在队列中的输入。对已经执行的内容，考虑停止或回退，不能把撤回当成撤销外部副作用。

**请求**：`{"session_id":"s_123","input_request_id":"input-002","expected_arrival":7}`。前两项必填。对所见未读卡，带上 `snapshot.queued_inputs` 那一行真实的 `arrival` 正整数，防止误撤后来重用同号的输入。它不是时间戳。

**响应**：`{"input_request_id":"input-002","status":"withdrawn"}`。成功后才恢复草稿。若读入先完成、队列行已被撤回或到达序号不同，`INPUT_NOT_FOUND` 时刷新队列和时间线，不去掉保护条件重试。[字段契约](schemas/withdraw.schema.json)

## POST /sessions/stop

**用途**：中断当前指定的主代理 Run，不删除会话或待处理队列，也不会自动停止所有子代理和后台进程。

**请求**：`{"session_id":"s_123","run_id":"r_01"}`。两项必填。从主代理 `status:"running"` 的快照固定目标编号，避免点击时误停新一轮。

**响应**：`{"run_id":"r_01","status":"accepted"}`，继续观察该轮终态。`not_active` 是正常回执，表示目标已结束或已换轮；不对新的 `run_id` 自动补停。找不到会话时检查原连接和授权。[字段契约](schemas/stop.schema.json)

## POST /sessions/blocks/respond

**用途**：答复仍开放的人工审批或外部工具等待。必须从 `snapshot.pending_blocks` 取得真实 `block_id` 和种类。不能凭界面文案判断谁有权答复，不能用此接口替 AI 审查员作决定。

```json
{"session_id":"s_123","block_id":"b_1","response":{"kind":"approval","decision":"rejected","reason":"本次任务不允许写入"}}
```

`session_id / block_id / response` 必填。人工审批 `decision` 取 `approved` 或 `rejected`，`reason` 可选。交付工具结果用 `{"kind":"tool_result","outcome":"resolved","content":"已核对"}`；取消用 `{"kind":"tool_result","outcome":"cancelled"}`，不带正文。顶层可另带主代理 `config` 或 `config_patch`，不是给被审批工具改参数。

**响应**：`{"block_id":"b_1","status":"recorded"}` 仅说明答复已记录，后续看执行状态。多人同时审批时第一份有效答复生效；`BLOCK_NOT_FOUND` 刷新等待项，不能换目标重试。`INVALID_ARGUMENT` 核对审批主体与答复类型。[字段契约](schemas/respond.schema.json)

## 术语表

- `request_id` 是产品请求编号；`run_id` 是引擎一次执行的身份；`block_id` 定位一个等待项，三者不互换。
- 读入：代理在执行边界接收排队输入；与产品提交成功是两个不同时间点。
