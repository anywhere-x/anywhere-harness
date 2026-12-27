# Anywhere Harness HTTP API：不使用后端 SDK

已有 HTTP 客户端、JSON、JWT 和加密库的服务可以直接接入，不需要 Node、Java SDK 或本机引擎。此处讲的是**产品后端 → 引擎**，与[浏览器 → 产品后端](integration-checks.md)的 `/api/...` 示例不同。产品私钥只在可信后端使用。

下面以一个已有产品、一个引擎服务和一条会话为例。所有示例编号均为占位值，后续请求使用实际回执。逐条接口见 [API 总表](api-index.md)。[身份字段契约](schemas/deployment-identity.schema.json)和[会话字段契约](schemas/submit.schema.json)随本手册提供。

## 1. 连接与认证

从管理员取得受信服务地址、产品编号 `product_id` 和产品 RSA 签名私钥。远端使用经过证书验证的 HTTPS，不跟随重定向，不把凭据放入 URL。不在普通请求、诊断输出或访问日志中回显身份材料。`GET /healthz`、`GET /readyz` 只用于探活与就绪检查。已有产品不需注册，不在登录失败时重注册。

### 首次连接：取当前版本

没有认证和密钥版本时，用产品私钥按 RS256 签发**专用探测 JWT**，请求 `GET /v1/product-identity`。签名头为 `{"alg":"RS256","typ":"JWT"}`，载荷严格为下列六项。时间是 Unix 秒的数字，示例中的时间必须替换为签发时刻及有效期内的过期时刻。`nonce` 使用安全随机字节，至少 128 位，示例实现可用 32 字节，编码为不带 `=` 的 Base64URL。

```json
{
  "iss": "product-demo",
  "purpose": "product_identity_probe",
  "aud": "anywhere-engine:identity-probe",
  "nonce": "<本次随机值的无填充Base64URL>",
  "iat": 1800000000,
  "exp": 1800000060
}
```

```http
GET /v1/product-identity HTTP/1.1
Host: engine.example.invalid
Authorization: Bearer <探测 JWT>
Accept: application/json
```

探测有效期 `0 < exp - iat ≤ 60` 秒。响应中 `product_id` 必须等于预期编号，`probe_nonce` 必须等于刚才的 `nonce`。核对 `engine_api_version`、`supported_transports`、`features` 和身份契约后，取 `product_auth_version`、`product_key_version`。它们是**十进制字符串**，不猜初始值，不用 `product_revision` 替代。身份不符立即停止。

### 每次业务请求：签产品 JWT

同一产品签名私钥，换成业务载荷。有效期 `0 < exp - iat ≤ 300` 秒。下例的两个版本必须用实际探测值替换。不添加 `sub`、`deployment_id`、`purpose`、`nonce` 或自定义用户字段。JWT 库若默认插入 `jti` 等额外字段，关闭该行为。

```json
{
  "iss": "product-demo",
  "aud": "anywhere-engine",
  "product_auth_version": "12",
  "product_key_version": "45",
  "iat": 1800000000,
  "exp": 1800000300
}
```

下文每个业务请求都用 `Authorization: Bearer <本次业务 JWT>`，包括读取、订阅和重连。产品 JWT 只证明产品身份；**产品后端**必须在每次读取、提交、订阅、重连和管理操作前，根据当前操作者在产品中的授权关系解析会话绑定与允许的资源。引擎校验产品边界，不能替产品区分同一产品下的不同成员。客户端传来的编号不是授权，不能直接转发。长连接期间撤权也要立即停止向该成员交付。不能用探测 JWT 调用会话接口，也不能用业务 JWT 代替设备凭证。

## 2. 如何生成模型密钥的 `$enc`

签名私钥和传输公钥用途不同。匿名请求**同一受信引擎**的 `GET /v1/transport-key`，读取 `public_key_pem`、`algorithm`、`transport_key_revision`、`engine_api_version`。验证协议版本，算法必须是 `rsa-oaep-sha256+aes-256-gcm`。从 PEM 得到至少 2048 位 RSA 公钥，核对 `transport_key_revision` 等于 `sha256-spki-der:` 加公钥 SPKI DER 的 SHA-256 小写十六进制摘要。这个摘要用于核对版本，不能替代 HTTPS 服务身份校验。

每个敏感字段独立使用标准加密库，按下列**字节**格式封装。不要把 Base64 字符串逐段拼接，也不要直接用 RSA 加密整个配置。

```text
magic       = 0x41 0x48 0x32 0x00             # 四个字节，末尾为零字节
key         = 安全随机 32 字节
iv          = 安全随机 12 字节
wrappedKey  = RSA-OAEP(传输公钥, key, SHA-256, MGF1-SHA-256, 空标签)
body, tag   = AES-256-GCM(key, iv, 明文的 UTF-8 字节, AAD=magic, tag=16 字节)
$enc        = Base64URL无填充(magic || wrappedKey || iv || body || tag)
```

字段值为 `{"$enc":"<上一步结果>"}`。若库已经返回 `body || tag`，不要再追加一次标签。公钥可公开，产品私钥、模型密钥、设备令牌和临时对称密钥不能进入日志。可以用[独立联调程序](../scripts/verify-http.mjs)对照签名、封装和 HTTP 调用。

## 3. 创建、提交、查证

### 创建空会话

**发请求前先保存创建意图。** 产品在自己的持久存储中记录操作者与业务对象、产品身份、目标引擎连接编号、唯一 `request_id` 以及可重建相同请求体的受保护数据。不要把私钥或 JWT 写入意图。记录成功后才调用引擎。

```http
POST /sessions/create HTTP/1.1
Host: engine.example.invalid
Authorization: Bearer <业务 JWT>
Content-Type: application/json
Accept: application/json

{"request_id":"create-001"}
```

```json
{"request_id":"create-001","status":"created","session_id":"s_123","main_agent_id":"m"}
```

核对回执中的请求编号，在产品事务中保存会话绑定和访问关系并标记创建意图完成，最后才向调用方返回。名称只由产品管理；创建接口不接收 `name` 或 `title`。创建本身不启动任务。

若引擎已成功、产品却在保存绑定前退出，重启时扫描未完成意图，重新核实操作者权限，向**同一引擎服务、同一认证产品**发送同号同内容的创建请求。可以使用新的 HTTP 连接和新签的业务 JWT；“原连接”指保存的业务绑定，不是原 TCP 连接。用唯一约束让并发恢复只写一条产品绑定。不从当前默认引擎重新选目标。

恢复依赖该请求的创建事实，不取决于 JWT 有效期；协议没有承诺按固定天数保留可重放的创建回执。目标归档、已清理或返回冲突时停止自动恢复，核对原意图和生命周期，不凭空补建。**此恢复方法不能用于重发消息**。

### 首次输入

以下 POST 均使用上面的业务认证及 JSON 头。`POST /sessions/inputs/submit` 的请求体示例：

```json
{
  "session_id": "s_123",
  "request_id": "input-001",
  "input": {"kind": "message", "text": "请总结本次检查结果。"},
  "config": {
    "agent": {"model_policy": {"model_id": "chat"}},
    "models": [{"id": "chat", "provider": "openai-responses", "name": "example-model",
      "base_url": "https://model.example.invalid/v1", "api_key": {"$enc": "<封装结果>"}}],
    "permission": {"preset": "readonly"}
  }
}
```

替换示例模型端点、名称、封存值和请求编号。省略 `tools` 使用该角色的内置全集；需要收窄时用 `tools` 内置工具选择（省略或写字面量 `"all"` 为全集；空数组 `[]` 不装载任何内置工具；纯 `!` 排除数组如 `["!Bash"]` 为全集减排除项；纯正项数组为精确集合）。成功回执 `{"request_id":"input-001","status":"accepted"}` 只表示入箱。后续消息可沿用已生效且当前操作者有权使用的配置，或按[配置规则](request-config.md)选择完整 `config` 或递归 `config_patch`。两者互斥。

### 提交丢回执

`POST /sessions/inputs/read` 发送 `{"session_id":"s_123","request_id":"input-001"}`。返回同一 `request_id` 和 `status`：`queued` 已排队、`read` 已读入、`rejected` 已拒绝并带 `error_code`、`unknown` 仍未确定。**不要自动重发输入**。只有待处理期间同号才去重，读入或撤回后同号仍可再次入箱。结合下节时间线核对 `input` 或 `input.rejected`。

## 4. 读取状态、历史和实时进展

| 请求路径（POST） | 请求体示例 | 响应及用法 |
|---|---|---|
| `/sessions/status/read` | `{"session_ids":["s_123"]}` | `items[]` 逐项返回 `ok` 或 `not_found`。只补充产品已知且获授权的编号，每批最多 200 个，不枚举用户会话 |
| `/sessions/timeline/read` 首屏 | `{"session_id":"s_123","agent_id":"m","limit":20,"expand_recent":1}` | `snapshot`、`items`、`before`、`observation_cursor` 对齐同一位置；可有 `complete_run_ids` |
| `/sessions/timeline/read` 向前翻页 | `{"session_id":"s_123","agent_id":"m","before":"<上一页的 before>","limit":20}` | `items, before`，`before: null` 到头。若返回 `reset`，重读首屏 |
| `/sessions/timeline/read` 单轮详情 | `{"session_id":"s_123","agent_id":"m","run_id":"r_1"}` | `run, items`，不带 `before`、`limit`、`expand_recent`；校验目标和版本 |
| `/sessions/search` | `{"session_ids":["s_123"],"query":"检查"}` | `hits[]` 返回公开正文命中；每批 1 至 32 个不同编号，不用于查会话名 |

订阅使用支持流式响应的 HTTP 客户端，**POST** 到同一会话、同一代理，正文传首屏或已应用的更新游标。不是 GET `EventSource`，也不是在 URL 中拼参数。

```http
POST /sessions/updates/subscribe HTTP/1.1
Host: engine.example.invalid
Authorization: Bearer <业务 JWT>
Content-Type: application/json
Accept: text/event-stream

{"session_id":"s_123","agent_id":"m","observation_cursor":"<首屏返回的原始游标>"}
```

响应应为 HTTP 200、`Content-Type: text/event-stream`。下面是帧格式示意，示例 `id` 不可用于真实续接：

```text
event: live_snapshot
data: {"items":[]}

event: update
id: obs_43
data: {"upsert_items":[{"item_id":"i_2","rev":43,"kind":"assistant_message","agent_id":"m","run_id":"r_1","text":"检查完成。"}]}

```

- UTF-8 增量解码，以空行分帧；网络分块不是帧边界。忽略注释心跳，多行 `data:` 用换行拼接后解析 JSON。断开时丢弃未完成的帧。
- `update` 是唯一携带 `id` 的事件。`snapshot` 整体替换，`upsert_items` 以 `item_id` 和更高的 `rev` 合并，同时处理子代理目录变化。整帧应用成功才保存 `id`。输入卡用 `request_id` 对应提交，按 `run_id` 跟踪执行卡 `outcome`，不拿流断开或 `accepted` 当完成。
- `live_snapshot` 替换预览，`live` 修改预览，`live_remove` 删除预览。正式条目的 `replaces` 使对应预览失效。预览不推进恢复位置。重连首帧也要先按当前正式条目的 `replaces` 过滤再显示，见[跨连接合并用例](api-observation.md#跨连接合并用例)。只做转发时保留事件名、数据和原始 `id`，由前端处理合并。
- 断网或 `closed.reason=stream_unavailable` 时有限退避，重新校验权限，签发新的业务 JWT，并传最后确认的游标：首次 `update` 前用安装首屏时保存的 `observation_cursor`，之后用最近完整应用的 `update.id`。`reset` 废弃旧游标、历史请求与预览，重读首屏。`access_revoked` 等其他关闭原因停止重连。产品用户被撤权时，产品也要主动停止交付并关闭上游。

详见[观察协议与完整帧](api-observation.md)。不需要实时进展的任务可以仅按需读取状态和持久时间线；不要靠固定等待时间推断执行结束。

## 5. 交互与生命周期

以下路径均为 POST，每条请求还要带 `session_id`。本表省略的身份取自对应的队列行、执行卡或开放等待，不能根据文案计算。

| 路径 | 其他请求字段示例 | 回执 |
|---|---|---|
| `/sessions/inputs/withdraw` | `{"input_request_id":"input-001","expected_arrival":7}` | `withdrawn`；用未读行实际的 `arrival` |
| `/sessions/stop` | `{"run_id":"r_1"}` | `accepted` 或 `not_active` |
| `/sessions/blocks/respond` | `{"block_id":"b_1","response":{"kind":"approval","decision":"approved"}}` | `recorded`；拒绝用 `rejected`，AI 审查不走人工答复 |
| `/sessions/blocks/respond` | `{"block_id":"b_2","response":{"kind":"tool_result","outcome":"resolved","content":"已核对"}}` | `recorded`；取消时仅传 `kind`、`outcome:"cancelled"` 作为 `response` |
| `/sessions/fork` | `{"request_id":"fork-001","checkpoint_id":"<fork_checkpoint_id>"}` | `created`，另存新会话的绑定 |
| `/sessions/rewind` | `{"request_id":"rewind-001","checkpoint_id":"<rewind_checkpoint_id>"}` | `rewound`，原会话不变，重建观察 |
| `/sessions/archive` | `{"request_id":"archive-001","close_active":false}` | `archived`；遇阻处理 `ARCHIVE_BLOCKED`，不擅自强制收尾 |
| `/sessions/restore` | `{"request_id":"restore-001"}` | `restored` |
| `/sessions/delete` | `{"request_id":"delete-001"}` | `deleted`；仅在部署允许、目标已归档且获得明确授权时使用，影响所有成员 |

### 子代理和回调诊断

| POST 路径 | 完整请求体示例 | 结果 |
|---|---|---|
| `/sessions/subagents/read` | `{"session_id":"s_123","limit":20}` | `items` 和 `after`；下一页带上非空 `after`，收到 `reset` 重读第一页 |
| `/v1/sessions/subagents/stop` | `{"session_id":"s_123","agent_id":"child-1"}` | `status: stopping` 表示已受理；主代理停止用 `/sessions/stop` |
| `/sessions/hooks/diagnostics/read` | `{"session_id":"s_123","agent_id":"m"}` | 指定目标的 `hook_diagnostics`；由产品限制诊断访问 |

## 6. 失败时读什么

`/sessions/...` 的错误体如 `{"error":{"code":"INVALID_ARGUMENT","message":"..."}}`，可含 `error.details`。`/v1/...` 使用 `{"error":"UNAUTHORIZED","detail":"..."}` 等结构。分支读结构化错误码，不解析文本；网络超时和无法验证的响应不能当作未执行。401、403 先核对当前连接和授权，不自动注册或重放写入。[错误码](api-errors.md) · [恢复规则](errors-and-reliability.md)

## 术语表

| 术语 | 含义 |
|---|---|
| 探测 JWT / 业务 JWT | 只读发现当前产品版本的凭证 / 实际会话请求的凭证 |
| `wrappedKey` / AAD | 由引擎传输公钥封装的临时密钥 / 参与认证但不作为密文正文的附加数据 |
| SSE 游标 | 已应用的持久更新位置，原样传回，不解析或自行递增 |
