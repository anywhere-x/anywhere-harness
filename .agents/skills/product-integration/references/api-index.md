# Anywhere Harness 产品 API 索引

这里列出 41 个服务、身份与产品业务接口。点用途可到对应接口的说明。按需选择能力，不要求产品实现全部接口。**协议基线：`engine_api_version` 为字符串 `"1"`**，与 SDK 包版本、设备协议版本是三件事。

## 调用约定

1. **服务地址**由服务方提供，保留部署前缀。例如基址 `https://engine.example.invalid/harness` 加 `/sessions/create` 得 `/harness/sessions/create`。远端验证 TLS，拒绝重定向。路径里不拼用户、会话号、工作路径或令牌。
2. **认证**除探活、传输公钥与受限本地注册外，均用 `Authorization: Bearer <产品 JWT>`；只有身份查询也接受专用探测 JWT。[签名和封装](http-api.md)说明如何生成。先完成产品用户或服务账号鉴权。
3. **编码**除标注的文件上传外，POST 使用 `Content-Type: application/json`，UTF-8，字段用 `snake_case`。GET 无正文。成功通常为 2xx 与 JSON；文件读取返回字节，三种订阅或日志请求用 `Accept: text/event-stream`。只解码匹配的响应类型。
4. **身份**调用方提前保存一次意图的编号，保持目标连接。请求、执行、等待、检查点、进程启动、分页游标不是同一个编号。只有特定操作允许原号重试；不要为所有 POST 配置统一重试器。
5. **失败**以[错误码表](api-errors.md)和对应接口说明为准。超时、半帧或无可信回执不等于未执行。产品授权撤销时取消上游、停止交付并清除失权范围的缓存。

## 连接、身份和凭据

| 方法与路径 | 用途 |
|---|---|
| `GET /healthz` | [存活与存储连通](api-identity.md#get-healthz) |
| `GET /readyz` | [判断能否承接业务](api-identity.md#get-readyz) |
| `GET /v1/product-identity` | [核对产品并取得当前版本](api-identity.md#get-v1product-identity) |
| `GET /v1/transport-key` | [获取传输公钥](api-identity.md#get-v1transport-key) |
| `POST /v1/products` | [本机首次注册（有副作用）](api-identity.md#post-v1products) |
| `POST /v1/products/rotate-key` | [主动轮换私钥](api-identity.md#post-v1productsrotate-key) |

## 会话创建与执行

| 方法与路径 | 用途 |
|---|---|
| `POST /sessions/create` | [创建空会话](api-inputs.md#post-sessionscreate) |
| `POST /sessions/inputs/submit` | [提交消息、压缩或配置](api-inputs.md#post-sessionsinputssubmit) |
| `POST /sessions/inputs/read` | [查证原输入的处理状态](api-inputs.md#post-sessionsinputsread) |
| `POST /sessions/inputs/withdraw` | [撤回排队中的输入](api-inputs.md#post-sessionsinputswithdraw) |
| `POST /sessions/stop` | [停止指定主代理执行](api-inputs.md#post-sessionsstop) |
| `POST /sessions/blocks/respond` | [答复审批或等待](api-inputs.md#post-sessionsblocksrespond) |

## 观察与检索

| 方法与路径 | 用途 |
|---|---|
| `POST /sessions/status/read` | [批量补充会话状态](api-observation.md#post-sessionsstatusread) |
| `POST /sessions/timeline/read` | [首屏、翻页、展开详情](api-observation.md#post-sessionstimelineread) |
| `POST /sessions/updates/subscribe` | [从游标订阅变化](api-observation.md#post-sessionsupdatessubscribe) |
| `POST /sessions/subagents/read` | [子代理目录分页](api-observation.md#post-sessionssubagentsread) |
| `POST /sessions/search` | [在给定范围内查正文](api-observation.md#post-sessionssearch) |

## 历史与生命周期

| 方法与路径 | 用途 |
|---|---|
| `POST /sessions/fork` | [复制历史前缀成新分支](api-lifecycle.md#post-sessionsfork) |
| `POST /sessions/rewind` | [改变原会话历史](api-lifecycle.md#post-sessionsrewind) |
| `POST /sessions/archive` | [归档整个会话](api-lifecycle.md#post-sessionsarchive) |
| `POST /sessions/restore` | [恢复归档](api-lifecycle.md#post-sessionsrestore) |
| `POST /sessions/delete` | [按策略永久删除](api-lifecycle.md#post-sessionsdelete) |

## 直接设备操作

| 方法与路径 | 用途 |
|---|---|
| `POST /v1/devices/probe` | [探测连接与能力](api-devices.md#post-v1devicesprobe) |
| `POST /v1/devices/files/list` | [目录列举](api-devices.md#post-v1devicesfileslist) |
| `POST /v1/devices/files/stat` | [核对路径与文件事实](api-devices.md#post-v1devicesfilesstat) |
| `POST /v1/devices/files/read` | [范围下载原始字节](api-devices.md#post-v1devicesfilesread) |
| `POST /v1/devices/files/write` | [发布文件或仅新建](api-devices.md#post-v1devicesfileswrite) |
| `POST /v1/devices/files/mkdir` | [递归建立目录](api-devices.md#post-v1devicesfilesmkdir) |
| `POST /v1/devices/files/move` | [移动或改名](api-devices.md#post-v1devicesfilesmove) |
| `POST /v1/devices/files/delete` | [删除文件或目录树](api-devices.md#post-v1devicesfilesdelete) |
| `POST /v1/devices/exec` | [执行一次前台命令](api-devices.md#post-v1devicesexec) |

## 后台进程

| 方法与路径 | 用途 |
|---|---|
| `POST /v1/sessions/processes/directory` | [登记、历史与补档](api-processes.md#post-v1sessionsprocessesdirectory) |
| `POST /v1/sessions/processes/directory/updates` | [订阅进程目录更新](api-processes.md#post-v1sessionsprocessesdirectoryupdates) |
| `POST /v1/sessions/processes/log` | [读取指定启动的日志](api-processes.md#post-v1sessionsprocesseslog) |
| `POST /v1/sessions/processes/stop` | [停止指定后台进程](api-processes.md#post-v1sessionsprocessesstop) |
| `POST /v1/sessions/processes/abandon` | [仅放弃结果跟踪](api-processes.md#post-v1sessionsprocessesabandon) |

## 子代理控制与受限诊断

| 方法与路径 | 用途 |
|---|---|
| `POST /v1/sessions/subagents/stop` | [停止一个子代理](api-diagnostics.md#post-v1sessionssubagentsstop) |
| `POST /sessions/hooks/diagnostics/read` | [排查同步钩子](api-diagnostics.md#post-sessionshooksdiagnosticsread) |
| `POST /v1/sessions/context` | [查看当前模型请求投影](api-diagnostics.md#post-v1sessionscontext) |
| `POST /v1/sessions/context-entries` | [仅查看活跃上下文消息](api-diagnostics.md#post-v1sessionscontext-entries) |
| `POST /v1/journal` | [查看调试流水](api-diagnostics.md#post-v1journal) |

## 什么不属于这组产品 API

- `/admin` 是引擎管理入口，使用管理员身份。产品调用方不接管管理员登录，不用管理员会话代替产品 JWT。
- `/v1/device-endpoints/connect` 是兼容设备执行端建立反向 WebSocket 的握手地址，不是业务用户订阅入口；`/v1/device-endpoints/dispatch` 只用于引擎内部路由，产品 JWT 不能调用。业务产品从受信设备管理流程取得已注册设备地址与授权材料。
- 会话目录、命名、共享和成员授权是产品自己的数据与路由，参见[联调约定](integration-checks.md)。钩子 URL 同样由产品提供，调用方向是引擎到产品，参见[回调配置](configuration-examples.md)。

## 如何使用随附的字段契约

`schemas/` 提供离线 JSON Schema，使用 Draft 2020-12。外部文件引用按所在文件的相对路径解析；`$schema` 是元规范标识，`$id` 是标识符，不是要调用的服务。注册本地文件后可在校验器中选择 `#/$defs/名称`。一个文件可能含多组定义，不能把根节点当作该文件中的每一种响应。

| 需要检查 | 入口与定义 |
|---|---|
| 产品身份和探测 | [身份](schemas/deployment-identity.schema.json)：`identity_probe_claims / identity_probe_response / product_jwt_claims / transport_discovery` |
| 建会话、消息与配置 | [创建](schemas/create.schema.json)、[输入](schemas/submit.schema.json)：`request / response`；[背景](schemas/background-messages.schema.json) |
| 读取与 SSE | [观察](schemas/observation.schema.json)：`timelineReadRequest / opening / historyPage / runDetail / subscribeRequest / update / liveSnapshot / live / liveRemove / reset / closed`，按具体 `event` 校验 `data` |
| 设备与扩展 | [设备](schemas/devices.schema.json)、[工作空间](schemas/workspaces.schema.json)、[技能](schemas/skill.schema.json)、[MCP](schemas/mcp.schema.json)、[回调](schemas/hook-callback.schema.json) |

字段结构合法不等于已获授权或资源可达；编号关系、状态机、设备能力和输入读入时的有效配置仍由实际服务校验。

## 术语表

- 业务 JWT：认证产品后端的短期凭据。SSE：一次 HTTP 请求中接收连续事件的传输方式。
- JSON Schema：字段类型、必填、组合和枚举等可被程序校验的规则。
