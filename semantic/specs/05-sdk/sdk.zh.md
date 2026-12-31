# 会话与消息入口

[English](sdk.md) | 中文

本章属于[服务接口规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="sessions-and-the-message-entry-1"></a>

## 会话与消息入口

产品经入口做六件事：新建会话、发消息、撤回、停止、放弃后台进程、归档。每个入口收“调用方标识 + 请求编号”做幂等。

- **SK-01** 新建会话（创建）：只建主代理——写第一行 `session.created`，收件箱为空、不唤醒、不产生执行。产品给主代理编号（选填，缺省 `m`），可选声明会话元数据 `metadata`（地基 V-25）以及背景消息数组 `background_messages`（地基 F-09），会话元数据只保存在创建行外层并折叠到 View Agent，不进入模型；背景只保存在该创建行的 `messages` 并逐条展开，不复制来源流水、不出历史时间线卡片，不成为一次用户任务。**建会话不带当前任务、图片输入或配置**：任务正文与图片一律走 SK-03 的 `/sessions/inputs/submit`，配置的生效点同样是那条消息（CF-02）。首次创建由引擎分配会话编号。引擎按认证产品和请求编号定位已提交的创建（RQ-02），并核对目标主代理编号、规范化背景与会话元数据。同内容返回原 `created` 回执，异内容返回 `REQUEST_CONFLICT`。会话元数据省略或 `null` 等价，空对象保留；背景省略、`null` 与空数组等价。新会话即使已有背景，在第一条任务到达前也没有输入卡、不进入执行。非法背景必须在创建前按 `INVALID_BACKGROUND` 拒绝，不留下部分流水；整体请求按 SK-10 的普通产品 JSON 规则处理。
- **SK-02** 新建会话（分叉）：产品给来源会话、引擎声明的检查点和请求编号。引擎复制会话前缀并创建独立会话，保留历史子代理来源。同号同目标重试返回原会话（F-07、F-10 至 F-13）。
- **SK-03** 通过 `POST /sessions/inputs/submit` 向指定会话提交输入。引擎按认证的产品与会话找到主代理并在受理事务中复验授权。消息正文、图片、标题和元数据写在类别为 `message` 的 `input` 对象中，主动压缩选用类别 `compact`，独立配置变更选用类别 `config_update`。消息元数据是产品自定义 JSON 对象（IB-12）。引擎按 M-09 原样将消息正文放入模型的用户包裹。需要区分字面输入与产品生成的 XML 时，由产品后端在提交时编码。成功返回 `accepted` 和原请求编号，表示已经持久入箱。同号只在该会话仍待处理的产品输入中查重。待处理同号提交返回原受理结果。读入或撤回后，同号提交会创建具有独立入箱来源键的新输入。历史折叠按唤醒输入的流水坐标选卡（SV-02）。回执丢失时产品沿原请求编号读取首屏与 SSE。
- **SK-04** 撤回与读入在同一会话的写事务中互斥（IB-07）。`/sessions/inputs/withdraw` 要求 `session_id` 和 `input_request_id`，可携带来自观察的到达序号 `expected_arrival`。对未读输入卡发起撤回时，产品必须带该卡的到达序号。引擎在授权会话的收件箱内按原请求编号匹配产品输入，并在同一事务匹配给定的到达序号，删除后在同一事务推进观察版本，回执含 `input_request_id` 和 `status=withdrawn`。待处理的旧格式产品输入沿用原请求编号。目标已读入、已撤回、编号未知或到达序号不符均返回 `INPUT_NOT_FOUND`。撤回无需租约，也不写流水。
- **SK-05** 停止主代理：产品给会话编号和从观察取得的 Run 编号。入口在同一事务检查目标仍为活跃 Run、收回租约并写入停止终态（S-05），返回 `accepted`。目标已结案或已切到其他 Run 时返回 `not_active`；重复提交同一 Run 不重复收尾。已派出的子代理继续执行（S-06），结果正常投递，被中断或失败的主代理只由用户消息重新唤醒（D-07）。**显式停止单个子代理**使用 `/v1/sessions/subagents/stop`。入口写入声明 `stopped_by=user` 的停止投递并返回 `stopping`，投递生效时按 O-04 收尾。投递身份关联当时的子代理 Run；目标已空闲时只消费投递。执行卡、状态原因和中断提醒记录实际发起方（S-05）。主代理编号传到子代理入口时返回 `NOT_A_SUBAGENT`。
- **SK-06** 放弃后台进程：按 BP-05 只删登记行，不停设备上的进程。会话里任何代理的后台进程都由主代理的用户放弃。
- **SK-07** 会话归档、恢复和永久删除使用 `/sessions/archive`、`/sessions/restore`、`/sessions/delete`，请求包含 `session_id` 和 `request_id`，成功回执回显这两个标识及 `status`。归档可选严格布尔 `close_active`，默认 false 检查归档前提，被阻塞时以 `ARCHIVE_BLOCKED` 返回会话活动状态、待答复数及排队输入数。true 按 AR-15 原子收尾。归档期限取部署 `server.archive_retention_s`，默认 604800 秒。归档同号同模式和恢复同号确认原回执。永久删除要求部署明确开启 `server.allow_archive_delete`（默认 false），未开启返回 `ARCHIVE_DELETE_DISABLED`，热会话返回 `SESSION_NOT_ARCHIVED`。永久删除后的新请求或重试返回 `SESSION_NOT_FOUND`。所有生命周期操作在同一会话锁内串行裁定。
- **SK-08** 产品答复按 `session_id` 和 `block_id` 定位已授权会话内开放的待答复事项。审批声明 `approval`（SV-06），工具答复声明 `tool_result`，结论为 `resolved`（须带正文）或 `cancelled`。主代理的答复可附互斥的 `config` 或 `config_patch`（CF-01、CF-07），与关闭事项同事务把独立配置更新送入收件箱。子代理答复不得附会话配置。入口校验或事务失败不关闭事项。配置按 CF-02 至 CF-06 在下一步前读入，当前步及已冻结审批沿用原配置，答复正文不包含配置。首份有效答复与关闭事项同事务生效，返回 `recorded` 并回显 `block_id`。已关闭或不存在返回 `BLOCK_NOT_FOUND`，种类或结论不符返回 `INVALID_ARGUMENT`。工具答复正文作为该步的工具结果，随后按 W-02 推进（D-04、D-05、A-08）。
- **SK-09** 身份来自产品 JWT，不来自请求体。引擎隔离产品租户，RS256 JWT以iss=product_id、anywhere-engine audience、auth/key双版本及最长300秒有效期声明产品，不带用户sub或deployment_id；当前enabled、公钥和双版本都需验证（DI-03）。真实principal进入创建、发送、分叉受理事务；body.caller不是凭据。POST /v1/products仅由auth.allow_product_registration=true明确开放，要求监听地址和真实transport peer均回环，无口令或HTTPS要求；false默认404、管理员另行认证。有效凭据正常启动复用，丢响应可原ID再注册轮换key，disabled不被启用（CF-16）。匿名health/readiness/transport-key不授业务权；product-identity只读probe不产生业务principal。设备是受控执行端；产品宿主只可按 DE-01 用正常产品 JWT 建立专用反向 WS 通道，不因此取得其他产品业务 API 调用权。设备 token 仍仅用于引擎向设备发操作请求的逐请求授权，endpoint 和路由凭证均不得替代它。
- **SK-10** 普通产品 JSON 请求不设传输字节上限，不得仅因请求体超过固定字节数而拒绝；上下文限额在入模型与压缩阶段按当前配置控制。图片、文件上传和管理 API 继续执行各自契约明确的大小上限与错误规则（SK-11、DO-07、管理契约 `contracts/admin.schema.json`）；时间线等读接口的分页参数仍受显式上限约束，超限按 `INVALID_ARGUMENT` 拒绝。
- **SK-12** 接口不用 URL 参数：会话编号、代理编号、进程编号、设备定义、分页游标、阻塞编号这类内容一律走请求体（body），**不得**出现在路径段或查询参数里；路径只由资源名与动作名组成（如 `/sessions/inputs/submit`、`/v1/devices/files/read`）。因此**读接口同样用 `POST`**：时间线、事件流、进程日志都收 body，响应体照旧是 JSON 或事件流。理由：URI 进访问日志、反向代理缓存、浏览器历史与错误上报，路径段与查询串既不能加密也不能脱敏——凡是"在操作谁、拿什么凭证"的信息都只进 body。无操作参数的 `GET /healthz`、`GET /readyz`、`GET /v1/transport-key`、`GET /v1/product-identity` 不受此限；专用 `GET /v1/device-endpoints/connect` 只升级 WS、不得带 query，认证与设备声明仅按 DE-01 进入首帧 hello。身份确认与专用 probe 的凭证仍只走 Authorization 头，不把产品或 nonce 放进 URI。`GET /admin` 是无参数管理页面，不是会话或设备读取入口，其管理 API 仍按独立契约认证并以 POST body 携带操作参数。

- **SK-13** 运维就绪入口 `GET /readyz` 匿名、无参数，不写执行事实。数据库、实时基础设施、启动恢复屏障、巡检与部署必配项全部就绪且节点未排空时返回 200，否则返回 503。`checks.recovery` 报告启动恢复屏障是否开放。仅使用到期竞争的部署没有撤销前置步骤。集群必配项包括 PostgreSQL 或 MySQL、Redis、持久传输密钥、主密钥环、明确关闭产品注册和禁止本机设备。只回显条件是否满足，不回显值。`checks.mode_guard` 在提供部署 guard 时报告实际持有状态，`false` 表示该项未就绪。真实 `cluster` 与可信嵌入宿主未提供 guard 时该字段为 `null`，不参与就绪判定（N-12）。响应带推进线程数、巡检轮数与失败数、提示/通知丢弃数、投递积压与到期延迟、连接池使用量等聚合诊断，不包含会话内容或凭证。巡检超过 30 秒未完成一轮视为未就绪；数据库就绪探针有 2 秒总预算、独立于业务连接池，同一存储实例至多一个在途探针，超时关闭探针连接而不留下后台查询。排空在停止接收新请求前置上；已排空跳过外部探测，探测结束后再次核对排空标记，不强收其他节点租约。`/healthz` 保留存活与真实数据库 `SELECT 1` 检查，不能无条件返回健康；SQLite 连接锁准入预算为 100ms，争锁超时即不健康。PostgreSQL 和 MySQL 使用独立的有界探针连接，沿用 2 秒总预算及单在途门控。负载均衡使用 `/readyz`。启动阶段、维护慢阶段及 SQLite 慢语句的诊断只记录阶段名、耗时、锁等待、执行耗时、计数和异常类型，不输出 SQL、参数、身份、业务正文或配置值。

- **SK-14** `submitSessionInput` 按现行提交 Schema 校验实际发送的独立 JSON 副本，覆盖完整配置、配置补丁和输入。非标准 JSON、未知字段、畸形信封及封闭敏感位置明文在发出请求前拒绝。错误包含静态字段位置和校验类别。SDK 原样发送通过校验的声明，由引擎解释缺省值、解析权限和资源、验证密文并提交。

请求配置中的 `permission.preset` 是引擎已声明预设的引用，`permission.name` 是产品透传回显标记；完整权限与子代理片段使用同一分工。产品不得为了消除配置错误而剥掉引用或权限对象，SDK 和配置读面也不得因元数据不参与权限计算而删除它们；语义统一见工具与权限规范 PM-25、PM-26、PM-28，状态摘要见 SV-09。

<a id="interface-coverage-list"></a>

## 接口覆盖清单

实现与机器契约一一对应（多或少都失败：`semantic/checks/openapi.mjs` 比对目录与 SDK 的表、规范路由表与 `openapi.json`，Rust 路由及其抛出的码由引擎自己的测试钉住）。这里按人人可读的形式逐条列全会话类路由。所有标识符都在请求体里（SK-12），路径只有资源名与动作名；读接口也是 `POST`。产品直接操作设备的路由列在[设备操作入口](./devices.zh.md)。

| 路由 | 方法 | 做什么 | 请求体与拒绝条件 |
|---|---|---|---|
| `/sessions/create` | POST | 建会话（SK-01） | `request_id` 必填，`main_agent_id` 选填，缺省 `m`。可带背景和元数据。同号同内容返回原创建回执，异内容返回 `REQUEST_CONFLICT`。 |
| `/sessions/inputs/submit` | POST | 提交会话输入（SK-03） | 必填 `session_id` 和 `input`。可选 `request_id`，可声明完整 `config` 或 `config_patch`。图片继续执行 SK-11 的上限 |
| `/sessions/inputs/read` | POST | 按原编号读取输入结果（SK-03、V-26） | 使用 `session_id` 和原 `request_id` 读取当前有效的收件箱或结果视图。结果为 `queued`、`read`、`rejected` 或 `unknown`，拒绝携带 `error_code`。查询和提交分别寻址，查询不推进观察游标。 |
| `/sessions/inputs/withdraw` | POST | 撤回同代待处理输入（SK-04） | `session_id`、`input_request_id` 必填。可选 `expected_arrival` 指定输入的到达序号。成功返回 `withdrawn`，目标缺失或序号不符返回 `INPUT_NOT_FOUND` |
| `/sessions/stop` | POST | 停止主代理指定 Run（SK-05） | `session_id`、`run_id` 必填。返回 `accepted` 或 `not_active`，并回显目标 `run_id`。 |
| `/sessions/fork` | POST | 从检查点分叉（SK-02） | 必填来源 `session_id`、`checkpoint_id`、`request_id`。返回目标会话和主代理编号。 |
| `/sessions/rewind` | POST | 回退到检查点（RW 系列） | 必填 `session_id`、`checkpoint_id`、`request_id`。新回退要求会话空闲且无有效租约、排队输入或待答复事项。返回 `rewound`、会话及原请求编号。同号同检查点返回原成功结果，异内容返回 `REQUEST_CONFLICT`。 |
| `/sessions/archive` | POST | 归档（SK-07） | 必填 `session_id`、`request_id`。选填严格布尔 `close_active`。被阻塞时返回结构化 `error.details`。 |
| `/sessions/restore` | POST | 恢复归档会话（AR-08） | `session_id` 和 `request_id` 必填。同号重试确认原恢复回执。 |
| `/sessions/delete` | POST | 永久删除归档会话（SK-07） | 必填 `session_id`、`request_id`。按部署删除策略校验。 |
| `/sessions/blocks/respond` | POST | 答复开放事项（SK-08、SV-06） | `session_id`、`block_id`、`response` 必填。主代理可附 `config` 或 `config_patch`。返回 `recorded`，已关闭或不存在返回 `BLOCK_NOT_FOUND`。 |
| `/v1/sessions/processes/abandon` | POST | 放弃后台进程（SK-06、BP-05） | `session_id` 必填，`processes` 数组每项 `{agent_id, process_id}` 必填非空；只删登记行、不停设备进程 |
| `/sessions/hooks/diagnostics/read` | POST | 单机同步钩子诊断（HK-06） | `session_id` 与 `agent_id` 必填 |
| `/v1/sessions/subagents/stop` | POST | 停止一个子代理（S-06 的单目标版本，SK-05） | `session_id`、`agent_id` 必填；目标不存在或不在会话里 `AGENT_NOT_FOUND`；编号是主代理 `NOT_A_SUBAGENT`（主代理走 `/sessions/stop`，两者收尾面不同）；只写一条停止投递就返回 `{"status": "stopping", "agent_id": …}`，真的收尾在投递生效那一刻，进度看视图 |
| `/v1/sessions/context` | POST | 模型上下文（SV-01，调试用） | `session_id`、`agent_id` 必填；代理不在 `AGENT_NOT_FOUND` |
| `/v1/sessions/context-entries` | POST | 开发者上下文读面：同一授权快照里会话的完整活跃消息（SV-01、SV-14，供侧聊复制背景） | `session_id`、`agent_id` 必填；按模型上下文顺序返回活跃消息及可选 `source_anchor`，不含系统提示词，不读原始流水；与 `/v1/sessions/context` 一致，不应用 CF-30（仅保留已生效的 CF-29 工具返回脱敏），由产品自管开发者访问授权，引擎不增加角色概念或接口参数；代理不在 `AGENT_NOT_FOUND` |
| `/v1/sessions/processes/directory` | POST | 后台进程目录首屏、分页和补档（DO-12） | `session_id` 必填，`before` 与 `observation_cursor` 任选其一或省略 |
| `/v1/sessions/processes/directory/updates` | POST | 后台进程目录增量事件流（DO-12） | `session_id` 和 `observation_cursor` 必填 |
| `/v1/sessions/processes/stop` | POST | 停设备上的进程（BP-06） | `session_id`、`agent_id`、`process_id` 必填 |
| `/v1/sessions/processes/log` | POST | 进程日志流（DO-13） | `session_id`、`agent_id`、`process_id` 必填，`offset` 选填；响应是事件流 |
| `/v1/journal` | POST | Debug 原始流水分页展示（J-01、J-02、SV-01 独立例外） | `session_id`、`agent_id` 必填；按产品归属校验，目标不在 `AGENT_NOT_FOUND`；`limit` 正整数缺省100上限500、`before_seq` 可选正整数，否则 `INVALID_ARGUMENT`；SQL限量读取，普通读面不使用 |
| `/sessions/search` | POST | 按清单查找公开对话正文（SV-02） | `session_ids` 和 `query` 必填，返回命中片段和原文位置。 |
| `/sessions/timeline/read` | POST | 首屏、按执行分页与执行详情（SV-01、SV-02） | `session_id` 必填，`agent_id` 缺省时选择主代理。带原 `before` 翻页，带 `run_id` 读取完整执行。 |
| `/sessions/subagents/read` | POST | 分页读取会话的直属子代理目录（SV-10、V-26） | `session_id` 必填；`after` 从首屏的 `subagents_after` 续读，`limit` 缺省 64、上限 100；游标绑定产品、会话、主代理和历史代次，回退或归档恢复后重读第一页 |
| `/sessions/updates/subscribe` | POST | 会话观察事件流 SSE：`update` 快照与改动条目，以及 `live` 实时进展（SV-03、SV-07、SV-09..SV-13） | `session_id` 与目标首屏的 `observation_cursor` 必填，`agent_id` 选填（省略选主代理）；响应是事件流（`update`、`live_snapshot`、`live`、`live_remove`、`reset`、`closed`）；重连在请求体里传回同一目标最后确认的游标；代理不在按 JSON 400 拒（`AGENT_NOT_FOUND`），不变成事件流 |
| `/sessions/status/read` | POST | 侧栏用的批量会话状态（SV-01） | `session_ids` 必填，最多 200 项，去重保序，空数组合法；每项返回 `ok` 或 `not_found`，不可访问的会话返回 `not_found`；活跃会话的 `summary` 与主代理首屏和订阅使用同一观察版本 |
| `/v1/products` | POST | 产品注册（CF-16） | 仅 `auth.allow_product_registration=true` 明确开放，监听地址与真实 transport peer 均须回环；默认关闭返回 404。新编号创建产品；丢响应后可用原编号再注册，只轮换 key/revision，保留产品名称、status/auth 及历史，disabled 不被启用；返回本次生成的私钥（SK-09、DI-04） |
| `/v1/products/rotate-key` | POST | 轮换产品密钥对（CF-16） | 必须带产品 JWT（旧私钥签的）；旧私钥立即失效 |
| `/v1/transport-key` | GET | 传输公钥（CF-17） | 匿名；产品用它加密配置里的敏感值（`$enc`） |
| `/readyz` | GET | 就绪与聚合运行诊断（SK-13） | 匿名；依赖、巡检、集群配置齐全且未排空时 200，否则 503；不返回凭证或会话内容 |
| `/healthz` | GET | 存活 + 存储连通 + 组件类型 | 匿名；数据库连不上回 503（`ok=false`），完整流量门禁使用 `/readyz` |

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 产品面请求没带 JWT 或验签失败 | 拒绝 401 `UNAUTHORIZED` | SK-09、CF-16 |
| 轮换后用旧私钥签的 JWT | 拒绝 401（旧私钥立即失效） | CF-16 |
| 云端关闭产品注册 | 默认false返回404；true仅回环宿主和真实回环peer开放 | CF-16 |
| 请求体伪造 `caller` | 无效：会话编号仍按密钥认定的调用方推导 | SK-09 |
| 同一请求编号重发创建会话 | 落到同一会话，不建第二个 | SK-01、RQ-02 |
| 同一请求编号、内容不同 | 拒绝 | SK-01、RQ-02 |
| 提交输入到未知会话或其他产品的会话 | 返回 `SESSION_NOT_FOUND` | SK-03、SK-09 |
| 提交输入到所属产品的归档会话 | 返回 `SESSION_ARCHIVED`。受理事务复验会话状态 | SK-03、AR-01 |
| 撤回已读入的消息 | 拒绝（来源键已在流水） | SK-04、IB-07 |
| 延迟撤回期间出现同号新输入 | 旧到达序号返回 `INPUT_NOT_FOUND`，新输入仍在收件箱 | SK-04、IB-07 |
| 停止已结束的主代理 Run | 返回 `not_active`，保持当前会话和后续 Run | SK-05、S-05 |
| 停止不存在或属于其他产品的会话 | 返回 `SESSION_NOT_FOUND` | SK-05 |
| 停止一个子代理 | 只写一条停止投递，返回 `stopping`；目标已空闲时生效即删投递，调用方看到的仍是 `stopping` | SK-05、O-04 |
| 拿主代理编号去停子代理 | 拒绝，错误码 `NOT_A_SUBAGENT`（主代理走 `/sessions/stop`） | SK-05 |
| 归档时有子代理在跑 | 拒绝，列出运行中的代理 | SK-07、AR-01 |
| 同一个阻塞重复答复 | 返回 `BLOCK_NOT_FOUND`，不写第二行 | SK-08、地基 D-05 |
| 答复一个不存在的阻塞编号 | 返回 `BLOCK_NOT_FOUND`，不写行 | SK-08 |
| 答复时给的结论不在封闭集合里 | 拒绝，错误码 `INVALID_ARGUMENT`，不写行 | SK-08、地基 A-08 |
| 节点缺少集群密钥、实时通道故障或进入排空 | 就绪检查返回 503；排空期间开始或结束探测均不得宣称就绪 | SK-13 |
| 数据库探针遇到表锁、无响应连接或挂起 DNS | 在预算内失败且不占业务连接；并发或重复探测不累积挂起工作，故障解除后恢复 | SK-13 |
| 纯文字模型接收合法用户图片 | 正常接收与物化附件，模型投影显示能力不足，不拒绝用户消息 | SK-11、M-06 |
| SDK 收到未知配置字段、错误类型或明文密钥 | 网络发送前拒绝，错误只含脱敏位置与类别；引擎直接入界也按同一结构契约拒绝 | SK-14 |
| SDK 收到合法加密配置或需要引擎裁决的声明 | 原样发送且不填默认，权限、资源与密文内容仍由引擎裁决 | SK-14、CF-17、CF-23、PM-28 |

`POST /sessions/create` 使用下一代创建契约。请求以 `main_agent_id` 指定主代理，省略时取 `m`。按认证产品处理创建重试，同号同内容返回 HTTP 200 和同形 `created` 回执，同号异内容返回 HTTP 409 `REQUEST_CONFLICT`。公开背景结构和工具批次配对由[创建会话 Schema](contracts/next-design-schemas/sessions/create.schema.json)及[背景消息](../01-foundation/contracts/background-messages.schema.json)定义，非法背景返回 `INVALID_BACKGROUND` 及定位信息。

<a id="key-trade-offs"></a>

## 关键取舍

- **SK-11** 发消息（`/sessions/inputs/submit`）在类别为 `message` 的 `input` 对象中可带 `images` 数组（每项 `{media_type, data}`：MIME 类型 + base64 数据）。校验：类型白名单（png/jpeg/webp/gif）、至多 10 张、单张 ≤ 20MB、总量 ≤ 50MB；不合法按 `INVALID_ARGUMENT` 拒绝。通过后引擎把 base64 **物化到当前设备**的媒体目录（数据根的 `media/`，DV-20；写盘），消息带 `Attachment` 引用进上下文——base64 不落流水、不进消息正文（M-06）。物化失败时消息未受理，不写流水。设备不可用返回 `DEVICE_UNAVAILABLE`。已发送设备写入但缺失可信结果时返回 `RESULT_UNKNOWN`，调用方可根据实际结局决定是否显式发起新操作。

- **入口只翻译不决策**：选了入口做规范化、写收件箱、触发唤醒判断，其余交给引擎。否掉：入口里做调度（看到空闲就自己拉起执行）——调度是 W-02 的职责，入口做了就会出现第二个推进起点。
- **幂等键由产品给**：选了产品每次带请求编号。否掉：引擎生成请求编号——网络重试时产品拿不到同一个编号，幂等就断了。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 配置形状 | 请求配置的字段集合、类型与固定结构，不包含运行中的资源事实 | SDK 与引擎共享结构检查（SK-14） |
| 调用方标识 | 已验证产品 JWT 的 `iss`，即产品编号 `product_id` | 会话编号推导及多产品隔离（SK-09） |
| 设备令牌 | 请求配置里那台设备的 `token`：引擎向设备发送操作时带上的设备授权材料；与 WS hello 的产品 JWT、endpoint 及内部路由凭证分别核验 | 设备逐请求授权（SK-09、DV-28、DE-06） |
| 答复 | 产品结束一个未决阻塞的动作：给阻塞编号和结论，入口经 `resolve` 写结束行 | 工具等待与人的审批从外部解除的入口；`reviewer` 为 `ai` 的审批不接受人工答复（SV-06） |

批量状态使用 `readSessionStatuses(sessionIds)` 调用 `POST /sessions/status/read`。活跃会话返回侧栏摘要，排序时间见 SV-01。
