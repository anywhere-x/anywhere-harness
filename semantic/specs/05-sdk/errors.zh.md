# 错误码目录

[English](errors.md) | 中文

本章属于[服务接口规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="error-code-catalogue-1"></a>

## 错误码目录

下一代会话入口使用 `{"error":{"code":<错误码>,"message":<一句话>,"details":<可选结构化信息>}}`。当前 `/v1/` 接口使用 `{"error": <错误码>, "detail": <一句话>}`。错误码是封闭集合：实现里抛出的每一个码都必须在下表里，下表里的每一个码都有实现；机器版本是 [`contracts/openapi.json`](./contracts/openapi.json) 的 `x-errors` 目录，两者一一对应。

HTTP 状态按失败类型区分：凭证问题使用 401 / 403，请求或状态不对使用 400，路径不在路由表使用 404，超过明确上传上限使用 413，引擎或设备暂不可用使用 503；时间线工具卡补全时的存储完整性失败或不支持的流水格式使用 500，并只返回封闭错误码与固定安全说明。会话或代理不存在是**请求的问题**（产品拿错了编号），不是服务端异常，所以用 400 加 `SESSION_NOT_FOUND` / `AGENT_NOT_FOUND`，不用 404——404 只表示"没有这条路由"。

| 错误码 | HTTP | 出现条件 | 相关约束 |
|---|---|---|---|
| `UNAUTHORIZED` | 401 | 请求缺失或没有有效产品principal：没带JWT、验签/部署aud/当前双版本/subject policy不成立、已过期、已禁用或产品未注册；probe不能用于普通业务API | SK-09、DI-03 |
| `FORBIDDEN` | 403 | 产品认证已成立但操作主体与原来源不匹配，包括创建重试、消息发送或分叉的来源产品/用户不一致；不得借另一主体的会话或accepted来源继续操作。缺失principal仍为UNAUTHORIZED，不新增同义错误码 | SK-09、DI-03、DI-04 |
| `ENGINE_UNAVAILABLE` | 503 | 引擎排空关闭、需要持有的部署 guard 未持有，或引擎自身存储/执行不可用时，在产品认证后、正文解码和路由处理之前拒绝新请求，不写事实或设备副作用；路由处理中（创建会话、撤回输入、停止、读历史、观察、产品身份、放弃进程、停止子代理、设备操作的产品授权存储）发现存储或执行不可用也按此报，此时尚未写入任何事实。不自动重发。已关闭的本地产品注册仍为 NOT_FOUND | N-12、N-15 |
| `RESULT_UNKNOWN` | 503 | 已发送的设备副作用请求缺少可交付的可信回执，设备可能已经执行。调用方先核对设备，再决定是否显式发起新操作。图片物化遇此结果时消息不受理 | DO-07、DO-11、DV-30、SK-11 |
| `CONTEXT_TOO_LARGE` | 400 | `/v1/sessions/context` 的投影输入或完整成功 JSON 响应超过该读面的资源上限。整次读取被拒绝 | SV-14、SK-10 |
| `PAYLOAD_TOO_LARGE` | 413 | 文件上传内容或 multipart 封装超过 DO-07 专用上限，不写入文件；普通产品 JSON 不设传输字节上限，管理接口保留独立上限与错误契约 | SK-10、DO-07 |
| `RESOURCE_EXHAUSTED` | 503 | 引擎或设备为这一次操作预留的容量（上传槽位、帧或文件字节预算、目录采集上限、终端输入上限等）暂时用尽；操作未发出、未执行，稍后重试可能成功。它不表示请求本身超限（那是 `PAYLOAD_TOO_LARGE` 或 `INVALID_ARGUMENT`）。设备生产者按此码回答时引擎原样转发 | DO-07、DO-14 |
| `INVALID_ARGUMENT` | 400 | 请求参数不成样子：必填缺失、枚举外的值、历史接口的分页参数或事件流的版本号写得不对、`request_id` 含 U+0000、答复的结论不在所属种类的封闭集合或种类不对、`reviewer` 为 `ai` 的审批打到人工答复入口（说明 AI 审批不接受人工答复，SV-06） | SK-03、SK-08、SK-10、SV-02、SV-06 |
| `INVALID_BACKGROUND` | 400 | `/sessions/create` 的背景消息结构或工具批次配对非法，`error.details` 给出位置与原因 | SK-01 |
| `INVALID_CONFIG` | 400 | 请求配置校验不过；`field` 指明字段路径（CF-01、DC-02） | SK-01 |
| `AGENT_NOT_FOUND` | 400 | 发消息、停止或观测（历史接口、事件流）的目标代理不在会话里 | SK-03、SK-05、SV-02、SV-03 |
| `NOT_A_SUBAGENT` | 400 | 停子代理的编号是主代理：主代理走 `/sessions/stop`，单目标子代理入口只接受子代理 | SK-05、S-06 |
| `RUN_NOT_FOUND` | 400 | 历史接口带 `run_id` 读一次执行，这个代理没有这次执行 | SV-02 |
| `STORAGE_CORRUPTED` | 500 | 时间线工具卡补全时引用的结束行缺行、摘要不符，或行类型、调用归属不符；只返回固定安全说明，不泄漏原文、摘要、SQL或内部异常 | J-02、SV-01 |
| `JOURNAL_FORMAT_UNSUPPORTED` | 500 | 时间线工具卡补全时引用的结束行格式高于当前支持版本，明确拒绝并返回固定安全说明 | J-02、SV-01 |
| `SESSION_NOT_FOUND` | 400 | 分叉、归档或取消归档的会话不存在，或同代撤回的会话不存在于调用产品的范围内 | SK-02、SK-04、SK-07 |
| `INPUT_NOT_FOUND` | 400 | 指定的输入已读入、已撤回、从未入箱或待处理输入的到达序号不符 | SK-04、IB-07 |
| `BLOCK_NOT_FOUND` | 400 | 会话内的待答复事项不存在或已关闭 | SK-08、SV-06 |
| `REQUEST_CONFLICT` | 409（`/sessions/create`、`/sessions/fork`、`/sessions/rewind`、`/sessions/archive`），其余为 400 | 同一已落库请求身份内容冲突（建会话、消息或分叉等有持久幂等契约的操作）；Direct 设备新调用不据此拒绝重复编号 | SK-01、SK-02、RQ-02、DO-11 |
| `AGENT_BUSY` | 400 | 回退要求代理空闲（RW-02），当前不空闲 | RW-02 |
| `ARCHIVE_BLOCKED` | 400 | 归档前提不满足，`error.details` 提供活动状态、待答复数和排队输入数 | SK-07、AR-01 |
| `ARCHIVE_DELETE_DISABLED` | 403 | 部署未显式启用 `server.allow_archive_delete`，禁止产品提前删除归档内容 | SK-07、AR-04 |
| `SESSION_NOT_ARCHIVED` | 400 | 提前删除的本产品会话仍是热会话，拒绝删除 | SK-07、AR-01 |
| `SESSION_ARCHIVED` | 400 | 对已归档会话做受理期需要热会话的操作（停止、撤回、答复、发消息受理复验等） | SK-07、AR-01 |
| `DEVICE_UNAVAILABLE` | 503 | 用户消息带图片但没有可用设备物化，或物化失败（SK-11）；设备操作时设备连不上（DO-05 的探活除外，它如实交回 `reachable: false`）；不落任何行 | SK-11、DO-14 |
| `DEVICE_NOT_FOUND` | 400 | 设备操作请求体里的设备定义缺失或不合法（`id` 缺失、`type` 不认识） | DO-01 |
| `DEVICE_UNSUPPORTED` | 400 | 设备没报告这次操作要用的能力（如 shell），请求没有发出 | DO-09、DV-02 |
| `PATH_NOT_FOUND` | 400 | 读、列目录或移动的来源不存在 | DO-06、DO-08 |
| `PATH_EXISTS` | 400 | 建目录时已有同名文件；移动的目标已存在且没给 `overwrite` | DO-08 |
| `NOT_A_FILE` | 400 | 按文件读的路径是目录 | DO-06 |
| `NOT_A_DIRECTORY` | 400 | 列目录的路径不是目录 | DO-06 |
| `FILE_CONFLICT` | 400 | 写文件要求仅新建，目标已存在，原条目保留 | DO-07、DV-16 |
| `PROCESS_NOT_FOUND` | 400 | 该会话、代理既无活动登记，也无自己的后台启动声明 | DO-13 |
| `PROCESS_LOG_UNAVAILABLE` | 400 | 原受控日志不可用且无路径，或非零原流游标不能用于文件回退，或文件快照超过 2 MiB／打开时长度变化；已建立 SSE 时以同码错误帧关流，非零回退提示从 0 新开观察 | DO-13、BP-12 |
| `DEVICE_UNREACHABLE` | 400 | 设备连接失败、超时或读取响应时断线；固定安全说明并携生产方的 dispatch_stage / result_certainty，不把连接错误等同未执行 | EX-04 |
| `DEVICE_TLS_VERIFICATION_FAILED` | 400 | HTTPS 设备证书验证失败；握手未通过时设备请求未发出。探活以 HTTP 200 返回 `reachable: false` 和此错误码 | DV-39 |
| `NOT_FOUND` | 404 | 路径不是任何一条路由 | — |

普通输入提交时缺少可沿用的生效配置，或无法确定有效模型时，按 CF-01 先受理，再在读入阶段记录 `input.rejected`，错误码为 `INVALID_CONFIG`。该输入不启动执行。

答复已关闭或不存在的事项返回 `BLOCK_NOT_FOUND`（SK-08）。引擎等待者再次结算已结案的进程时按 BP-08 交回进程结案状态。

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 实现抛出一个不在目录里的码 | 引擎自己的测试失败（Rust 路由及其抛出的码由它们钉住）；SDK 的表或规范路由表与目录不一致时 openapi.mjs 失败 | 本章 |
| 目录里的码在实现里不存在 | 同一组引擎测试失败（目录双向闭合，多或少都失败） | 本章 |

<a id="key-trade-offs"></a>

## 关键取舍

- **错误码是目录不是约定**：选了封闭集合 + 机器契约（`x-errors`）。否掉：实现随手抛码、文档事后追认——产品没法按码写分支，新码悄悄出现就是破坏性变更。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 错误码目录 | 全部入口拒绝码的封闭清单，人与机器各一份且一一对应 | 产品按码处理失败；契约检查守护 |
