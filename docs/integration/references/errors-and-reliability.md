# Anywhere Harness 错误与恢复：先判断结果是否确定

断网只说明没有收到可信响应，不说明引擎没处理。先区分读取、会话写入和设备副作用，再决定查证、重连还是请用户修正。不得用 HTTP 状态、错误文案、经过时间推断写入结果。

## 1. 后端识别哪一类失败

| 来源 | 读哪些字段 | 产品动作 |
|---|---|---|
| `EngineError` | `code`、`status`、`retryable`、`category`、`recovery`，有声明时核对 `dispatch_stage / result_certainty` | 按代码与具体入口处理。`detail` 不是协议，也不直接向普通用户回显 |
| `TransportError` | `resendSafety`、`retryable` | 安全读取可以有界退避；写入结果不确定时进入查证，不通过换编号重发 |
| `ProtocolError` / `EngineIdentityError` | 不符合契约或目标身份不一致 | 停止当前操作，核对连接、SDK 和引擎版本，不向另一引擎重试 |
| `RequestConfigValidationError` | `issues[].path / keyword` | 请求发出前校验失败；只记录字段路径和校验类别，不落配置内容 |
| 正常返回 | `accepted`、`not_active`、`reachable: false`、`exists: false` 等 | 是有业务含义的结果，不靠 `catch` 识别。批量设备读逐项检查错误 |

服务端按自己的错误契约向前端返回脱敏 `code` 和可用恢复提示。可从 `@anywhere-x/engine-sdk` 的 `ERROR_CODES` 查完整目录，不能把产品自定义错误冒充引擎错误。浏览器示例的 `RelayError` 只保留 HTTP 状态；产品需要细分时，在 `reject` 里解析经过白名单筛选的结构化错误。

## 2. 回执丢失：创建和提交不是同一套去重规则

**创建**：持久化原 `request_id` 与创建内容，在同一产品和引擎上同号同内容重试，返回原 `created` 回执。`REQUEST_CONFLICT` 要核对保存的意图，不能在重试中换内容。回退、分叉也要保持原编号和目标检查点，分叉重试不能再创建第二个产品绑定。

**提交**：引擎只在同一会话、输入仍待处理时按编号去重。读入或撤回后，同号可以再次入箱。一个新的用户意图用新编号；原意图丢回执时仅用 `client.readSessionInput(sessionId, requestId)` 与首屏、更新查证。

| 查证结果 | 交互 |
|---|---|
| `queued` 或对应 `queued_inputs` 行 | 展示排队，撤回时同时带 `expected_arrival` 保护所见的那一行 |
| `read` 或对应持久 `input` | 已读入，跟踪相应 Run；不把读入等同于调用完成 |
| `rejected` 或 `input.rejected` | 显示结构化拒绝原因，核对配置和生效顺序，修正后由用户明确发起新意图 |
| `unknown`、有界首屏未找到或查询失败 | 保留“结果未确定”，继续观察，禁止自动换号或原号重发 |

**设备写入与命令**：`RESULT_UNKNOWN` 或明确的 `result_certainty: 'unknown'` 表示已不能确认效果。可在授权范围内重新读取当前事实，但不能把它当成原操作回执。停止自动重发，只有显式新请求才可再次执行。设备不维护产品业务去重账本；写前读哈希不是普通覆盖的前置条件。

## 3. 订阅恢复由谁负责

| 现象 | 处理 |
|---|---|
| 网络断开、预览缺口、`closed.reason: stream_unavailable` | `observeSession` 有界退避；从最后完整应用的持久游标恢复，首个 `live_snapshot` 整体替换预览。耗尽后进入显式失败态，不套无限重试循环 |
| SSE `reset` | SDK 废弃旧游标，重新读首屏。数据层按 `epoch` 忽略迟到页，产品移除旧目标展示 |
| 历史页返回 `reset.reason: history_changed` | `startSessionObservation` 通知 `onHistoryReset`，产品关闭旧实例并重新打开；不是普通空页 |
| `closed.reason: access_revoked`，或读路由 401 / 403 | 停止交付，清除旧作用域的卡片与缓存，重新确认用户身份和授权，不降级为匿名读取 |
| `protocol_error / storage_corrupted / journal_format_unsupported` 等终止原因 | 通过 `SessionObservationClosedError.reason` 报告并停止，不清库、不循环重连 |

`onFailure` 的 `source` 区分 `stream / history / run`。仅翻页或详情失败时保留已有页面并提供对应重试；**撤权例外**，任何来源的撤权都要关闭整个受影响的观察。主动 `close()` 不是一次读取失败。

## 4. 从症状定位

| 症状或代码 | 先核对 |
|---|---|
| `UNAUTHORIZED / FORBIDDEN` | 产品登录态与引擎产品身份分开排查；核对已绑定连接、双版本和用户权限。禁止失败后自动重新注册或刷新身份重放业务写入 |
| `INVALID_CONFIG / MODEL_CONFIG_REQUIRED` | 首条消息是否有完整目录、引用存在的 `model_id`、根权限及正确封存；`config` 与 `config_patch` 是否互斥。未知 `preset` 不得改成 `name` 掩盖，子代理合法引用也不能删 |
| `DEVICE_UNSUPPORTED / DEVICE_UNREACHABLE / DEVICE_TLS_VERIFICATION_FAILED` | 分别检查执行能力与部署、目标连通性、设备身份及证书信任；不绕过证书验证，不回退到宿主 |
| `INPUT_NOT_FOUND / BLOCK_NOT_FOUND / ARCHIVE_BLOCKED` | 刷新队列、开放等待或归档条件。归档受阻可看 `archiveDetails` 的活动、等待项数及排队数；不要盲目强制关闭 |
| 页面只有首屏或重复气泡 | 检查 POST 路径、事件流类型、代理缓冲、`update` 的 `id`、目标代理及单一订阅；检查 `replaces`、`inbox_arrival` 是否在转发和投影中保留 |

## 术语表

| 术语 | 含义 |
|---|---|
| 回执 | 服务端对一次请求的明确受理或处理结果，不等于模型最终答复 |
| 副作用 | 写文件、搬运、执行命令等可能已经改变外部状态的操作 |
| 退避 | 连接失败后逐步延长重连间隔，并限制次数 |
