# Anywhere Harness 接口：错误码与调用方处理

[所有接口](api-index.md) · [回执丢失、重试和撤权](errors-and-reliability.md)

先检查 HTTP 状态和内容类型。`/sessions/...` 通常返回 `{"error":{"code":"INVALID_ARGUMENT","message":"...","details":{}}}`，`details` 可省略。`/v1/...` 通常是 `{"error":"UNAUTHORIZED","detail":"..."}`。状态码用于区分认证、参数和服务故障；业务决策只认结构化字段。HTTP 200 也可能表达 `not_found`、`unknown`、`reset` 或批量单项失败。开流后改看对应的 SSE 事件。

## 身份、网络与协议

| 代码 | 意义与处理 |
|---|---|
| `UNAUTHORIZED` 401 | 凭据无效、过期或版本不符。核对时间、产品、JWT 用途与当前版本；不要自动重新注册 |
| `FORBIDDEN` 403 | 当前来源无权执行操作。停止交付，核对产品与原始操作来源 |
| `NOT_FOUND` 404 | 路由不存在或未开启。检查部署前缀和本地注册开关，不将其等同于会话不存在 |
| `ENGINE_UNAVAILABLE` 503 | 服务排空或暂不能受理；检查就绪探针，不盲目补发写入 |
| `RESULT_UNKNOWN` 503 | 请求已派发但效果不能确认，先记录与核实，不自动重试 |
| `STORAGE_CORRUPTED` / `JOURNAL_FORMAT_UNSUPPORTED` 500 | 存储事实异常或读取版本不支持，保留脱敏请求编号并联系服务方，不自行清库或跳过异常记录 |

## 输入与生命周期

| 代码 | 意义与处理 |
|---|---|
| `INVALID_ARGUMENT` / `INVALID_CONFIG` | 参数形状或配置非法。按接口检查字段、组合、模型引用和权限，不吞掉拒绝的字段 |
| `INVALID_BACKGROUND` | 背景消息非法。检查 `error.details.path`、`reason` 和可能的 `missing_tool_call_ids`，修复调用与结果配对 |
| `MODEL_CONFIG_REQUIRED` | 执行时无可用模型。核查是否有已经读入的有效配置 |
| `CONTEXT_TOO_LARGE` / `PAYLOAD_TOO_LARGE` | 完整上下文读取超限，或上传超限（413）。改用所需的受限读面；不要把多次覆盖当成分块写 |
| `REQUEST_CONFLICT` | 同号意图冲突。创建、分叉、回退、归档可返回 409。核对原内容和模式，不私自生成新编号 |
| `SESSION_NOT_FOUND` / `AGENT_NOT_FOUND` / `RUN_NOT_FOUND` | 未找到指定目标或目标不在授权范围；检查原绑定和历史代次，不向他人暴露对象是否存在 |
| `INPUT_NOT_FOUND` / `BLOCK_NOT_FOUND` | 所见排队项或等待项已失效。刷新状态，不替换目标重试 |
| `NOT_A_SUBAGENT` / `AGENT_BUSY` | 目标不是子代理，或执行状态不允许回退。重新读取正确目标与状态 |
| `ARCHIVE_BLOCKED` | 查 `error.details.activity / pending_block_count / queued_input_count`，明确处理阻塞项 |
| `SESSION_ARCHIVED` / `SESSION_NOT_ARCHIVED` | 已归档不可继续普通写入，或目标尚不能永久删除。核实当前生命周期 |
| `ARCHIVE_DELETE_DISABLED` 403 | 永久删除未开放，不能降级为删除本地记录并宣称已清除历史 |

## 设备和进程

| 代码 | 意义与处理 |
|---|---|
| `DEVICE_UNAVAILABLE` / `DEVICE_UNREACHABLE` | 服务或设备暂不可用、连接失败；有副作用时还须读取 `dispatch_stage / result_certainty` |
| `DEVICE_NOT_FOUND` / `DEVICE_UNSUPPORTED` | 核对完整设备定义、稳定身份及所需能力；不得换到引擎宿主执行 |
| `DEVICE_TLS_VERIFICATION_FAILED` | 设备证书不可信；核对主机名、CA 与证书，不跳过验证 |
| `PATH_NOT_FOUND` / `PATH_EXISTS` | 路径不存在或目标已占用。让用户选择其他路径或明确覆盖 |
| `NOT_A_FILE` / `NOT_A_DIRECTORY` | 路径类型与接口不匹配，刷新文件事实 |
| `FILE_CONFLICT` | 仅新建目标已存在，保留原内容，不能静默改为覆盖 |
| `PROCESS_NOT_FOUND` / `PROCESS_LOG_UNAVAILABLE` | 进程启动身份不匹配、日志不可读或位置不可续接。重新读目录，按日志接口规则从 0 打开 |

未单列状态的请求参数或状态错误通常为 400。设备错误也可能出现在探测和批量读取的成功体内。管理轮换另有 `ADMIN_*` 错误与 `receipt.result_code`，见[身份接口](api-identity.md)。不认识的错误或无法解析的代理响应不可当成功，也不能据状态码推断写入未执行。

## 术语表

- `dispatch_stage`：服务声明的派发阶段；`result_certainty`：服务对操作结果的确定程度，未知时不自动重试。
