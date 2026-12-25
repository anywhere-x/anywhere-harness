# Anywhere Harness 接口：后台进程和日志

[全部接口](api-index.md)。请求都使用业务 JWT、POST 和 JSON。后台进程属于具体会话、代理和启动调用。**会话停止、结束进程、放弃结果跟踪不是同一操作。** 仅当产品支持后台任务时接入本章。

## POST /v1/sessions/processes/directory

**用途**：列出已登记与历史进程，或补齐上次加载后的变化。首次 `{"session_id":"s_123"}`；`before` 和 `observation_cursor` 可选且互斥。不要拿会话时间线的游标调用本接口。

| 模式 | 请求中追加 | 返回和应用 |
|---|---|---|
| 首屏 | 无 | `registered`、`history` 各为 `{entries,before}`，另有 `observation_cursor`。两份列表的翻页位置分开保存 |
| 旧页 | `"before":"<对应页游标>"` | `{page:{entries,before}}`；每页最多 64 条，`null` 表示结束 |
| 补档 | `"observation_cursor":"<已确认位置>"` | `{entries,observation_cursor}`，最多 256 项；按 `revision` 更新，应用完成再存新位置 |

行包含 `agent_id`、`process_id`、`call_id`、`device`、`registered`、`state`、`active`、`revision` 等。按启动身份合并，不能只用操作系统 PID。`registered:true` 不等于仍在运行；`active:true` 才表示设备已确认活动。`exited` 表示已退出但可能尚未结算，`unknown` 不代表失败。`duration_ms` 采用设备报告，不自行相减估算。

返回 `{"reset":{"reason":"directory_changed"}}` 时放弃旧页和旧游标，重新加载目录。`INVALID_ARGUMENT` 先核对游标范围，`AGENT_NOT_FOUND` 检查会话和访问权。

## POST /v1/sessions/processes/directory/updates

**用途**：保持已打开的进程面板更新。请求 `{"session_id":"s_123","observation_cursor":"dir_1"}`，两个字段必填，`Accept: text/event-stream`。

**返回**：SSE `changes` 的 `data` 包含 `entries` 和 `observation_cursor`。这条流从 **data 里取游标**，不是用时间线 `update` 的 SSE `id`。合并并确认后再接收下一批。`reset` 的 `reason: directory_changed` 触发目录重读。`closed` 区分 `authorization_revoked`、`session_unavailable`、`engine_unavailable`，分别停止交付、核对会话、按服务可用性恢复。关闭面板就取消连接。

## POST /v1/sessions/processes/log

**用途**：用户选中某一次启动后持续读取日志。请求 `{"session_id":"s_123","agent_id":"m","process_id":"p_1","call_id":"call_1","offset":0}`，前三项必填。尽量带对应启动行的 `call_id`，防止同一进程编号被复用。`offset` 是非负字节位置，默认 0。

```text
event: log
data: {"data":"done","base_offset":0,"next_offset":4}

event: end
data: {"reason":"exited"}

```

- 按 `base_offset` 识别首字节缺口，按 `next_offset` 续读，不计算字符串长度。`mode:file_snapshot` 表示从 0 开始的一份固定文件快照，最多 2 MiB；它的偏移不能在新连接上当原流偏移使用。
- `end.reason` 是 `exited` 或 `device_unreachable`，后者不是命令成功。`error` 事件可能带 `PROCESS_LOG_UNAVAILABLE`；旧偏移失效时提示从 0 重新打开。`PROCESS_NOT_FOUND` 时重新核对启动身份，不能换成最新同号进程读取。日志内容按权限和敏感数据处理。

## POST /v1/sessions/processes/stop

**用途**：明确要求停止当前登记的真实进程。请求 `{"session_id":"s_123","agent_id":"m","process_id":"p_1","call_id":"call_1"}`。前三项必填，传 `call_id` 时必须与当前登记完全一致；看到的旧日志不构成停止授权。

**响应**：`status` 为 `stopped / not_found / already_ended`。`already_ended` 若带 `reason:runtime_ended`，只说明原执行环境已结束，不宣称清理了操作系统进程。`PROCESS_NOT_FOUND` 时刷新目录；设备身份不符、超时或缺少可信回执时不得在替代设备上重发。

## POST /v1/sessions/processes/abandon

**用途**：明确放弃跟踪后台任务结果，例如进程已经无法联系且用户同意移除登记。**不会杀进程**。需要停止外部工作时先使用停止接口。

**请求**：`{"session_id":"s_123","processes":[{"agent_id":"m","process_id":"p_1"}]}`。必填非空数组，逐项使用已核对的登记身份，不传展示名或路径。

**返回**：`{"status":"abandoned","abandoned":[{"agent_id":"m","process_id":"p_1"}]}`。不存在的登记按已放弃处理，成功后刷新目录。`INVALID_ARGUMENT` 检查清单。此操作不代表设备上的日志、费用或后台工作已结束。

## 术语表

- 登记：引擎跟踪一次后台工作的记录；启动身份：区分同一进程编号不同启动的代理和调用编号。
- 补档：从最后确认的位置取得尚未应用的变化，而不是重跑原命令。
