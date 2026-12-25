# Anywhere Harness 接口：分叉、回退、归档、恢复与删除

[全部接口](api-index.md) · [如何取得执行卡](api-observation.md)。本页均为业务 JWT、POST JSON，操作发起人必须有相应管理权限。下面的 `session_id` 和 `request_id` 均必填。一次新意图一个请求号；重试要保留原目标、原内容和原编号。会话操作不会撤销外部服务调用、文件写入或命令执行。

## POST /sessions/fork

**何时用**：保留原会话，另开一条独立分支。先取执行卡公开的 `fork_checkpoint_id`，没有该声明时不要自己计算。请求字段名是 `checkpoint_id`。

```json
{"session_id":"s_123","request_id":"fork-001","checkpoint_id":"cp_after_1"}
```

**成功**：`{"session_id":"s_456","request_id":"fork-001","main_agent_id":"m","status":"created"}`。返回的是新会话，复制到边界为止的已提交历史，从空闲开始。为它单独保存产品绑定、名称与访问关系。对原历史授权不代表可分享复制后的全部记录。

**注意**：同号同目标重试确认原分支，不重复创建产品记录。`REQUEST_CONFLICT` 核对是否换了检查点；`INVALID_ARGUMENT` 重读可用的检查点。需要完全独立的空白上下文时用创建，而不是分叉。[字段契约](schemas/fork.schema.json)

## POST /sessions/rewind

**何时用**：要改变当前会话本身的历史，先提示所有受影响成员。只能使用允许回退的 `rewind_checkpoint_id`，不能拿分叉编号、输入编号或序号代替。

**请求**：`{"session_id":"s_123","request_id":"rewind-001","checkpoint_id":"cp_before_1"}`。**响应**：`{"session_id":"s_123","request_id":"rewind-001","status":"rewound"}`。会话绑定不变；按新历史重读配置和首屏，丢弃旧游标、预览、历史和详情请求。

`AGENT_BUSY` 时先核实仍在进行的工作，不能静默强停。`SESSION_ARCHIVED` 时按产品权限决定是否恢复。丢回执用原号同目标核对，不选一个新的边界重发。[字段契约](schemas/rewind.schema.json)

## POST /sessions/archive

**何时用**：归档整个会话和全部子代理。仍可按授权查看历史，不能继续写入。不是“从某个人的列表隐藏”。

**请求**：`{"session_id":"s_123","request_id":"archive-001","close_active":false}`。`close_active` 只能是布尔值，省略等同 `false`。**响应**：`{"session_id":"s_123","request_id":"archive-001","status":"archived"}`。

通常先用普通归档。受阻示例：

```json
{"error":{"code":"ARCHIVE_BLOCKED","message":"会话中仍有工作。","details":{"activity":"running","pending_block_count":1,"queued_input_count":2}}}
```

根据 `details` 引导处理工作。只有明确允许收尾时才以**新的意图**传 `true`：会结束主子代理工作、放弃后台进程结果跟踪并归档，未读消息保留，不等于清理设备进程。同号换模式会冲突。归档内容有服务端保留期，不能当永久备份。

## POST /sessions/restore

**何时用**：重新开放仍在保留期内的已归档会话。先核对产品成员授权。**请求**：`{"session_id":"s_123","request_id":"restore-001"}`。**响应**：`{"session_id":"s_123","request_id":"restore-001","status":"restored"}`。

恢复后重读状态、队列和首屏；需要推进时由新请求触发，不重放所有旧输入。归档和恢复的同号回执只证明那次操作发生过，不能覆盖此后发生的生命周期变化。`SESSION_NOT_FOUND` 先核对原连接、编号与保留期。

## POST /sessions/delete

**何时用**：确需永久删除整份已归档的引擎会话，且部署允许、操作者已明确确认。不能用于清空个人视图。**请求**：`{"session_id":"s_123","request_id":"delete-001"}`。**响应**：`{"session_id":"s_123","request_id":"delete-001","status":"deleted"}`。

`SESSION_NOT_ARCHIVED` 先走正常归档流程；`ARCHIVE_DELETE_DISABLED` 联系服务管理员，不绕过部署策略。删除成功后同号重试也可能是 `SESSION_NOT_FOUND`，不能把所有未找到当成删除成功。丢回执时保留产品侧操作记录核对；确认后关闭订阅并清理相关索引和缓存。设备上的文件是另外的资源。[三种生命周期请求和回执](schemas/archive-lifecycle.schema.json)

## 术语表

- 检查点：服务声明的可操作历史边界，分叉与回退使用各自的编号。
- 归档：对整段会话施加生命周期限制，不是单个成员的显示偏好。
