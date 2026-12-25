# Anywhere Harness 接口：设备探测、文件和命令

[全部接口](api-index.md) · [设备清单和工作空间](request-config.md) · [凭据封装](http-api.md)

本章是**产品后端经引擎直接操作设备**的接口，例如用户在文件面板打开文件。它们不向会话提交消息，不继承代理的审批与路径策略。只让代理使用工具时，配置会话中的设备和工作空间即可，不必暴露这些操作给客户端。

## 每次请求的共同部分

以下八个 POST 均需业务 JWT。产品先核对操作者、目标设备、路径和动作，再从可信配置构造 `workspace` 和非空 `authorization_context_id`。此编号由产品授权流程明确提供，用于区分直接设备授权范围；不是用户传来的声明，不是密码，也不能拿会话号或设备名自动替代。

以下是完整的探测请求。后续每节的**请求增量**与这两个字段放在同一个 JSON 对象里，不要多包一层 `params`；写文件时放进 `meta`。`workspace.id` 是空间编号，`path` 是设备上的绝对工作路径，`device` 是内联连接定义，而非会话配置的 `root_uri`。

```json
{
  "authorization_context_id":"<产品授权范围编号>",
  "workspace":{
    "id":"project","path":"/work/project",
    "device":{"id":"builder","type":"http","root":"/data/agent",
      "base_url":"https://device.example.invalid","token":{"$enc":"<封存设备令牌>"}}
  }
}
```

HTTP 设备可用 `device_id` 核对稳定身份，`tls_ca_pem` 只用于对应 HTTPS 目标；反向 WS 将 `type` 改为 `ws`，用已分配的 `endpoint` 替换 `base_url`，仍需封存令牌。`local` 仅限服务实际开放本机执行能力的部署。产品不得让最终用户任意指定出站地址。

`device.root` 是设备数据根，不是访问围栏。为了避免把相对路径解释成代理当前目录，以下例子都用目标系统的绝对路径。普通用户是否有权看到内容、读取某文件或执行命令由产品判断；设备还会应用实际系统权限和支持的沙箱策略。

## POST /v1/devices/probe

**用途**：打开设备选择器、连接检查或需要确认操作能力时发起。请求用上例，可另带 `capabilities_only:true` 省略 `system_info`。该字段只接受布尔值。

**返回**：读取 `reachable`。可达时核对 `protocol_version`、`capabilities`，按需读 `latency_ms / root / system_info`；不可达可能仍是 HTTP 200，返回 `reachable:false` 和 `error / detail`，不应当作已授权可用。协议能力由设备声明，不能按操作系统名字猜测沙箱或命令支持。`DEVICE_NOT_FOUND` 重新核对身份，不能自动解除绑定检查。

## POST /v1/devices/files/list

**用途**：批量浏览目录。请求增量 `{"paths":["/work/project","/work/project/src"]}`。`paths` 必填，1–200 个路径。

**返回**：`results` 按请求顺序逐项返回 `path, ok`。成功项的 `entries[]` 包含 `name, type, size, modified_at`；失败项读取 `error`，例如目标并非目录。可以保留其他成功项，不能因 HTTP 200 就把失败的目录显示为空目录。名称不是完整路径，按设备路径规则解析。

## POST /v1/devices/files/stat

**用途**：确认路径是否存在、是真实文件还是目录、是否需要展示摘要。请求增量 `{"paths":["/work/project/report.txt"],"with_hash":true}`，`paths` 必填，1–200 个，`with_hash` 默认为 `false`。

**返回**：`results[]` 每项 `path, ok, stat` 或 `path, ok, error`。成功的 `stat` 给出 `exists, resolved_path`；存在时还有 `type, size, modified_at`，请求哈希时文件项可带 `content_hash`。`exists:false` 是正常结果，权限或连接失败不能当作不存在。哈希不是写入的前置锁。

## POST /v1/devices/files/read

**用途**：范围读取，包括二进制下载。请求增量 `{"path":"/work/project/report.txt","offset":0,"length":65536}`。路径必填，偏移从 0 开始按字节计，长度可省略。单次最多 16 MiB，超出会截短。

**返回**：成功为 `application/octet-stream` 原始字节，`X-File-Size` 是文件总字节数，不能当成本块长度。按实际收到的字节数推进；读到空块但仍未到声明末尾时停止并核对文件变化，避免死循环。分块解码文本时保留跨块的半个字符。非成功响应先按错误 JSON 解析；`PATH_NOT_FOUND` 与 `NOT_A_FILE` 分别提示不存在和类型不符。

## POST /v1/devices/files/write

**用途**：完整发布一个文件，不是追加或断点上传。普通覆盖取最后成功发布者；需要防覆盖时一开始就传 `create_new:true`，不能先 `stat` 再普通覆盖来模拟排他创建。

**请求**：`multipart/form-data`，由 HTTP 库生成 boundary。表单文本字段 `meta` 是序列化后的下列 JSON；二进制字段 `content` 为原始文件字节，不能传 Base64 字符串，上限 50 MiB。不要手工把整个请求标成 `application/json`。

```json
{
  "authorization_context_id":"<产品授权范围编号>",
  "workspace":{"id":"project","path":"/work/project","device":{"id":"builder","type":"http","root":"/data/agent","base_url":"https://device.example.invalid","token":{"$enc":"<封存设备令牌>"}}},
  "request_id":"write-001","path":"/work/project/report.txt","create_new":true
}
```

**返回**：`size` 必须等于提交字节数，`content_hash` 必须等于这些字节的 SHA-256 小写十六进制值，`modified_at` 是修改时间。缺失或不匹配的回执不能标为成功。`FILE_CONFLICT` 保留原文件；`PAYLOAD_TOO_LARGE` 不拆成多次覆盖。结果无法确认见下方写操作规则。

## POST /v1/devices/files/mkdir

**用途**：递归创建目录。请求增量 `{"path":"/work/project/reports"}`，路径必填。

**返回**：`{"status":"created"}`，目标已经是目录也算成功，因此此回执不能证明目录是本次新建的。若同名文件存在，处理 `PATH_EXISTS`，不得自动删除文件再建目录。无可信回执时可查询现状，不能据此断言原请求结果。

## POST /v1/devices/files/move

**用途**：在同一设备内移动或改名。请求增量 `{"from":"/work/project/a.txt","to":"/work/project/b.txt","request_id":"move-001","overwrite":false}`。前三项必填，覆盖开关默认关闭。

**返回**：`{"status":"moved"}`。来源不存在为 `PATH_NOT_FOUND`；目标冲突为 `PATH_EXISTS`。不要因冲突自动改成 `overwrite:true`。若响应丢失，同时核对两端，不重放改名。

## POST /v1/devices/files/delete

**用途**：删除文件或目录树。请求增量 `{"path":"/work/project/obsolete.txt"}`。必须由产品确认目标与删除权限，尤其是目录；不是移入回收站。

**返回**：`{"deleted":true}` 表示确实删除，`false` 表示原本不存在。访问失败不等于 `false`。发生超时不能重发，原路径可能已出现新文件。删除会话不会自动调用本接口。

## POST /v1/devices/exec

**用途**：在支持命令的运行设备执行一次前台命令并等待结果。与后台进程目录和会话工具调用不同。先用设备能力、用户授权和产品策略决定命令与沙箱。请求增量示意（工作目录为显式绝对路径）：

```json
{"request_id":"exec-001","command":"git status --short","cwd":"/work/project","timeout_ms":30000,"apply_sandbox":true,"sandbox_paths":{"writable":["/work/project"],"write_denied":[],"read_denied":[]},"outside_sandbox":false}
```

`request_id` 和 `command` 必填；`timeout_ms` 默认 30000，最高 600000，客户端等待期限也要覆盖执行和网络耗时。`apply_sandbox`、`sandbox_paths`、`outside_sandbox` 必须反映产品已批准的策略；不得把用户填写的命令片段直接拼进受信命令。`DEVICE_UNSUPPORTED` 时不能自动取消沙箱或转到宿主执行。

**返回**：例如 `{"exit_code":0,"output":"","truncated":false,"timed_out":false}`。`output` 合并标准输出和错误，最多保留开头 1 MiB。`exit_code` 可为 `null`，非零或 `timed_out:true` 是命令执行结果，不一定是 HTTP 失败。超时不保证命令从未产生副作用。

## 写操作的结果确定性

设备操作不是业务去重服务。`request_id` 用于关联，不保证只执行一次。对修改类请求，只有可信的 `dispatch_stage / result_certainty` 才能说明是否派出、是否明确未执行。`RESULT_UNKNOWN`、已发出后断线、无可信回执时保留不确定，禁止代理或网关自动重试。只有用户明确发起新操作才可再次执行。

## 术语表

- 设备引用：当前配置选择设备的 ID；`endpoint`：反向连接寻址地址，二者都不是凭据。
- 数据根：设备放置运行产物的位置；工作目录：命令或文件操作指定的目标位置。
