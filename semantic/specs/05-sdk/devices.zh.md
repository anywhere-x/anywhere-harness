# 设备操作入口

[English](devices.md) | 中文

本章属于[服务接口规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="a-product-operates-devices-directly"></a>

## 产品直接操作设备

产品可用统一 SDK 接口 `Device` 浏览文件树、读写文件、传输文件、运行命令和打开终端。设备操作以实际 Device 为执行方，本机私有 IPC、HTTP 直连和反向 WS 复用同一操作契约与 Rust 执行端。`device-protocol` 提供操作和事件类型，Node SDK 使用宿主 Node。

HTTP 设备请求统一使用 `POST /v1/device`；身份发现使用 `GET /v1/device/identity`。后者不授执行权，连接需等待带设备凭据的 capabilities 验证成功。终端操作和 SSE 使用同一设备请求/响应信封，不另设原始 `/terminal/*` 路由。

产品经 SDK 直接使用自己可达的本机 IPC 和 HTTPS 设备。反向 WS 设备的出站连接由所选引擎持有，产品通过该引擎的 `/v1/devices/*` 调用它。产品也可用 `/v1/devices/probe` 从所选引擎的位置验证 HTTPS 设备对该引擎是否可达。设备目录、长期身份与安装管理由产品负责。直接操作请求携带完整设备定义。智能体后台进程的列表、日志和停止经引擎登记行与归属校验（DO-12..DO-14）。

<a id="device-sdk-and-the-local-device"></a>

### 设备 SDK 与本机设备

产品先选择已认证的来源引擎，核对设备归属和共享授权，并提供按 CF-17 加密的设备令牌。`@anywhere-x/engine-sdk` 的 `AnywhereClient.wsDevice(workspace, { assertCurrent? })` 要求客户端已有显式 `authorizationContextId`，只接受 `type: 'ws'` 并固定工作空间与设备定义的副本。`EngineWsDevice` 通过同一客户端的引擎 HTTP 入口仅提供 `capabilities`、`files.list/stat/read/write/mkdir/delete/move` 和 `exec`（DO-01、DO-05..DO-11）。派发前和引擎请求结束后执行可选的 `assertCurrent`。`capabilities` 在探活可达、设备的 `ipc_version` 和 `protocol_version` 与契约声明的一致时交回设备声明的 `DeviceFacts`，包括设备目录（DV-26）。SDK 保留可信引擎 HTTP 拒绝的错误码与状态，并为逐项失败和探活不可达的设备错误提供 `code` 与 `status`，例如 `PERMISSION_DENIED` 对应 403。读取操作的授权检查错误原样交回，格式违约保留协议错误类型，连接丢失保留 `TransportError` 类型与 `retryable`，并附 `ENGINE_UNAVAILABLE` 和 502。对已派发写入，连接丢失、回执矛盾或授权变化后无法交付回执均按下文 `RESULT_UNKNOWN` 处理。SDK 不自动重发请求。

- `Device` 的稳定操作面是 `capabilities`、`files`、`exec`、`terminalOpen/Input/Resize/Output/Close`；连接凭证换发属于 HTTP 连接对象，不是设备操作。
- `@anywhere-x/engine-sdk` 的 `connectLocalDevice({executablePath, deviceId, root, authContext})` 启动 Rust 设备，并等待私有 IPC 握手。`withRoot(root)` 返回共享同一运行实例和终端登记的路径视图。宿主退出时执行 `close()` 回收共享设备，单次业务请求结束时继续复用该实例。
- `terminalOpen(undefined, {cols, rows, cwd?, env?, ...policy})` 打开设备本机默认交互 Shell。显式 `command` 执行指定命令。设备按 DV-21 选择解释器并声明 `shell`、`shell_syntax`。本机 SDK 从 `localCapabilities()` 读取 Rust 设备的声明，HTTP 与反向 WS 从能力回执读取。调用方按设备声明使用 Shell，不生成平台启动参数。路径按设备操作系统的规则解析，客户端接受 Windows 与 POSIX 绝对路径。
- `env` 只接受普通对象的字符串值，拒绝数组、非字符串、名称中的 `=` 与 NUL、值中的 NUL；它覆盖一份 Runtime 初始化时固定的继承环境副本，只影响该操作及其子进程，不修改宿主 `process.env`。初始化后宿主环境变化不改变既有 Runtime；显式操作参数覆盖固定默认值，Shell 启动文件仍可按 Shell 自身规则设置提示符。环境变量正文不进入日志或普通响应。
- `terminalStatus(terminalId)` 是不读输出的轻量权威查询；请求使用统一设备请求信封的 `terminal.status`，响应 `{terminal_id,state,cols,rows,exit_code?}`。凭据失效仍返回认证错误；认证有效时，终端不存在或不属于当前授权统一返回 `TERMINAL_NOT_FOUND`，不泄露他人资源存在性。产品恢复标签先用它过滤确定终态，不用下载输出作探活。`terminalRuntimeStatus(terminalId,{stableDeviceId,runtimeInstanceId})` 使用同一操作的成对原身份参数；只有当前授权的同一稳定设备明确交回原实例 `state=lost,reason=runtime_ended` 且三项身份完全匹配，产品才退役旧标签，不再向新实例发送旧句柄。这个 lost 不证明 OS 进程已终止。网络、身份变化或凭证失败不得推断终端丢失。
- `terminalOutput` 原样交回字节输出与 `end` 终态（`exited/closed/failed/lost`）。`offset`/`next_offset` 按全流的绝对字节位置计数，不随 16 MiB 缓冲截头而重置；本 Runtime 的每个 `output` 都给 `base_offset` 表示实际返回帧的首字节位置，过旧请求自动截到保留起点并如实声明缺口。`offset: 0` 可重放当前保留历史，不需要先请求失败再猜恢复游标。`Ctrl+C` 中断前台命令，不能据此推断 Shell 已退出；网络错误也不是终端丢失的证据。
- `terminalOutput(id, offset, {follow?, signal?})` 默认返回一次快照；`follow:true` 先重放游标之后保留的字节，再由 PTY 数据/退出通知持续推送，不定时轮询。`signal` 取消只停止观察、释放通知监听和 HTTP reader，不关闭 PTY。HTTP 的统一 `terminal.output` 请求在 `follow:true` 时保持 SSE，验证游标后立即发送响应头，每 15 秒发送注释心跳；先交回 `response` 信封，再交回带序号的 `stream` 事件。网络背压暂停读取，断连取消观察。SDK 对持续流仅限制建连时间，不用普通请求超时截断已建立的连接，并增量解析跨网络分片的 SSE 帧。
- 输入去重窗口由 `capabilities.terminal_input_dedupe_window` 声明为最近 4096 个已接受编号，编号限 1..256 字符；窗口内重试不重复执行，超出窗口不承诺去重。显式关闭立即释放输出和输入编号，只保留有界终态记录；自然退出的输出总量上限 32 MiB，按最早退出顺序释放。终态记录最多 128 个、保留期 5 分钟，访问与退出时清理。保留期内关闭幂等；淘汰后的编号返回 `TERMINAL_NOT_FOUND`。
- 文件范围读取用 `FileHandle.read` 按请求范围读取，返回 `fstat` 的文件总长，单批上限 16 MiB；不按文件总长分配内存。空文件、EOF 与超出 EOF 返回空字节；负范围参数拒绝，目录按 `NOT_A_FILE` 拒绝。
- `capabilities.directories` 用 `home/desktop/downloads/documents/pictures/music/movies` 声明设备上的真实现存目录，值是绝对路径字符串；Windows 查 Known Folders，Linux 查 XDG，产品不执行目录发现脚本。存在路径的 `files.stat.resolved_path` 为真实路径（解析符号链接）。

所以引擎也把设备原语（执行设备环境规范 DV-03、DV-16、DV-17）按工作空间开放给已有调用方。设备操作**不属于任何代理**：它是产品替真人做的事，和真人在自己电脑上改文件是一回事——因此这一侧不设代理的权限边界（DO-04、DO-10）。


<a id="file-write-interface"></a>

### 文件写入接口

`files.write(path, bytes, {createNew?, requestId?})` 传入原始字节。普通写入以最后一次成功发布为准。显式 `createNew: true` 要求设备声明 `file_create_new` 并原子创建，同名返回 `FILE_CONFLICT`。`files.read` 提供有界字节范围。Device 按自身系统账户的权限执行文件原语。工作目录用来解析相对路径。

保存成功及错误保留已确认的 `request_id`、`device_id` 与 `runtime_instance_id`。`dispatch_stage` 记录请求是否已经发出。`result_certainty` 为 `not_executed` 时可以确认未发布，为 `known` 时可以确认已完成，为 `unknown` 时可能已发布。`requestId` 用来定位本次调用。缺失可信回执时，由调用方显式发起新调用。

<a id="choosing-the-workspace-and-boundaries"></a>

### 选空间与边界

- **DO-01** 设备操作入口的每个请求自带工作空间定义（SK-12），body 中的 `workspace` 为 `{id, path, device}`。`device` 内嵌完整设备定义，包含 `id`、`type` 与绝对数据根 `root`。Local 依照 `server.local_devices` 准入。HTTP 带 `base_url` 与加密 `token`，可附用户已确认的稳定 `device_id`（DV-40），HTTPS 可附公开 `tls_ca_pem`（DV-39）。WS 带 `endpoint` 与加密 `token`（DV-35）。JSON 请求与 multipart 元数据共用同一校验、解密及临时封存流程。HTTP/WS 的 `token` 必须是 `$enc` 信封（CF-17），明文令牌按 `INVALID_ARGUMENT` 拒绝，并从日志和响应中排除。未知 `device.type` 按 `DEVICE_NOT_FOUND` 拒绝。每次显式调用新建适配器。数据根随相应操作下发到设备，相对路径据此解析（DV-20）。
- **DO-02** 引擎的直接设备操作入口按 SK-09 验证产品 JWT。产品为本次操作声明工作空间和 `authorization_context_id`，写文件时在 multipart 的 `meta` 中携带两者。`type: http` 的设备地址由请求给，因此引擎可能被要求连接任意地址。云端形态只向可信产品开放该入口（见“关键取舍”）。
- **DO-03** 设备操作不得经过工具裁决与审批（工具与权限规范 PM 系列），不得写流水、收件箱或任何视图表，不得改变任何代理的空间状态（DV-08）。产品改了代理工作目录里的文件，引擎不给代理提醒——与真人直接改文件同一口径。
- **DO-04** 路径必须按设备原语的同一条规则解析（DV-16）：相对路径按**请求里空间定义的数据根**解析（设备操作没有会话，不按任何代理的工作目录解析）；绝对路径原样交给设备。路径的分隔符、盘符与大小写按设备能力报告的 `os`（DV-02）。入口不得另立一套路径解析。

  **这一侧不设访问边界**：产品是替真人操作他自己的机器（DO-02 的信任域），人在这台机器上能访问的路径它就能访问。数据根只是落点基准，不是围墙。越权的约束交给操作系统自己的文件权限，引擎不造第二套允许集。

<a id="devices"></a>

### 设备

- **DO-05** 引擎里没有"空间清单"可列：空间定义随请求给，所以没有列空间的入口（原 `GET /v1/devices` 删除）。`POST /v1/devices/probe` 必须当场查询一次能力（DV-02），请求体带 `workspace` 定义，交回 `reachable`、`latency_ms`、`protocol_version`、`capabilities`、`system_info` 与 `root`（请求里声明的数据根，产品的文件选择器从这里开始）。连不上是**如实的结果**：交回 `reachable: false`、`error`（设备侧错误码）与 `detail`（设备给出的那一句，例如协议版本过旧时的 `reported 3, need >= 4`），不是拒绝。引擎不得缓存探活结果，也不得为此后台轮询设备。完整探测的 `system_info` 从同一次已核验的握手事实投影。可选严格布尔值 `capabilities_only` 缺省为 `false`，为 `true` 时省略 `system_info`。SDK 的 `EngineWsDevice.capabilities()` 使用该读取模式。非布尔值按 `INVALID_ARGUMENT` 拒绝。

<a id="files"></a>

### 文件

- **DO-06** 读类入口：
  - `files/list` 与 `files/stat` 必须收 `paths` 数组（1 到 200 项），按原顺序逐项交回；单项失败带这一项的错误码，不得挡住整批。
  - `files/stat` 对不存在的路径必须交回 `exists: false`，不是错误；`with_hash: true` 时文件项另带 `content_hash`（内容的 SHA-256）。
  - `files/read` 收 `path`、`offset`（缺省 0）与 `length`（缺省读到末尾，单次上限 16 MiB，超过按上限截短），响应正文必须是原始字节，响应头 `X-File-Size` 给文件总长；路径是目录必须按 `NOT_A_FILE` 拒绝。
- **DO-07** `files/write` 接收 `multipart/form-data`。`meta` 是 JSON，包含工作空间、`path`、`request_id` 及可选的 `create_new`。`content` 是原始字节，上限 50 MiB。元数据只进入请求体（SK-12）。设备按系统账户权限创建父目录并原子发布完整文件。普通写入取最后一次成功发布，`create_new: true` 启用系统排他原语，同名返回 `FILE_CONFLICT` 并保留原条目（DV-16）。成功交回 `size`、`content_hash`、`modified_at`。
- **DO-08** 改目录结构的入口：
  - `files/mkdir` 递归创建；已存在且是目录算成功，已存在且是文件按 `PATH_EXISTS` 拒绝。
  - `files/delete` 删文件或整棵目录；不存在交回 `deleted: false`，不报错。
  - `files/move` 收 `from`、`to`、`overwrite`（缺省 `false`）与 `request_id`；来源不存在按 `PATH_NOT_FOUND` 拒绝；目标已存在且没给 `overwrite: true` 按 `PATH_EXISTS` 拒绝；来源与目标都按 DO-04 判定。

建目录、删除、移动与执行命令使用原 POST 的 HTTP 响应核对回执。SDK 发送前核对当前授权，HTTP 禁止重定向和自动重发。完整且符合该路由形状的成功回执才能确认成功。配对的失败保留引擎明确提供的 `error`、`dispatch_stage` 和 `result_certainty`，包括 `sent/unknown` 下的具体失败码。SDK 在发送前拒绝时记录 `not_sent/not_executed`。发送后连接丢失、回执无效或无法确认当前授权时交回 `RESULT_UNKNOWN / sent / unknown`。具体失败码、HTTP 状态和说明文本不能单独证明设备已经执行或确定未执行。

<a id="executing-commands"></a>

### 执行命令

- **DO-09** `POST /v1/devices/exec` 的请求体必须带 `workspace` 定义，并收 `request_id`（必填）、`command`（必填）、`cwd`（缺省请求里空间的数据根，按 DO-04 解析）与 `timeout_ms`（缺省 30000，上限 600000，超过上限按 `INVALID_ARGUMENT` 拒绝）。交回 `exit_code`、`output`（标准输出与标准错误按到达顺序合并，上限 1 MiB，超出保留开头并标 `truncated: true`）与 `timed_out`。超时由设备结束命令并交回 `timed_out: true`，这是如实的结果，不是拒绝。命令执行不按设备类别区分；实际环境不支持请求时按 `DEVICE_UNSUPPORTED` 拒绝（DV-02）。引擎不认识命令内容：查 Git、装依赖都是产品自己拼的命令。
- **DO-10** 产品的命令不继承任何代理的权限边界；产品自己决定是否为本次命令生成沙箱策略，并在请求中明确下发 `apply_sandbox`、`sandbox_paths` 与 `outside_sandbox`。产品可以选择不套沙箱，但这必须是产品侧明确的策略结果，不是设备或引擎替产品猜测。设备的 `sandbox` 能力报告只说明本机支持的机制；产品请求了设备不支持的沙箱策略时必须明确失败，不得假装已隔离执行。产品自己的命令策略与智能体命令的权限、审批和沙箱策略分属两条链路。
- **DO-11** Direct 入口没有用户操作去重或重连续接语义。引擎不得自动重发设备请求，智能体接手已派发无结果的调用按 S-01/S-02 如实写 unknown，不重新派发。调用方明确再次请求就是新一次操作，设备可能再次执行；每次为新调用准备 clock/sample/deadline，不沿用单 Engine 的跨请求缓存作幂等校验，也不因相同 request_id 拒绝改参或回放旧结果。调用编号只配对本次请求与响应，不证明重发安全；SDK 应为显式新调用生成新 request_id，重用旧 ID 的入口请求仍按全新调用处理。引擎没有可供续期的原调用，不新增 `execution_intent` 或 `resume` 门槛、不保存跨节点请求账本。产品鉴权、设备授权与资源归属仍按既有契约核验，不因“无用户操作语义”而省略。

<a id="background-processes"></a>

### 后台进程

- **DO-12** `POST /v1/sessions/processes/directory` 从已提交目录读取当前登记和历史。首屏在同一授权快照返回 `registered`、`history` 和观察游标，两个页面均最多 64 项。每项含代理、进程、设备、说明、登记时间、启动调用编号、登记状态、运行状态和行版本。按代理、进程、设备和启动调用区分每次启动。历史登记时间取原启动时刻（epoch 秒），排除分叉复制的启动，回退保留本会话的启动和结局。
  - 页面游标独立于观察游标，绑定当前产品、会话、目录代次及分页用途。客户端按启动位置获取较早的登记或历史，合并时保留较新的行版本。历史页和补档均直接读取目录。
  - `POST /v1/sessions/processes/directory/updates` 接续已应用的观察游标。变更包含对应启动行及新游标，补档上限为 256 项。代次已变或超出补档上限时返回明确的重置结果。持续复核产品授权，撤权或会话归档时关闭观察。
  - `started_at`、`finished_at` 是设备声明的真实启动与退出 epoch 秒；`duration_ms` 是设备 monotonic 实测毫秒，直接保留原值，不按墙钟时间相减替代。启动声明可保存 `started_at`；当前登记的授权状态查询与结算 `origin` 可声明三项时间，结算来源在未读及消费后原样持久保留。非空结束统计须三项完整有效，并在同一来源信封原子提交后才有跨引擎重启的可信记录；设备 Runtime 存活可重新查询，设备 Runtime 崩溃且尚未提交结算的窗口不保证恢复。缺失或 null 输出 null，旧历史显示“未记录”；不从登记、工具记录、结算或消费提交时间补造进程时间。lost、abandon 无真实结束事实时保持 null。产品运行 elapsed 优先设备 started_at，可按登记时间显示登记 elapsed。
  - `state` 为 `running/exited/completed/failed/stopped/lost/unknown`。结局只取生产方的 `origin.outcome`；无登记且无结局为 `unknown`。只对当前登记行按所属代理的当前设备授权查询 `process_status`，并核对启动时捕获的设备与 Runtime 身份；设备确认 `running: false` 而未结算为 `exited`，查询失败或身份不符为 `unknown`。不查询历史设备，不从文本、日志末尾或登记删除推断结局。
  - `active` 仅在当前登记行经设备确认 `running: true` 时为 `true`，其余为 `false`。状态观测最多 4 并发，共用 3 秒 socket IO 目标预算；HTTP socket 连接、读取及响应体使用剩余预算，到期主动关闭已连接 socket。系统同步 DNS 解析没有取消入口，解析及连接准备可能超出预算，因此不保证整个列表请求 3 秒内返回。引擎等待已开始的解析结束并回收 worker，不遗留后台解析；未完成项保留 `unknown/false`，结束后已知历史照常返回。列表查询不结算、不删登记、不改变停止语义。产品取进程编号和展示状态只从此响应或进程快照拿，不从时间线工具正文解析。
- **DO-13** `POST /v1/sessions/processes/log`（`offset` 在 body） 是事件流（SSE，格式同 SV-03）。`session_id`、`agent_id`、`process_id` 三项是**定位键**（寻址用，见本规范"定位不是授权"），不是权限比较——引擎不做"进程必须由调用方本人启动"的校验（Q-0050 裁决，2026-11-13）；唯一保留的授权检查是产品归属（`_assert_read_owner`，跨产品拒绝）与普通文件读根。可选 `call_id` 是非空的启动调用编号：指定时只选该代理的精确启动，不被同 PID 的新登记覆盖；不指定保持活动登记优先，无登记且多个启动声明定位冲突时按 `PROCESS_NOT_FOUND` 拒绝。旧启动的句柄被后续启动替代时只读其捕获日志路径，无路径按 `PROCESS_LOG_UNAVAILABLE` 拒绝。先以活动登记定位启动调用，已结案时以该会话、代理的 `tool.ended.background_process` 声明定位设备与日志绝对路径（BP-12）；分叉复制的来源前缀只是流水副本，分叉会话内不形成新的定位条目。两处均无此进程时按 `PROCESS_NOT_FOUND` 以 JSON 400 拒绝，不变成事件流。
  - 先按定位键查启动声明，再从当前生效配置构造同名设备的授权连接。已结案进程不因活动登记删除而失败；活动及同一原认证 Runtime 保留句柄的历史日志优先走原 `process.log`，不要求 `file.read/file.stat`。句柄不可用或 Runtime 重启后，已落盘日志按原绝对路径、调用方已有的普通文件读取权限读取；当前数据根变化不改写路径，权限拒绝原样保留 `PERMISSION_DENIED`，不得扩大读取根。跨 Runtime 且无文件读权限的专属归档能力经 Q-0050 裁决不引入，无权限时保持 `PERMISSION_DENIED`。设备身份变更拒绝定位，不从当前设备补推。旧声明无路径时，核对原设备与 Runtime 身份一致后直接读原受控 `process.log`，不额外要求 `process.status`；原句柄明确不存在或身份已变化时按 `PROCESS_LOG_UNAVAILABLE` 明确拒绝，不能从工具正文提取路径。
  - 存储按会话、代理和进程编号定位结构化启动声明，确定启动调用后仅交回该调用的匹配声明。没有活动登记且未指定调用时，只取识别调用所需的候选和冲突证据。句柄复用检查只取足以确认替代的证据。
  - 产品 JWT 只在本次 HTTP 建连准入时验签并检查有效期；已认证日志观察连接及其专用设备读取适配器，持续复核当前产品存在、enabled、原 auth/key 双版本，不因原 JWT 到期中断。该回调只用于日志读取，不授予新的执行或停止权限；设备凭据、Runtime 身份及普通文件读根继续各自校验。真正撤权输出 `error {code: UNAUTHORIZED}` 并关流，授权数据库不可用输出 `DEVICE_UNAVAILABLE` 并关流；断线后的新请求仍须有效 JWT。
  - 流里每段输出一条 `log` 事件 `{data, base_offset, next_offset, mode?}`；新生产响应始终声明实际交付字节的 `base_offset`。原 `process.log` 的坐标始终是原输出累计位置：`base_offset` 大于请求 `offset` 时明确表示中间有缺口，允许继续读取保留尾部，不把缺口变成终止错误；即使缺口后没有字节，也先发送空正文的缺口帧，再发送结束帧。`next_offset` 是本段之后的原流位置，退休和截断不重置坐标。
  - 进入原路径文件回退时不能把原流游标直接当物理文件偏移。新观察首次非零 `offset` 无法判定坐标域，按 `PROCESS_LOG_UNAVAILABLE` 明确拒绝，提示用 `offset=0` 新开观察；不解析截断说明推导映射。从 0 新开时一次有界读取并固定不超过 2 MiB 的文件快照，超界或读取期间长度变化明确失败，不静默截短。此观察的每段声明 `mode=file_snapshot`，坐标是该固定快照的物理字节位置，重复读取和续读都用同一份快照，不切回原流；之后文件改写不改变本次观察。每段交付仍复核当前稳定设备身份和原 `file.read/file.stat` 授权，快照不绕过撤权。断线后的新观察只有在原流仍可用时才按旧 `next_offset` 续读；文件回退必须从 0 新开，不隐式换坐标。
  - 流一直跟随到进程退出：引擎用带等待的读日志（DV-17 的 `wait_ms`）向设备要下一段，有新输出立刻推，没有就等，不按固定间隔重读；进程还在跑时流不结束，等待期间每 15 秒写一次注释行心跳（`: ping`）。
  - 设备报告进程已退出且输出读到末尾时，发 `end` 事件（`reason: "exited"`）后关流；设备连不上时发 `end`（`reason: "device_unreachable"`）后关流。产品断开连接时，引擎在当前这次等待结束前停止向设备要下一段。
  - 日志流不判定进程结局：结局由引擎的等待者等出来并结算（BP-09、BP-03），读到 `exited` 只说明这一路跟随到了末尾。
- **DO-14** `POST /v1/sessions/processes/stop` 收 `agent_id`、`process_id` 与选填的非空字符串 `call_id`。提供 `call_id` 时，只允许停止当前登记行启动调用号精确相同的进程；登记行不存在或调用号不一致，必须在任何设备操作前按 `PROCESS_NOT_FOUND` 拒绝，不从历史启动声明恢复停止权限。不提供时保留登记行不在交回 `not_found` 的行为。必须按登记行的设备停止设备上的进程，且原稳定设备和 Runtime 身份必须与准备完成后的最终停止请求匹配；能力刷新不得把旧句柄发给新 Runtime。不同稳定设备按 `DEVICE_NOT_FOUND` 拒绝，无法确认 Runtime 归属按 `PROCESS_NOT_FOUND` 拒绝。当前授权通过的同一稳定设备明确交回原 Runtime 的 `runtime_ended` 事实时，按 BP-03 幂等结算原登记为 lost、wake=false，交回 `already_ended,reason=runtime_ended`；不发送停止，也不声明旧 OS 进程已终止。正常停止交回 `stopped`，不删登记、不写流水，结局仍由等待者按 BP-03 结算。设备上已经没有这个进程交回 `already_ended`；设备断线或鉴权失败保留真实错误码和原登记。

<a id="recording"></a>

### 记录

- **DO-15** 每次 `files/write`、`files/mkdir`、`files/delete`、`files/move` 与 `exec` 必须写一行结构化日志：调用方、设备、操作、路径（`exec` 记 `cwd`）、`request_id` 与结果码。不得记文件内容、命令正文与命令输出——命令里可能带密钥（全局安全边界）。

<a id="interface-list"></a>

## 接口清单

机器契约同样在 [`contracts/openapi.json`](./contracts/openapi.json)，与路由实现一一对应：`semantic/checks/openapi.mjs` 比对目录与 SDK 的表、规范路由表与 `openapi.json`，Rust 路由及其抛出的码由引擎自己的测试钉住。

| 路由 | 方法 | 做什么 | 关键参数与拒绝条件 |
|---|---|---|---|
| `/v1/devices/probe` | POST | 当场探活（DO-05） | 请求体带 `workspace` 定义；缺定义或类型不认识 `DEVICE_NOT_FOUND`；连不上是 `reachable: false` |
| `/v1/devices/files/list` | POST | 列目录（DO-06） | `workspace` + `paths` 1..200；逐项错误 |
| `/v1/devices/files/stat` | POST | 查文件事实（DO-06） | `workspace` + `paths` 1..200；`with_hash` 选填 |
| `/v1/devices/files/read` | POST | 按范围读原始字节（DO-06） | `workspace` + `path`、`offset`、`length`；单次 16 MiB；目录 `NOT_A_FILE` |
| `/v1/devices/files/write` | POST | 写原始字节（DO-07） | `multipart/form-data`：`meta` 带 `workspace`、`path`、`request_id`，`content` 是字节；50 MiB；`FILE_CONFLICT` |
| `/v1/devices/files/mkdir` | POST | 递归建目录（DO-08） | `workspace` + `path`；已是文件 `PATH_EXISTS` |
| `/v1/devices/files/delete` | POST | 删文件或目录树（DO-08） | `workspace` + `path`；不存在 `deleted: false` |
| `/v1/devices/files/move` | POST | 移动或改名（DO-08） | `workspace` + `from`、`to`；`PATH_NOT_FOUND`、`PATH_EXISTS` |
| `/v1/devices/exec` | POST | 执行一条命令（DO-09..DO-11） | `workspace`、`request_id`、`command` 必填；`DEVICE_UNSUPPORTED` |

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 请求里没带空间定义（本地设备尤其容易漏） | 拒绝，`DEVICE_NOT_FOUND` | DO-01 |
| 请求里带 `type: local` 但部署是云端形态（`server.local_devices` 不是 `allow`） | 拒绝，`DEVICE_UNSUPPORTED` | DO-01、CF-13 |
| 读 `../../etc/passwd` 或数据根外的绝对路径 | 照常读——这一侧不设路径边界；读不到时由操作系统返回失败 | DO-04 |
| 产品用传输公钥加密 HTTP 设备令牌后调用设备入口 | JSON 与 multipart 共用入站解密；合法令牌可用，明文或损坏信封按 INVALID_ARGUMENT 拒绝且不泄露令牌 | DO-01、CF-17、DO-03 |
| 探活一台关机的设备 | 成功返回 `reachable: false` 与错误码 | DO-05 |
| `files/stat` 一批里有一项不存在 | 这一项交回 `exists: false`，其余照常 | DO-06 |
| 读一个 100 MiB 的文件不给 `length` | 交回前 16 MiB，`X-File-Size` 是 100 MiB，产品按 `offset` 接着读 | DO-06 |
| 普通保存与仅新建遇到已有文件 | 普通保存原子发布完整内容。仅新建返回 `FILE_CONFLICT` 并保留现存条目 | DO-07 |
| 删除数据根 | 照常删——它只是落点基准，不是设备本身；设备之后照常可用，只是这棵数据树没了 | DO-08 |
| 产品改了代理工作目录里的文件 | 不写流水、不提醒代理；代理下次读文件看到新内容 | DO-03 |
| 调用方再次明确发送相同编号的 `exec` | 视为全新调用，重新备票；设备可能再执行，不要求意图字段，也不做用户或参数幂等校验 | DO-11 |
| 命令跑过 `timeout_ms` | 设备结束命令，交回 `timed_out: true` | DO-09 |
| 命令输出 5 MiB | 交回开头 1 MiB，`truncated: true` | DO-09 |
| 产品用 `exec` 写数据根外的文件、读 `~/.ssh` | 是否允许、是否套沙箱以及沙箱边界由产品策略决定；设备按请求中的策略和本机能力如实执行 | DO-10 |
| 设备没有 shell 能力 | 拒绝，`DEVICE_UNSUPPORTED`，不发请求 | DO-09 |
| 看日志时进程已经结束、结局已判出 | 登记行已删，拒绝 `PROCESS_NOT_FOUND` | DO-13 |
| 同一会话累积大量与后台进程无关的流水和未读消息 | 存储按页交付已提交目录，保留后台启动与结局 | DO-12 |
| 指定同编号的旧启动调用读日志 | 只读取这个启动调用的匹配声明与必要的复用证据；句柄被替代时按其原路径读取 | DO-13 |
| 看日志途中设备断线 | 发 `end`（`device_unreachable`）后关流；原流可用时带 `next_offset` 重连续读，需要文件回退时从 0 新开 | DO-13 |
| 旧日志游标遇到 Runtime 变更或原句柄消失 | 非零游标不能解释为压缩文件偏移，发送 `PROCESS_LOG_UNAVAILABLE` 错误并提示从 0 新开文件快照，不混入另一坐标域的字节 | DO-13、BP-12 |
| 日志输出被截断后原流出现缺口 | SSE 与 SDK 保留实际 `base_offset`，含空正文缺口帧；允许继续读保留尾部，退休前后原流坐标不变 | DO-13、BP-12 |
| 文件回退观察期间日志再次改写或读取权限撤回 | 同次从 0 开始的观察使用固定至多 2 MiB 快照，改写不换字节；每段仍复核原文件读授权，撤权原样失败 | DO-13、BP-12 |
| 看日志时进程还在跑、暂时没有输出 | 流保持打开、定期心跳；进程再输出时立刻推 `log` | DO-13、DV-17 |
| 进程输出很多、一直没人看日志 | 设备照常收集，进程不会因输出管道写满卡住；超出缓冲上界的最早部分丢掉，之后带旧位置读从缓冲最早处开始 | DV-17 |
| 停止一个已经退出、结局还没判出的进程 | 交回 `already_ended`；登记行留到结局判出或用户放弃 | DO-14、BP-07 |
| 停止成功 | 登记行不动；等待者读到进程已退出、判出「被停止」后按 BP-03 删行，代理收到通知 | DO-14、BP-09 |

<a id="key-trade-offs"></a>

## 关键取舍

- **空间定义随请求给，引擎不留空间表**：选了每个请求自带 `workspace` 定义（`id`、`path` 与完整的 `device` 定义：`type`、`root` 或 `base_url` + `token`——产品面没有会话配置可引用，直接带定义），引擎当场建连接、用完即弃。好处是空间集合完全归产品管：桌面形态声明本机目录、云端形态声明它自己的设备服务，引擎不需要登记，也不会因为"服务端配置里没有这台机器"而拒绝一个合法会话。代价是**明确接受的风险**：任何持有有效产品凭证的调用方都能让引擎连任意 `base_url`（服务端请求伪造），也能在北向形态声明 `type: local` 读写引擎所在机器。防线是部署侧的 `server.local_devices`（缺省 `deny`，云端不开）与产品凭证的发放范围；引擎不再替产品记一份空间白名单，也就不再有"白名单与实际不同步"这一类问题。
- **设备操作独立于代理执行**。产品入口以产品身份调用 Device。设备按系统账户权限运行文件原语。产品与代理普通写入同一文件时，以最后一次成功发布的完整文件为准。
- **执行任意命令，不做专用接口**：选了一条 `exec`，查 Git、装依赖由产品自己拼命令。否掉：每种需求一个专用接口（Git 探测、Git 状态……）——引擎得认识 Git，每多一种需求就多一条路由。代价是产品密钥能在设备上跑任意命令：部署是一个信任域（DO-02），产品后端本来就是声明这些设备的一方。
- **产品命令策略由产品决定**：产品命令不继承智能体权限边界；产品可以按用户、设备和操作类型选择沙箱策略，并把策略随请求下发。设备的沙箱报告只声明本机能力，不能替产品决定。这样产品可以保护普通脚本，也可以为明确的终端场景选择不套沙箱；代价是产品必须自己承担策略编排、用户授权和不支持沙箱时的错误处理。
- **日志用事件流、结局只认设备交回的事实**：选了 SSE 推送并按字节位置续读。否掉：产品自己轮询——每个界面都要写一遍间隔和续读；也否掉引擎按固定间隔重读设备——没有输出时也在请求设备，有输出时最多晚一个间隔才到，所以引擎改用带等待的读日志；也否掉日志流读到末尾就删登记行——设备连不上和进程结束在日志流里分不清，判定结局仍归等待者（BP-09）。
- **进程列表从登记行给**：选了专门一条列表入口。否掉：让产品从时间线工具卡里解析进程编号——那是消费方按正文推断（违反生产方声明原则），工具卡的形状一改产品就坏。
- **定位不是授权**：进程日志读取里，会话、代理、进程、调用四项只用来**找到**启动声明（哪台设备、哪个句柄、哪条日志路径），不构成"必须由调用方本人启动"的权限比较（Q-0050 裁决，2026-11-13：引擎不做用户/会话级归属校验，隔离只到产品归属；数据根可读性由分配声明承载）。否掉：按启动者身份拒绝——落盘日志本来就能用普通文件读根读走，同一份数据的专属读取路再拦归属只是摩擦，不增加安全性；也否掉"知道进程号即免一切检查"——寻址键仍要找到唯一启动声明，找不到或多处冲突按 `PROCESS_NOT_FOUND` 拒绝，这是消歧，不是授权。保留的产品归属检查与读根检查分别由 `_assert_read_owner` 与 `read_roots` 承担。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 设备操作入口 | 产品按工作空间直接调用设备原语的一组产品面路由；不属于任何代理 | 文件树、编辑器、命令、进程日志（DO-01..DO-15） |
| 信任域 | 共用同一份部署配置的产品密钥集合；空间定义随请求给，所以可见范围由调用方自己声明 | 空间可见范围（DO-02） |

<a id="industry-terms"></a>

### 行业术语

| 术语 | 定义 | 用途 |
|---|---|---|
| SHA-256 | 根据原始字节计算的内容摘要 | 写入与文件详情回执的 `content_hash` |
| 服务端请求伪造（SSRF） | 让服务端替攻击者去连它本来不该连的地址 | 不接受请求里带设备地址的理由（DO-01） |
