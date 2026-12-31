# 统一 Device

[English](unified-device.md) | 中文

本章规定 Local、HTTP 与 WS 共用的设备操作契约。操作及能力事实由 [device-operations.schema.json](contracts/device-operations.schema.json) 定义，认证结构由 [device-authorization.schema.json](contracts/device-authorization.schema.json) 定义。设备绑定和 MCP 执行事实登记在 [devices.json](contracts/devices.json)。设备按宿主授权和运行环境应答，发布产物以实际运行结果验收。

<a id="the-one-set-of-operations-and-their-boundary"></a>

## 唯一操作与边界

- **DV-26** 设备操作使用随包契约声明的协议版本。版本号只在生成的 manifest（`packages/device-protocol/contracts/manifest.json`，由 `contracts/device-operations.schema.json` 生成）中声明一次，本章有意不重复它：正文里的数字是第二份副本，可能与对等方实际据以配对的那一个不一致。HTTP 和 WS 请求含稳定 `device_id`、`runtime_instance_id`、`request_id`、`operation`、`authorization` 和 `params`。除已鉴权的 `capabilities` 发现外，固定实例和完整的受理时钟、样本与期限必填。本机私有通道采用 [device-local-frame.schema.json](contracts/device-local-frame.schema.json) 定义的、`ipc_version` 由同一 manifest 声明的帧。专用管道已选定执行端，启动参数、握手、普通请求、观察、控制和回执均不得携带设备编号。宿主保留自己的绑定，按运行实例、请求编号和操作配对回执。进程与终端查询由宿主先核原绑定，只向执行端提交原运行实例编号。同一产品宿主执行环境内的本机引用共用一个 Runtime，每次调用独立指定数据根和授权上下文。握手声明环境事实。文件与命令按各自调用授权和设备实际应答执行。普通请求携带五键 `auth_identity`，由发起方从已核验的调用上下文投影。配对只由版本决定。Engine 和 SDK 在发送第一条请求前，把设备的 `ipc_version` 和 `protocol_version` 与契约声明的比对，任何一项不匹配都拒绝配对；不比对、不携带、也不要求任何契约摘要。契约凡是对端可感知的改动都必须升版本，Engine、Device 和 SDK 同批发布。本机观察控制 `observation.next` 和 `observation.close` 使用 [local-observation.schema.json](contracts/local-observation.schema.json) 定义的专用帧。操作清单和逐操作参数、结果、错误均以机器契约为准。握手交付运行环境事实。命令规划使用设备声明的 Shell 与语法，进程和 MCP 由目标设备应答。交互终端与实时命令输出的调用由设备按实际环境和本次授权应答。
- **DV-27** `directories` 和 `directory_status` 是设备一次探测确认的常用目录事实。`home`、`tmp`、`desktop`、`downloads`、`documents`、`pictures`、`music`、`movies` 均声明 `available`、`missing`、`unsupported`、`error` 或 `unknown`。`available` 对应设备上真实现存的绝对路径。其他状态省略路径。探测失败保留失败状态。文件原语按系统账户权限执行。
- **DV-28** Local、HTTP 和 WS 的操作、控制与观察先核当前凭证、授权身份和资源归属。本机私有通道把这一授权交给共用分发器。远端入口按认证机器契约校验，网络连接与设备编号只用于定位。文件访问取决于设备系统账户权限（DV-16）。长流每批及空闲时按认证契约在 5 秒内复验授权。撤销授权后的资源生命周期仍按该操作的关闭规则处理。

<a id="request-pairing-and-controlled-execution"></a>

## 请求配对与受控执行

- **DV-29** request_fingerprint固定为小写十六进制SHA256(UTF8(RFC8785-JCS(P)))。HTTP 和 WS 的 P 全部且仅有 protocol_version/device_id/runtime_instance_id/request_id/operation/params/admission_clock_id/admission_sample_id/admission_deadline_at/auth_identity。auth_identity 固定为 `kind`、`product_id`、`session_id`、`agent_id`、`authorization_context_id` 五键，从原合法 context 复制。合法缺席仅在投影内写 `null`，不造会话。本机私有通道的投影不含 `device_id`，保留其余九键；无受理时钟，三个时钟键都写 `null`。排除product_auth_version/product_key_version、整个device_auth、stage/transport、路由/代次/节点/连接和当前policy元数据；轮换另验当前授权，不代入新版本重算原指纹。params保持原wire值，不做后来的realpath/default注入。使用标准RFC8785实现及向量，拒重复JSON成员、孤立代理码和非有限数，不能以任意JSON.stringify顺序替代JCS。
- **DV-30** 设备在内存中保留进程、终端、MCP 连接和观察状态，并声明 `request_dedupe=false`。重启产生新的 `runtime_instance_id`，旧句柄失效。已发出的副作用缺少可信结果时按 `RESULT_UNKNOWN` 处理，重新执行须由调用方显式提交。数据根承载明确请求的文件、资产、命令副作用及 BP-12 的输出日志。设备自身运行无需身份文件、请求账本、日志或缓存。

<a id="the-acceptance-clock"></a>

## 受理时钟

- **DV-31** 首次逻辑调用方经已鉴权capabilities取得设备生产的admission_clock_sample，domain明确为device_runtime_monotonic；RFC3339只是设备单调域标签，不假设产品/设备/节点/PG墙钟一致。固定设备样本S后选D=S+h，默认30s、硬上限300s；clock/sample/D进入本次请求指纹，一次已经构造的设备请求不修改其准入证据。Direct 引擎入口不提供重连续接或原票续期：引擎不自动重发，已派发调用接手时缺结果记 RESULT_UNKNOWN；调用方明确再发是全新操作，重新备票和期限，SDK 为显式新调用生产新 request_id；即使入口收到重用 ID 也按新调用处理，不按用户、正文或内存票据做幂等校验，不要求 new/resume 字段。设备用内存中的样本或私有签名验证330s内的样本；计时源不连续或无法验证就拒绝执行，不以改offset续同clock。调用侧记录单调RTT与收到后elapsed验证设备时间区间，上界必须严格小于D。跨D拒绝ADMISSION_TIME_UNCERTAIN，无截止宽限。exec.timeout_ms从实际执行起另算。样本不记录请求是否执行，不构成去重或恢复账本。同一不可变授权绑定与 Runtime 实例的终端操作可共享近期已验证的样本。每次新操作仍构造独立请求和指纹，受理截止与设备验证沿用同一规则。

<a id="control-streams-and-delivery"></a>

## 控制、流和交付

- **DV-32** 流用stream_id、十进seq、绝对安全整数字节base_offset/next_offset；过旧游标声明gap，不按字符数猜偏移。关闭输出订阅只释放对应的观察句柄。HTTP 随响应流关闭而释放。本机 IPC 用 `observation.close`，反向 WS 用 `/v1/device/observations/close`。反向 WS 核对连接、订阅归属和当前授权。命令、后台任务、交互终端与 MCP 的生命周期各自独立。exec.yield是独立当前授权的新control request，按原exec request_id及fingerprint定位同一物理进程，原exec须允许转后台；它仅交付inbox让位事件，yield_requested不等于已转后台，最终backgrounded/process_id/reason由原exec结果声明，预算竞争返回真实reason。HTTP也只使用POST /v1/device完整请求，operation=exec.yield；不提供/exec/yield等别名，其他传输使用同operation，不建WS私有语义。PTY输入最近4096窗口内同ID异bytes冲突；resize按序号，不因迟到尺寸倒退；MCP保持消息边界，不当字节日志重放。
- **DV-33** 发布的 Device 平台包携带对应平台的 Rust 执行器。Node SDK 使用宿主 Node，并经私有 IPC、HTTP 或反向 WS 调用统一协议。Rust 执行器与 `@anywhere-x/device` 的命令行都叫 `anywhere-device`，不是同一个程序：前者是平台包携带的执行器，后者运行一个独立设备的 Node 程序（RT-02）；写 `anywhere-device` 的文档要说明指的是哪一个。部署包只分发本平台执行所需的产物。文件、后台日志和资产按本次请求写入。Runtime 退出后旧句柄失效。关闭观察只结束观察，资源退出由 Runtime 的生命周期管理。

  前台命令可显式选择 `exec.log` 观察。设备声明此可选操作后，引擎在原 `exec` 中提供本次派发独有的 `output_observation_key`；缺少能力时仍按原请求取得最终回执。每次读都验证当前授权与原 Device Runtime、主体、请求编号和观察键；缺失或归属不符只交回空的 `unavailable`。观察键仅用于设备传输，不进入日志、公开事件和回执。设备从原命令管道持续采集标准输出和标准错误，观察者按累计字节游标取有界窗口。过旧游标用较大的 `base_offset` 声明缺口。读口关闭、请求取消和传输断开只影响观察。前台输出窗口随原调用结束而退休；转后台时同一进程及窗口接续 `process.log`（BP-12）。原 `exec` 回执仍独立声明结局。

<a id="file-publication-and-result-certainty"></a>

## 文件发布与结果确定性

- **DV-34** Local、HTTP 和 WS 文件原语使用设备进程当前系统账户的实际权限。`root` 只解析相对路径。范围读取提供有界字节。普通 `file.write` 在目标文件系统原子发布完整文件，最后一次成功发布决定内容。`create_new: true` 由设备调用操作系统的排他发布原语，同名冲突时返回 `FILE_CONFLICT` 并保留原条目。设备以 `file_create_new` 声明排他发布能力，缺省为 false。设备调用不使用编辑基准摘要或跨文件发布锁。

  `file.write` 回执用 `result_certainty` 声明结局。缺席时为 `unknown`。`accepted`、`running`、`unknown`、`cancelled` 只允许 `unknown`，`completed` 必须明确声明 `known`，`rejected` 只允许 `not_executed`，`failed` 只允许 `not_executed` 或 `unknown`。`completed` 只交回成功结果，其他状态不得携带成功结果。`RESULT_UNKNOWN` 不得与 `not_executed` 同时出现。调用方核对回执的请求、设备和 Runtime 身份，以及 `size`、`content_hash` 与实际提交字节的长度和 SHA-256。派发后回执丢失、矛盾或无法匹配均按 `RESULT_UNKNOWN` 结案，保留请求及已验证的设备和 Runtime 身份。由调用方显式发起新操作。读取当前内容和取消观察均无法证明此前的写入不会迟到发布。

## 异常和边界场景

`exec` 和 `terminal.open` 的生产方必须明确声明 `result_certainty`。`completed` 必须为 `known`，只携带成功取得的操作结果。命令退出码非零时，引擎仍获得了可信的命令结果。`rejected` 的显式声明只允许 `not_executed`，`failed` 只允许 `not_executed` 或 `unknown`。远端失败回执省略该字段时按 `unknown` 处理。`accepted`、`running`、`unknown` 和 `cancelled` 只允许 `unknown`。这些非完成状态不携带操作结果。错误码 `RESULT_UNKNOWN` 不得与 `not_executed` 同时出现（EX-04）。

| 场景 | 结果 | 约束 |
|---|---|---|
| 普通覆盖、仅新建和回执丢失 | 普通覆盖取最后成功发布的完整文件。并发仅新建只有一个成功，已存在则保留原内容。缺回执按结果未知结案。 | DV-34 |
| terminal.status 带成对 original_* 且原 Runtime 实例不是当前实例 | 交回 state=lost,reason=runtime_ended 事实，原样带原终端、稳定设备与 Runtime 身份；不回 RUNTIME_INSTANCE_MISMATCH | DV-53 |

<a id="standalone-device-package"></a>

## 独立设备包

没有桌面产品的机器也需要提供工作文件。设备包使用同一 Rust 执行端；设备的连接身份不属于会话。

- **DV-51** `@anywhere-x/device` 公开 Node 启动接口与 `anywhere-device` 命令。全局安装和导入不得自动启动服务或创建身份。`config`、`start`、`status`、`stop`、`restart` 共用一个配置目录；只有显式启动初始化凭证。HTTP 明文仅限回环，HTTPS 使用指定证书，反向 WS 由连接层直连引擎。非回环明文 WS 默认拒绝。交互配置必须先说明凭证和数据被窃听、篡改的风险，确认后只为本次选择的地址保存明文许可，重启复用。拒绝或未明确同意时保留原配置。非交互调用需显式传 `--allow-insecure-ws`，Node 接口使用 DE-01 的 `allowInsecureWebSocket`。配置失败指出原因，不回显未校验的输入。默认提供 DV-02 的全部操作，不需要开启命令或 MCP。设备操作令牌只证明操作该设备的权限，不携带操作等级；已有令牌和 endpoint 继续有效。重连凭证不能代替操作令牌。仅显式获取操作令牌，状态、日志和命令行参数不得泄露令牌、私钥或重连凭证。不得弹出系统授权框。无法保证静默访问系统凭据库时使用当前用户私有目录，允许 `identityDir` 或 `--identity-dir` 指定独立绝对目录。连接层在首次注册之前持久化随机重连凭证，与操作令牌分开；同一目录的不同引擎地址独立保存绑定。损坏或不可访问的身份不得静默替换。重启恢复原地址，不把旧实例的资源交给新实例。停止只允许作用于已验证的本实例，不能凭陈旧进程号杀进程。

- **DV-53** `terminal.status` 带成对 `original_device_id/original_runtime_instance_id` 且原 Runtime 实例不是受理本次请求的实例时，设备必须交回 `terminal_runtime_ended` 事实（`state=lost,reason=runtime_ended`），原样带请求给出的原终端、稳定设备与 Runtime 身份，三种传输一致：私有 Local 绑定用自身实例比对 `original_runtime_instance_id`，HTTP 与 WS 在已验证的稳定 `device_id` 之下比对。这种情况不得回 `RUNTIME_INSTANCE_MISMATCH`。该事实只在当前凭证、授权身份与归属校验通过之后产生（DV-28）；成员非法、成员不成对或稳定设备不同仍然拒绝，原实例就是受理实例时绝不产生该事实。该事实说明原句柄已不可恢复，不证明 OS 子进程已终止，也不授予对旧句柄的控制。

<a id="edge-cases-and-evidence"></a>

## 异常与证据

Engine 会话配置中的 `type: local` 由 Engine 进程持有的 Runtime 直接派发，不转换成产品设备 HTTP 地址。产品文件浏览与交互终端直接调用设备 SDK；SDK 拥有操作清单、scope 校验、授权和终端序列语义，产品提供宿主授权范围及设备身份并创建、持有、关闭实例。Engine 与产品各自拥有独立的内存实例；配置引用目录不构成设备持久化空间。

历史配置按其中明确声明的设备类型恢复；已保存的 HTTP 定义仍为 HTTP，不能按设备名称或 loopback 地址推成 Local。新配置在既有配置生效边界进入，不能改写历史流水或把旧实例的进程、PTY、MCP 身份绑定到新实例。

远端 PTY 恢复使用 `terminal.status` 的成对 `original_device_id/original_runtime_instance_id`，由当前授权通过的同一稳定设备明确交回原实例的 `state=lost,reason=runtime_ended` 及原终端、设备和 Runtime 身份。产品只在逐项核对这个事实后将旧终端标为 lost；不再向当前实例发送旧终端的输入、输出或停止。不同稳定设备、身份缺失、鉴权拒绝和网络失败均保留真实错误，不能从 Runtime mismatch 猜测原终端退出。lost 表示原句柄已不可恢复，不证明 OS 子进程已终止。设备按 DV-53 产生该事实。

| 场景 | 必须结果 | 约束 |
|---|---|---|
| 另一个协议版本、缺必需原语 | 明确拒绝，不ready | DV-26、DV-33 |
| current凭证撤销 | 拒绝执行，不借旧授权 | DV-28、DV-30 |
| 同请求轮换产品钥/credential封装 | 原指纹不变，当前授权另验 | DV-29 |
| 设备重启或响应丢失 | 结果未知，不自动重发，不恢复旧句柄 | DV-30 |
| now区间跨截止或计时源无法验证 | 拒绝过期操作，不提供执行历史恢复 | DV-31 |
| inbox让位与预算/自然退出竞争 | 不重启进程，返回真实原exec结果 | DV-32 |
| PTY观察断开/输出截头 | 资源继续，游标绝对位置及gap明确 | DV-32 |

当前协议包证据：`npm test -w @anywhere-x/device-protocol`覆盖正式25操作参数/结果、拒绝另一个协议版本、标准JCS、严格JSON、轮换指纹、exec.yield与clock；只证明协议绑定，不冒充Runtime、Local/HTTP集成、WS或平台安装验收。DEV-006～020功能完成必须单列实现/自动测/构建/实机证据。

<a id="glossary"></a>

## 术语表

- **机器权威**：唯一参数、结果、错误和结构定义；包内contracts只是构建副本。
- **设备域时间**：同Runtime单调clock的标签，不是跨主机同步UTC。
- **受控执行端**：按已鉴权请求执行操作，只保存活资源的内存状态，不拥有请求执行历史。
- **让位**：把同一执行交回后台，不是启动第二次命令或取消观察。

- **发布确定性**：生产者声明文件是否确定未写入、确认完成或仍不能确认；未知时调用方暂停，不凭错误名称猜测。
