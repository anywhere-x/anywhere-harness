# 反向 WS 设备接入

[English](device-endpoints.md) | 中文

云端引擎无法直接访问桌面设备的监听地址。独立设备或产品宿主持有设备 Runtime，主动连到引擎；引擎仍是设备操作的请求方。通道只解决请求怎样送达，不替产品授予设备操作权，也不保存执行历史。

连接、帧、限额和持久字段的机器权威为 [`contracts/device-endpoints.schema.json`](./contracts/device-endpoints.schema.json)。设备操作继续使用执行设备环境规范 DV-26..DV-32 的唯一设备请求信封；请求配置使用 [`contracts/request-config.schema.json`](./contracts/request-config.schema.json)，设备引用边界见 DV-35。

<a id="access-and-stable-addressing"></a>

## 接入与稳定寻址

- **DE-01** 反向 WS 必须只经专用 `GET /v1/device-endpoints/connect` 升级连接，不接受 query；独立设备首帧 `device_hello` 携带独立随机生成的 256 位重连凭证、设备通信编号、运行实例和可选原 endpoint。首次注册无需产品身份或管理员签发的接入凭证，只能建立自己的通道，不能调用产品 API。产品托管通道首帧 `hello` 必须携带正常产品 JWT、稳定 `device_id` 与 `runtime_instance_id`，可带已保存的 endpoint。产品托管新连接必须按 DI-03 验证签名、有效期、当前产品 enabled 和原 auth/key 双版本，不新增 claim、用户身份或 deployment_id。通过连接认证只取得通道接入权，不取得产品业务 API 调用权或设备操作权。hello、连接、单帧、心跳和超时必须遵守接入机器契约的有界限额，不将 SK-10 的普通产品 JSON 规则套到设备通道上；认证材料不得进入 URI、日志或普通响应。
  - 宿主通过 SDK 将 Rust 设备连接到引擎，URL 遵守接入机器契约。`wss://` 使用标准 TLS 验证。`ws://` 默认仅允许 `localhost`、`127.0.0.1` 和 `::1`。宿主仅可为明确选择明文传输的连接传入布尔值 `allowInsecureWebSocket: true`，允许其使用显式的非回环 `ws://`。任一连接 URL 必须以契约路径结尾，可保留宿主声明的部署前缀，不得含 URI 凭据、查询串或片段。该地址策略同时适用于独立设备和产品托管通道。明文许可不改变各自的接入凭证和逐操作设备授权。
  - 排空期间，合法升级请求收到 HTTP 503，响应为 `{"error":"DEVICE_UNAVAILABLE"}`。已建立的通道用 WebSocket 关闭码 1001（Going Away）退出。如果关闭打断升级或首帧交换，传输可能在通道建立前结束。
- **DE-02** 独立设备按重连凭证原始字节的 SHA-256 唯一绑定，由引擎分配 endpoint。首次确认丢失使用原凭证找回原地址。带 endpoint 时必须已有匹配绑定，凭证不符或通信编号不符均拒绝，不移交连接。首次合法 `hello` 未带 endpoint 时，引擎必须在数据库按已认证的 `(product_id, device_id)` 原子 get-or-create 稳定绑定；该二元组在整个目标引擎服务的全部节点唯一，并发首次连接或确认响应丢失后重连必须返回同一 endpoint。`product_id` 取自通过验证的 JWT，`device_id` 取自产品宿主本次声明的 hello。引擎保存这两个值对应的寻址绑定。提供 endpoint 时，引擎校验它已绑定该产品和设备编号。endpoint 是不编码节点、连接或权限的不透明寻址字符串。产品宿主保存返回值及其目标引擎绑定，后续重连复用，模型不得看到。携带原 endpoint 重连时，连接层必须在交付保存和接受派发前核对响应地址与原值完全一致。地址不符以 `DEVICE_PROTOCOL_VIOLATION` 拒绝，不自动申请新地址。同一绑定首次保存成功后只允许重复确认原值，迟到的其他地址不能覆盖它。Runtime 不为保存它主动创建身份文件；Local/HTTP 的配置引用仍只要求配置内唯一。

<a id="database-routing-and-connection-replacement"></a>

## 数据库路由与连接替换

- **DE-03** endpoint 的稳定绑定与当前连接必须由 DB-03 的接入层 Store 端口唯一拥有，SQLite、PostgreSQL 与 MySQL 提供同一原子语义。`device_endpoint_bindings` 必须保存 `endpoint/binding_kind/product_id/device_id/reconnect_digest/created_at`。endpoint 唯一。`product` 绑定按 `(product_id, device_id)` 唯一；`device` 绑定只保存重连凭证摘要而非原文，摘要唯一，产品编号和连接上的产品版本为空；`device_endpoint_connections` 必须按 endpoint 保存唯一当前 `connection_id/runtime_instance_id/owner_node_id/rpc_url/rpc_credential/product_auth_version/product_key_version/connected_at/expires_at`。路由凭证必须是独立随机 256-bit bearer，以共享主密钥环的 `$secret` 信封密封，不能包含或派生自产品 JWT、设备 bearer；缺少密钥环不得接入或远端派发。连接到期写入、比较与清理必须只用数据库时间，只返回未到期路由；续期和删除必须比较 endpoint 与 connection_id，每次过期清理不得超过契约批量且不得删稳定绑定。两表不得成为设备定义目录、工作空间目录、权限表、执行台账或结果缓存，不得保存数据根、资源清单和请求结果。
- **DE-04** 同一合法绑定的每个新认证连接必须以新的随机 `connection_id` 原子替换当前连接，包括 `runtime_instance_id` 已变化的情况；不得要求人工确认接管。connection_id 是连接代次，`node_id` 只定位持有 socket 的节点，不能代替代次校验。替换后旧连接不得取得新的派发权，迟到续期或 close 不得续活、删除或覆盖新路由；后续新调用定位新连接。连接替换、关闭与撤权不得默认 kill 旧 job；原设备、Runtime、进程、PTY、MCP 和观察句柄的归属仍按设备协议核对，不得把旧句柄绑定给新 Runtime，也不得把连接替换解释成旧 OS 进程已结束。

<a id="cross-node-dispatch-and-current-authorisation"></a>

## 跨节点派发与当前授权

- **DE-05** 任意引擎节点或执行进程必须从数据库当前路由定位持 socket 节点，并至多发送一次有界 JSON RPC；跨节点地址必须由 `server.device_rpc_url` 明确声明，单监听实例使用其实际绑定地址。内部 `POST /v1/device-endpoints/dispatch` 必须无 query，仅接受本连接独立路由 bearer，不得接受产品 JWT、endpoint 本身或设备 bearer 作为 RPC 授权。按 endpoint 定位连接，接入产品不得作为调用产品的筛选条件。跨节点请求必须独立携带经引擎认证的调用产品及其授权和密钥版本，操作上下文必须与之相符。持 socket 节点在发字节前必须再次核对数据库当前 connection_id、通道接入授权与调用产品当前授权；路由改变、转发失败或结果丢失不得触发重定向、重试或重放。文件、资产、MCP 和观察字节必须在同一认证、有界通道内按契约编码传递，不得塞入现有 MessageBus；现有 Bus 仍仅作可丢提示，不授派发权、不保存结果。
  - 持有节点验证内部 RPC 请求头和该请求的正文字节数后读取正文。独立操作可同时在途，回复按编号配对并交付给各自的 HTTP 请求。单帧上界与各请求的累计期限继续适用。关停停止准入，并以 HTTP 503 和 `{"error":"DEVICE_UNAVAILABLE"}` 取消未完成的正文读取。已派发后缺失可信回复仍按 DE-06 收口。
  - 已带原派发截止的操作，跨节点转发时使用当前连接认证身份回执中采样的持有节点单调时钟，按接入机器契约把原截止保守换算到该连接。持有节点用换算后的截止约束接收、排队和请求写入，最迟到截止拒发。时钟证据缺失、无法换算或连接代次变化时明确拒发。设备原请求的 DV-31 票据和指纹保持原样。已完整派发的操作在本节点和跨节点都按同一个操作预算公式等待配对回执。先到的派发截止只终止尚未发送的请求或未写完的帧，缺可信回执仍按 DE-06 结案。
- **DE-06** 独立连接只续期自己的有效连接代次，不依赖产品存活。产品托管连接必须每 2 秒复核当前产品存在、enabled 和建连时原 auth/key 双版本，授权陈旧最迟不得超过 5 秒；已有连接不因原 JWT 自然过期而中断，产品托管新连接仍须有效 JWT。通道接入授权撤销必须停止后续派发并关闭通道，授权数据库不可用必须 fail-closed，不把不可确认当允许。调用产品被撤权只拒绝它的请求，不得关闭其他调用方的有效通道。通过引擎认证的不同产品可凭同一 endpoint 和有效设备令牌在设备授权范围内操作，不获得彼此的进程、终端和观察资源。每个设备操作、控制请求与观察批次仍必须携带并验证当前设备授权、本地政策、真实路径和资源归属；长观察空闲不超过认证契约 5 秒重验，取消观察只释放观察资源、不杀 job。缺结果必须保留可信生产方声明的 `dispatch_stage/result_certainty`：仅明确未发送且未执行的证据可声明 `not_sent/not_executed`，已发送后断线、超时或非法结果必须保留 `sent/unknown` 并按 EX-04、DV-30 收口，不自动重放、不新建请求账本、不以重新读取文件证明原副作用不会迟到。

## 异常和边界场景

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| 首次连接并发或确认响应丢失 | 同产品与稳定设备只取得一个 endpoint；宿主保存，模型不见寻址与凭证 | DE-01、DE-02 |
| 重连确认返回不同的 endpoint | 连接不可用，拒绝保存和派发，保留原 endpoint | DE-02 |
| hello 非法、冒用 endpoint 或通道超过限额 | 按接入契约拒绝，不产生越权绑定、不开放产品业务 API | DE-01、DE-02 |
| 反向连接 URL 为非回环明文或含禁止成分 | 非回环 `ws://` 必须明确选择明文传输。错误的协议、路由、URI 凭据、查询串或片段始终被拒绝 | DE-01 |
| 跨节点调用遇到不同 Runtime 的合法重连 | 新认证连接原子替换；新调用走当前路由，不要求人工接管、不 kill 旧 job | DE-03、DE-04、DE-05 |
| 旧 close、续期或到期清理晚于新连接 | 只处理原代次或过期行，新路由和稳定绑定保留，node_id 不作 fence | DE-03、DE-04 |
| 跨节点转发到达原派发截止 | 持有节点及时拒发并提供可配对的未发送回执，缺可信回执时保留结果未知 | DE-05、DE-06 |
| 跨节点复制已写入但确认丢失 | 保留 sent/unknown，不重放、不回退；重连与重读均不能证明旧写入已停止 | DE-05、DE-06 |
| 两个产品用不同设备引用访问同一 endpoint | 有效设备令牌允许两者按各自身份访问；错误令牌不能执行，调用方撤权不牵连其他调用方 | DE-05、DE-06 |
| 产品 JWT 到期、产品撤权或授权数据库不可用 | 既有合法连接不受自然到期影响；真正撤权或事实不可确认时有界停止派发 | DE-01、DE-06 |
| 已连通设备的控制或观察授权失效 | 当前操作和每批观察拒绝；观察取消不杀 job，旧 Runtime 句柄不迁移 | DE-04、DE-06 |

<a id="key-trade-offs"></a>

## 关键取舍

独立通道允许首次自注册，凭独立重连凭证恢复；产品托管通道使用普通产品 JWT，逐操作设备授权继续独立验证；否掉新增 JWT claim、endpoint 兼任秘密与“socket 在线即能执行”。选择数据库唯一稳定绑定和随机连接代次，否掉不同 Runtime 的人工接管、node_id fence、Redis 路由权威及执行端自建身份文件。

选择当前路由上的一次有界转发，字节也走同一通道；否掉现有 MessageBus 承载命令、透明重试和执行结果账本。连接替换只换送达路径，既有 job 与资源句柄各守原生命周期。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 |
|---|---|
| endpoint | 目标引擎按连接绑定发放的非秘密稳定寻址字符串；与配置内设备引用的区别见 DV-35 |
| 连接代次 | 当前物理连接的随机 connection_id；用于排除旧连接的续期、关闭与派发 |
| 路由凭证 | 仅授权一次连接跨节点转发的独立随机 bearer；不授设备执行权 |

<a id="industry-terms"></a>

### 行业术语

| 术语 | 在本章的含义 |
|---|---|
| 原子替换 | 并发可见的当前连接只在一次数据库操作中从旧代次变成新代次 |
| fence | 必须匹配当前连接代次才允许改变路由或派发的边界 |
