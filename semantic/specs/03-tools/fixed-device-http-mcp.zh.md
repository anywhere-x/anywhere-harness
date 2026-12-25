# 固定设备 HTTP MCP

[English](fixed-device-http-mcp.md) | 中文

HTTP MCP 的 URL 在哪里访问，决定 `127.0.0.1` 指向哪台机器。产品可以把连接固定在自己声明的设备上；代理切换工作空间后，MCP 仍连接原设备本机的服务。设备接入、设备操作授权和 MCP headers 中的上游认证各自成立，不能互相替代。

请求配置以服务接口的 `contracts/request-config.schema.json` 为唯一形状，设备 MCP 操作以执行设备环境的 `contracts/device-operations.schema.json` 为唯一 wire 契约。连接池的通用生命周期仍按 TL-21..TL-26，清单发现仍按 TS-05、TS-06。

<a id="execution-location-and-protocol-lifecycle"></a>

## 执行位置与协议生命周期

- **TL-28** HTTP MCP 声明可选 `device`，必须引用同份生效配置的 `devices.list[].id`；指定后必须固定由该设备连接 URL，不随调用代理的工作空间或当前目录改变，也不要求该设备列入 workspaces。省略 device 必须保持引擎直连，不能暗中选当前设备。Local/HTTP/WS 使用同一授权设备端口，不按设备类型限制 MCP。设备侧必须承接完整 MCP 生命周期：initialize、initialized、按能力发现 tools/resources/prompts、调用、协议会话头与版本、取消通知及关闭/DELETE 都在同一执行点完成，不得让引擎另行直连部分协议。设备 `mcp.open` 必须使用正式封闭 HTTP 分支，保留旧 STDIO command/env/cwd 参数形状，不提供任意 HTTP/TCP 代理。`_meta.workspace` 仍按 TL-09 声明调用代理当前所在位置，不得改成 MCP 执行设备；图片落点仍按 TL-27。

<a id="model-declaration-of-mcp-tools"></a>

## MCP 工具的模型声明

- **TL-32** 当前模型清单与 Context 在 MCP 工具原说明末尾标明工具类型。HTTP MCP 一律附加 `[HTTP MCP]`，参数模式沿用上游声明。STDIO MCP 附加 `[STDIO MCP]`。STDIO 设备选择及其对文件和运行环境的影响由引擎提示词说明。STDIO MCP 的模型参数保持上游业务字段的层级，在顶层增加必填的引擎保留字段 `$device_id`，类型为字符串，模型清单与 Context 均不枚举设备（TL-04）。调用时引擎校验其值匹配生效配置的设备编号。引擎按此字段结合 DV-24 选择设备，移除该字段后按原模式校验并传递业务参数。缺失、未知或能力不符时明确拒绝。审批冻结原参数、目标设备的真实身份及已验证目录，批准后复核原执行点再派发。模型声明保留上游模式的方言、约束及本地引用含义。任一 STDIO 工具声明同名顶层参数时，整个工具源拒绝装载，错误码 `mcp_parameter_conflict`，且说明 `$device_id` 是引擎保留字段。嵌套对象中的同名字段是业务数据。已提交的清单发现记录保留上游声明。

<a id="device-side-connection-pool"></a>

## 设备侧连接池

- **TL-29** 固定设备 HTTP MCP 必须由该设备 Runtime 的池唯一管理，匹配范围必须包含真实设备 binding、Runtime 实例、已认证设备授权域，以及解封后实际生效的 URL、headers、timeout_s 和 stateful；stateful=true 另加已鉴权会话范围，false 不加 session_id，但不得跨授权域共享。设备显示引用相同、URL 相同、endpoint 相同或密文信封相同均不能替代真实 binding 与当前授权核对。headers 名大小写与对象键顺序归一、等效缺省和密钥仅重封存的匹配沿用 TL-22；name、meta、agent_id、run_id、单次调用参数和清单结果不得加入 HTTP Key。相同范围内主子代理跨 run 可复用，真实 binding、Runtime、授权域或生效参数变化必须隔离；不透明池 Key、headers 与凭证明文不得进入日志或普通响应。同 Key 并发创建、120 秒完整空闲期、active 计数、单请求取消、失效与关闭仍必须遵守 TL-24..TL-26；设备重启不得恢复旧 MCP 句柄。池复用不得改变每 run/source 一次完整清单发现及成功、失败均复用的规则，重连只恢复协议握手，不重探已保存清单。

<a id="failure-and-approval-resumption"></a>

## 失败与审批恢复

- **TL-30** 显式固定设备的未知引用、离线、能力不足、当前设备授权拒绝、Runtime 变更和 MCP 协议失败必须按生产方声明保留真实阶段与错误码，不得从正文猜测，不得回退引擎、当前工作空间或另一设备。准备失败必须进入本 run 该源的 failed 发现记录，实际调用失败进入本次 tool.ended；已发送且缺可信结果必须保留 sent/unknown，不自动重放。设备授权与 MCP 上游认证必须分别核验；连接在线或 MCP headers 合法不能绕过设备授权。审批针对本次已准备的调用。批准或跨节点恢复后，仍使用审批时的执行绑定和生效参数，并复查当前授权。授权失效或原执行实例不可用时，本次调用失败。设备跨次连接的稳定身份由产品负责（DV-35）。停止、失权和取消只按既有收尾及 best-effort MCP 取消处理，不能宣称外部副作用已回滚，也不能恢复原推进者的写行权。

## 异常和边界场景

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| HTTP MCP 固定隐藏设备且代理切换空间 | 全部协议仍在指定设备；loopback 指该设备，meta.workspace 仍指代理位置 | TL-28 |
| 固定设备引用未知、离线、凭证无效或宿主拒绝操作 | 明确失败，不回退其他执行点；准备失败与调用失败分别记录 | TL-28、TL-30 |
| 固定 HTTP MCP 同参数跨授权域、Runtime 或 binding | 相同合法范围才复用，变化则隔离；有状态另按会话隔离 | TL-29 |
| 固定 HTTP MCP 长请求、取消、失效与跨 run 发现 | active 保护资源，取消只影响本请求；失效不重放，每 run/source 发现规则不变 | TL-29、TL-30 |
| 固定 HTTP MCP 等待审批时原执行实例退出 | 原实例可用且授权有效时执行本次调用。原实例退出后，本次调用明确失败 | TL-30 |

<a id="key-trade-offs"></a>

## 关键取舍

选择可选 device 固定连接执行点，省略保持引擎直连；否掉跟随工作空间、要求把连接设备公开成工作空间，以及失败后换执行点。STDIO 调用按 TL-32 和 DV-24 选择设备与启动目录。

选择设备 Runtime 拥有完整 HTTP MCP 客户端与池，否掉仅让设备代发 tools/call、其他握手或会话仍留在引擎。真实 binding、Runtime 和授权域先隔离，再应用现有 stateful 会话规则；否掉仅按 URL 或显示设备引用复用。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 |
|---|---|
| 固定设备 HTTP MCP | 明确声明 device、由该设备运行完整 HTTP MCP 协议客户端的工具源 |
| 执行点 | 实际创建并持有 HTTP MCP 连接的一方；省略 device 为引擎，否则为指定设备 Runtime |
| 设备授权域 | 当前已鉴权设备操作主体及其授权范围；不同范围不能借同 URL 共用协议资源 |

<a id="industry-terms"></a>

### 行业术语

| 术语 | 在本章的含义 |
|---|---|
| loopback | URL 中的本机网络地址，指向实际执行连接的一台机器 |
