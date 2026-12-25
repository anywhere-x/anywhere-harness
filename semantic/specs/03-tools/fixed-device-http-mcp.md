# Fixed-device HTTP MCP

English | [中文](fixed-device-http-mcp.zh.md)

Where the URL of an HTTP MCP is accessed decides which machine `127.0.0.1` points to. A product may fix the connection on a device it declares itself; after the agent switches workspace, the MCP still connects to the service on the original device's own machine. Device access, device operation authorisation and the upstream authentication in the MCP headers each hold on their own, and none can substitute for another.

The request configuration takes the service interface's `contracts/request-config.schema.json` as its only shape, and device MCP operations take the execution device environment's `contracts/device-operations.schema.json` as their only wire contract. The generic lifecycle of the connection pool still follows TL-21..TL-26, and manifest discovery still follows TS-05 and TS-06.

## Execution location and protocol lifecycle

- **TL-28** HTTP MCP declares an optional `device`, which MUST reference the `devices.list[].id` of the same effective configuration; once given, the connection to the URL MUST be fixed to that device, does not change with the calling agent's workspace or current directory, and does not require that device to be listed in workspaces. Omitting device MUST keep the engine connecting directly; it MUST NOT silently select the current device. Local/HTTP/WS use the same authorised device port, and MCP is not restricted by device type. The device side MUST carry the complete MCP lifecycle: initialize, initialized, discovering tools/resources/prompts by capability, calls, protocol session header and version, cancellation notification and close/DELETE all complete at the same execution point, and the engine MUST NOT be made to connect directly for part of the protocol. The device `mcp.open` MUST use the formal closed HTTP branch, keeps the old STDIO command/env/cwd argument shape, and provides no arbitrary HTTP/TCP proxy. `_meta.workspace` still declares the calling agent's current location per TL-09, and MUST NOT be changed to the MCP executing device; where images land still follows TL-27.

## Model declaration of MCP tools

- **TL-32** The current model manifest and Context mark the tool type at the end of an MCP tool's original description. HTTP MCP always appends `[HTTP MCP]`, and the argument schema follows the upstream declaration. STDIO MCP appends `[STDIO MCP]`. STDIO device selection and its effect on files and the runtime environment are stated by the engine prompt. The model arguments of STDIO MCP keep the hierarchy of the upstream business fields and add the required engine-reserved field `$device_id` of type string at the top level; neither the model manifest nor the Context enumerates devices (TL-04). At call time the engine validates that its value matches a device id of the effective configuration. The engine uses this field together with DV-24 to select the device, removes the field and then validates against the original schema and passes the business arguments. When it is missing, unknown or does not match a capability, it is explicitly rejected. An approval freezes the original arguments, the real identity of the target device and the verified directory; after approval the original execution point is re-checked before dispatch. The model declaration keeps the dialect, constraints and local reference meaning of the upstream schema. When any STDIO tool declares a top-level argument with the same name, the whole tool source is refused at load with error code `mcp_parameter_conflict`, stating that `$device_id` is an engine-reserved field. A field with the same name inside a nested object is business data. A committed manifest discovery record keeps the upstream declaration.

## Device-side connection pool

- **TL-29** Fixed-device HTTP MCP MUST be managed solely by that device Runtime's pool; the matching scope MUST include the real device binding, the Runtime instance, the authenticated device authorisation domain, and the actually effective URL, headers, timeout_s and stateful after unsealing; stateful=true additionally adds the authenticated session scope, false adds no session_id, but it MUST NOT be shared across authorisation domains. The same device display reference, the same URL, the same endpoint or the same ciphertext envelope can none of them substitute for the real binding and the current authorisation check. The matching rules of TL-22 for header-name case and object-key order normalisation, equivalent defaults and key re-sealing only, carry over; name, meta, agent_id, run_id, single-call arguments and manifest results MUST NOT be added to the HTTP Key. Within the same scope a main agent and subagents may reuse across runs; a change of real binding, Runtime, authorisation domain or effective parameter MUST isolate; opaque pool Keys, headers and credential plaintext MUST NOT enter logs or ordinary responses. Concurrent creation with the same Key, the 120-second complete idle period, active counting, single-request cancellation, invalidation and closure MUST still follow TL-24..TL-26; a device restart MUST NOT restore old MCP handles. Pool reuse MUST NOT change the rule of one complete manifest discovery per run/source, with both success and failure reused; a reconnect only restores the protocol handshake and does not re-probe the saved manifest.

## Failure and approval resumption

- **TL-30** For an explicitly fixed device, an unknown reference, offline, insufficient capability, refusal of current device authorisation, Runtime change and MCP protocol failure MUST keep the real stage and error code as the producer declares them, MUST NOT guess from the body, and MUST NOT fall back to the engine, the current workspace or another device. A preparation failure MUST enter this run's failed discovery record for that source, and an actual call failure enters this call's tool.ended; what has been sent and lacks a trusted result MUST be kept as sent/unknown, and MUST NOT be replayed automatically. Device authorisation and MCP upstream authentication MUST be verified separately; a connection being online or MCP headers being legal cannot bypass device authorisation. The approval targets this prepared call. After approval or cross-node resumption, the execution binding and effective parameters at approval time are still used, and the current authorisation is re-checked. When the authorisation has lapsed or the original execution instance is unavailable, this call fails. The stable identity of a device across connections is the product's responsibility (DV-35). Stop, loss of the execution right and cancellation are handled only by the existing wind-down and best-effort MCP cancellation; they MUST NOT claim the external side effect has been rolled back, nor restore the original advancer's write right.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| HTTP MCP 固定隐藏设备且代理切换空间 | 全部协议仍在指定设备；loopback 指该设备，meta.workspace 仍指代理位置 | TL-28 |
| 固定设备引用未知、离线、凭证无效或宿主拒绝操作 | 明确失败，不回退其他执行点；准备失败与调用失败分别记录 | TL-28、TL-30 |
| 固定 HTTP MCP 同参数跨授权域、Runtime 或 binding | 相同合法范围才复用，变化则隔离；有状态另按会话隔离 | TL-29 |
| 固定 HTTP MCP 长请求、取消、失效与跨 run 发现 | active 保护资源，取消只影响本请求；失效不重放，每 run/source 发现规则不变 | TL-29、TL-30 |
| 固定 HTTP MCP 等待审批时原执行实例退出 | 原实例可用且授权有效时执行本次调用。原实例退出后，本次调用明确失败 | TL-30 |

## Key trade-offs

Chosen: an optional device fixes the execution point of the connection, and omitting it keeps the engine connecting directly; rejected: following the workspace, requiring the connecting device to be exposed as a workspace, and changing the execution point after a failure. STDIO calls select the device and the startup directory per TL-32 and DV-24.

Chosen: the device Runtime owns the complete HTTP MCP client and pool; rejected: letting the device only forward tools/call while the rest of the handshake or the session stays in the engine. The real binding, Runtime and authorisation domain isolate first, then the existing stateful session rule applies; rejected: reusing merely by URL or by the displayed device reference.

## Glossary

### Terms coined here

| Term | Definition |
|---|---|
| fixed-device HTTP MCP | A tool source that explicitly declares device and has that device run the complete HTTP MCP protocol client |
| execution point | The party that actually creates and holds the HTTP MCP connection; omitting device means the engine, otherwise the designated device Runtime |
| device authorisation domain | The currently authenticated device operation subject and its authorisation scope; different scopes cannot share protocol resources by the same URL |

### Industry terms

| Term | Meaning in this chapter |
|---|---|
| loopback | The machine's own network address in a URL, pointing to the one machine that actually executes the connection |
