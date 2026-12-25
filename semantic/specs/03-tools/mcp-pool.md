# MCP connection pool

English | [中文](mcp-pool.zh.md)

Without a connection pool, the main agent, subagents and later runs of the same session start the same service again and again and cannot continue the server-side protocol session. The pool manages only reusable connections and processes; the identity, business context and tool manifest of each call are still decided by the caller's own configuration and journal.

## Configuration and matching

The machine contract is [`contracts/mcp-pool.json`](./contracts/mcp-pool.json); configuration loading and the raw McpSource MUST share the single default function provided by the configuration loader. The SDK's RequestConfig has its field types generated and its inbound structure validated by the request configuration machine contract. The range and default of the HTTP `timeout_s` follow TL-09, and the configuration loader and the raw McpSource share its normalisation function; equivalent defaults MUST match the same pool Key.

For HTTP, `stateful` says whether, within the selected execution point and the legal authorisation scope, protocol connections continue to be isolated by engine session; it is a different thing from whether the server returns an MCP protocol session id. Omitting connect_from_device means the engine connects directly; for an explicit connect_from_device the real binding, Runtime and authorisation domain are first isolated per [fixed-device HTTP MCP](./fixed-device-http-mcp.md). A STDIO process is always stateful and MUST NOT be declared as a globally shared stateless connection.

- **TL-21** The `stateful` of an MCP configuration MUST be a boolean: for HTTP, omitting it MUST be normalised to `false`, and an explicit `true` is stateful; for STDIO, omitting it or `true` are both stateful, and an explicit `false` MUST be rejected at the configuration validation stage. A string, number or null MUST NOT be used in place of a boolean, and consumers MUST NOT fill in default values themselves.
- **TL-22** An HTTP MCP that omits connect_from_device MUST obtain its connection from the engine process's global connection pool; with an explicit fixed device it MUST obtain it from the designated device Runtime's pool per TL-28 and TL-29, and MUST NOT be mixed into the engine's direct-connection pool. The HTTP Key MUST be decided by the connection parameters that actually take effect after unsealing — URL, headers, timeout and so on: headers are normalised case-insensitively by HTTP header name and independently of object key order, and values keep their original meaning; an omitted value and an equivalent default value match the same Key, and re-sealing a key does not change the Key. Within their respective legal bindings and authorisation scopes, when `stateful=false` session_id MUST NOT be added, and when `stateful=true` session_id MUST be added; the two modes MUST NOT share a pool. name, meta, agent_id, run_id, single-call tool arguments and manifest results MUST NOT take part in the HTTP Key; a change of the real connection parameters MUST separate the connection, and the Key and the unsealed plaintext MUST NOT enter logs or ordinary responses.
- **TL-23** A STDIO MCP MUST obtain its instance by session_id, real device binding, effective startup arguments and the real cwd confirmed by the device; the in-device instance pool is isolated by running instance and verified authorisation scope, and the device id is not used as the instance key; the startup arguments include the complete ordered command and the unsealed explicit env, and the existing source-name matching dimension MAY be kept. Object key order and key re-sealing MUST NOT change matching; a change in command argument order or in the real effective value MUST change matching; meta, agent_id and run_id MUST NOT take part in the Key. The main agent, subagents and later runs of the same session MUST share the live instance with the same Key; different sessions or real device bindings MUST be isolated, and an old instance MUST NOT be reused because two devices have the same display id.

## Package declaration and version path

A STDIO MCP may declare the package source with `source_uri`; the system prepares the version directory on the selected device and then starts. An existing version is reused directly.

- **TL-34** A STDIO MCP configuration declares `source_uri` and an optional `version` directly, using the MCP `name` as the package name. The source supports a device directory and HTTP(S) ZIP (DV-49, DV-50); version is an optional version identifier with the same rules as a skill version (SW-01: a single path segment, omitted or null treated as `v-default`, an empty string or an illegal path segment rejected at load). **The same version MUST mean the same content; this is guaranteed by the product**; the product is responsible for changing the version number when it updates the package content. The copy path is fixed as the running device data root `assets/mcp/<name>/<version>/` (DV-14). Before starting, that path is checked: if it exists and is a directory it is used directly as cwd, with no packing and no transfer; on an explicit `PATH_NOT_FOUND` it is synced once (a device directory is packed, or a ZIP is downloaded and converted, then `asset_unpack` is used; an existing one with the same name is reused), and if it is still missing or there is another device error the call fails. No package sync record is kept, and copies are not distinguished by source Runtime instance or connection identity; any session and node reuses the same path. The `package` argument of `mcp.open` carries `{name, version}`, the cwd is declared by the engine as the complete path, and the device only verifies the execution-directory safety facts of DV-48 (owner, permissions, not a symbolic link, under the data root `assets/`), without concatenating or inferring a layout. The transfer receipt still carries the package bytes'"'"' SHA-256 for the engine to verify transport integrity. Instance matching follows the real cwd dimension of TL-23.

## Transport negotiation (HTTP)

- **TL-33** Establishing a connection with `transport: http` MUST first send initialize to the configured URL per Streamable HTTP, and only when that request receives HTTP 404, 405 or 415 is it degraded, at the same execution point, to the legacy HTTP+SSE transport to complete the handshake: GET the configured URL to establish the event stream, take the message endpoint from the first `endpoint` event (a relative path is resolved against the configured URL), POST initialize and subsequent JSON-RPC requests to the message endpoint, and read responses and notifications from the event stream. The degradation decision relies only on the structured HTTP status code and does not parse the error body; 401, 403, 5xx, network failure and timeout MUST NOT degrade, and are closed out with the original error. Both attempts share the same initialize budget; the negotiation result does not enter the pool Key, and after a connection is invalidated or reclaimed a new connection MUST start again from Streamable HTTP. Closing a legacy connection only disconnects the event stream and completes the local release, and sends no DELETE; an interrupted event stream or a message endpoint answering 404 is treated as connection invalidation, is removed per TL-26 and is not automatically replayed.

## Ownership and lifecycle

The connection pool is the sole lifecycle owner of the shared resources. Tool source preparation, ordinary calls, approval resumption and SDK clients all obtain connections by the same rules; ending one user MUST NOT disconnect a connection that other users will still use.

- **TL-24** All MCP users MUST obtain resources uniformly from the pool, MUST NOT bypass the pool to create an exclusive copy, and MUST NOT close a shared connection or STDIO instance when a tool source, agent, run or borrowing client closes. Concurrent first acquisition with the same Key MUST converge into one creation and handshake, and JSON-RPC responses MUST be paired by connection and request identity. Cancelling a single request or exhausting a request deadline MUST release that request's own connection and waiter, and MUST NOT call a shared client close, send a protocol session DELETE or make other sessions' requests fail; a best-effort cancellation notification still uses the real RPC identity of the original request. When the engine or device Runtime owning a pool exits as a whole, it may release the resources it owns, and MUST NOT close borrowed resources of other owners.
- **TL-25** The pool MUST refresh the idle lease on acquiring a resource, at the start of a protocol request and at the end of a protocol request, and MUST maintain the active count during the request (success, failure and cancellation must all end the count). Only a resource continuously idle for 120 seconds with active at zero may be reclaimed; an in-flight request lasting more than 120 seconds MUST NOT be reclaimed, and after it ends it MUST obtain a complete idle period again. Reclamation MUST remove from the pool and release the connection or process; afterwards a new acquisition with the same Key MUST create and handshake a new resource, and MUST NOT return an old handle.
- **TL-26** When a connection or instance is invalidated it MUST be removed from the pool, the current call ends with the original failure, and the call MUST NOT be replayed automatically to rebuild the connection; a later explicit new call may obtain the resource again. When an HTTP resource is closed, if there is already a server MCP protocol session id, a DELETE MUST be sent to the original endpoint per the MCP standard carrying that protocol session and the necessary connection headers; when the server answers 405 declaring that termination is not supported, the local release MUST still be completed, and the DELETE MUST NOT be treated as a tool call retry.

Connection sharing does not change foundation TS-05 and TS-06: manifest discovery results are still saved per agent run and source name, and both success and failure are reused; a new run discovers independently, and even when the same protocol connection is reused it MUST NOT pass off another run's manifest as its own discovery result. After a connection is invalidated, initialize only restores the protocol connection and does not re-probe the saved manifest of this run. The `_meta` of each call uses the calling agent identity and business meta of this call per TL-09, and MUST NOT use the agent context that created the connection.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| HTTP stateful 缺省、非法值与 STDIO false | HTTP 缺省 false；非法类型与 STDIO false 在配置校验阶段拒绝 | TL-21 |
| HTTP 无状态跨会话与有状态会话隔离 | 引擎直连时无状态同参数全局复用；有状态同 session 主子跨 run 共享，不同 session 隔离；固定设备另守 TL-29 的绑定、Runtime 与授权域 | TL-22、TL-24 |
| HTTP headers 归一、密钥重封存与业务上下文变化 | 生效连接参数等价则复用；name/meta 不改 Key；真实参数变化分离 | TL-22 |
| 主子代理跨 run 共用 STDIO 与更换设备 binding | 同 session 同参数同真实目录共享；跨 session 或 binding 隔离 | TL-23、TL-24 |
| 同 Key 并发创建与使用方关闭 | 只有一个创建与握手；响应正确配对；使用方关闭不终止共享资源 | TL-24 |
| 120 秒空闲、获取续期与长请求 | 获取及请求起止续期；active 非零不回收；完整空闲期后释放 | TL-25 |
| 共享连接失效与 HTTP 协议会话终止 | 失效移除、不重放；后续新调用重建；DELETE 的 405 不阻止本地释放 | TL-26 |
| 共享连接上的独立 run 清单与调用身份 | 每个 run 按源名独立发现；恢复与配置变化遵守原记录；调用身份不串用 | TL-22、TL-23、TS-05、TS-06 |
| HTTP MCP 端点只支持旧版 HTTP+SSE 传输 | 404/405/415 降级完成握手与调用；401、403、5xx、网络失败与超时不降级，按原错误收口；事件流中断或消息端点 404 按 TL-26 失效，不自动重放；降级连接空闲回收后重新从 Streamable HTTP 协商 | TL-33、TL-26、TL-25 |
| 程序包版本路径已存在 | 直接用作 cwd，不打包不传输；跨会话、跨节点同样沿用 | TL-34 |
| 程序包版本路径明确缺失 | 同步一次后启动；仍缺失或其他设备错误按本次调用失败 | TL-34 |
| package 的 version 为空串或非法路径段 | 装载时拒绝，报出字段位置 | TL-34 |
| 产品换程序包 version | 新路径不存在则同步新副本；旧版本目录保留 | TL-34、DV-14 |

## Key trade-offs

Chosen: the engine connecting directly with HTTP stateless global sharing, stateful isolated by session; fixed devices first keep the real binding, Runtime and authorisation domain, then apply the same stateful session rule. Rejected splitting pools by source name, agent or run; these dimensions do not change the actual connection, and the unit of stateful isolation is the whole session. STDIO keeps process state and matches by real device and directory; rejected sharing a process across sessions and substituting a display id for the device binding.

Chosen single pool ownership and a 120-second idle lease with no active; rejected closing a shared connection when a user ends, and reclaiming by creation time alone. Chosen rebuilding only for a new call after invalidation; rejected automatically replaying a call that may already have had side effects. Reuse the existing connection, device instance management and lifecycle mechanism; add no unused configuration or abstraction.

The package chooses a deterministic version path (TL-34), the same rule as the skill copy (SW-04, DV-14). Rejected hashing a namespace from the source declaration, Runtime instance and connection identity and then adding a random copy number — the same program on the same device keeps accumulating duplicate copies as processes restart and sessions increase, and the engine would have to keep another in-memory cache to save one transfer; also rejected packing again on every start — when the program directory is unchanged this transfer is pure waste. The cost is the same as for skills: that the same version means the same content is the product's contractual duty, and the engine does not compare content.

## Glossary

### Terms coined here

| Term | Definition |
|---|---|
| MCP connection pool | The in-process facility that reuses resources by effective connection parameters and the prescribed isolation scope, and solely manages their creation, renewal, invalidation and reclamation |
| stateful MCP | An MCP whose protocol connections are isolated by engine session_id; STDIO is fixedly of this kind |
| idle lease | The 120-second lifetime counted from the most recent acquisition or the start and end of a protocol request; it MUST NOT be reclaimed while active is non-zero |
| package | The source-device program directory declared by the STDIO MCP configuration `package`, moved to the running device by version path and then started (TL-34) |

Chosen to let the three structured status codes 404/405/415 trigger one degradation attempt, with the decision not reading the error body; rejected indiscriminate fallback (an authentication failure or a service outage would also cost one wasted attempt) and guessing the protocol from body text (MCP specifies no uniform signal, and a service with an empty body cannot be told apart). The negotiation result does not enter the pool Key: which transport is usable for the same URL is a server fact, not a caller parameter. The legacy SSE connection is a long-lived event stream, and the pool's idle lease is still renewed at the start and end of protocol requests.

### Industry terms

| Term | Meaning in this chapter |
|---|---|
| Streamable HTTP | The single-endpoint JSON-RPC transport since MCP 2025-03-26: POST requests, with the response as JSON or an event stream |
| legacy HTTP+SSE | The MCP 2024-11-05 transport: GET the configured URL to establish an event stream, and POST JSON-RPC to the message endpoint given by the `endpoint` event |
| degradation | The one-time attempt to switch, at the same execution point, to the legacy HTTP+SSE transport after initialize over Streamable HTTP receives 404/405/415 |
| message endpoint | The POST address returned by the `endpoint` event of the legacy HTTP+SSE; a relative path is resolved against the configured URL |
| active | The count of protocol requests on a shared resource that have not yet ended |
| MCP protocol session id | The identity returned by an HTTP MCP server and used for subsequent protocol requests and DELETE; it is not equal to the engine session_id |
