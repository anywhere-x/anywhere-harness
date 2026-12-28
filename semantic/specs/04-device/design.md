---
title: Unified device and on-demand STDIO MCP
artifact: design
carrier: markdown
---

# Unified device and on-demand STDIO MCP

English | [中文](design.zh.md)

## Problems and goals

If commands and MCP are restricted by connection method or start entry, the workspaces of the same host cannot execute the same tasks because of differing access methods. An upper layer directly accessing the host file system would also interpret a remote path as the engine's own path.

A device represents a complete working environment. The ordinary file and command entries use workspaces. The engine accesses resource devices as the product declares. STDIO MCP is started on demand on the device the call selects. The discovery results of tool manifests and the running instances on the device are managed separately (DV-01, DV-02, DV-08, DV-24, TS-03..TS-08).

## Target behaviour

The device port provides file read and write, metadata, directories, move and delete, search, asset transfer, Shell, background processes and MCP. The handshake declares run facts such as the operating system, directories, Shell syntax, sandbox mechanism, protocol version and request deduplication. The device answers per each request's authorisation and actual environment.

`local/http/ws` describes the connection implementation, using the same set of device operation semantics. Only the device implementation and the device factory recognise the connection implementation; file tools, permissions, MCP, the Runtime and the image entry MUST NOT choose a local shortcut on that basis. A WS product host connects through service interface DE-01..DE-06, with the configuration device reference and the stable endpoint each keeping the boundary of DV-35. The data root is a formal file-port attribute, not an extra attribute the consumer guesses with getattr (DV-20).

## Scope and non-goals

Covers the device port and HTTP protocol, the workspace entry, the hidden skill-source device, the start directory and instance cache of STDIO MCP, manifest reuse within a run, and the device boundary of image and path handling. Keeps the existing semantics of permission presets and display names, model identity, approval resumption, the execution right and stable request ids.

Adds no device-visibility field, implements no concrete commercial cloud-drive provider, migrates no database, deploys no real product and restarts no user service. HTTP MCP with device omitted is connected directly by the engine, not requiring the current workspace to reference the device; an explicit device fixes the referenced device and does not require listing in workspaces, the complete protocol life cycle and pool following tools and permissions TL-28..TL-30.

## System boundary

| Party | Sole responsibility |
|---|---|
| The product's devices declaration | Provides the device definitions and data roots Harness needs, including devices serving only as resource sources |
| The product's workspaces declaration | Provides the workspaces an Agent can actively choose and operate; a device not referenced does not become a direct entry for model tools |
| Device | Provides complete file semantics, real paths and directory facts, and manages Shell, background processes, and the processes and connections of MCP |
| Tool source and Runtime | Decide permissions, choose devices, save manifest discovery results and call results; execute no host file or process operations |

## Core structure and data flow

### Workspaces and resource sources

Skill reads or packs from the source by the device/path the skill declares, and lands a complete copy on the device_id the call specifies. Both ends come from the effective device configuration. The model chooses a name through the skill index, and gets the device id referenced by the workspace from the workspace environment reminder (CF-19). A tool declaration enumerates no devices (TL-04). This entry accesses only the declared skill resources and the target's data directory (SW-01..SW-08). The public arguments of CopyFile are two path fields. An ordinary path uses the active workspace; a locator may choose a device referenced by an existing usable workspace. Permission and execution still share the real paths declared by the two-end devices, and approval resumption still freezes the original device and path.

### Start directory

A call to STDIO MCP selects the device through `$device_id`. When the configuration provides an absolute cwd, that device validates it. When omitted, the current device uses the current working directory, and another device uses its only configured workspace. With zero or several workspaces it explicitly fails. A package uses its own target rule. The device confirms the real directory; neither the data root nor the device process's start directory takes part in the choice (DV-24).

The start directory of the device process MUST NOT take part in the default interpretation of file paths, command paths or the MCP start directory. A relative command executes by the explicit effective cwd; the engine resolves no target path on the host. Omitting cwd already expresses the follow semantics, and this design adds no placeholder or automatic interpolation.

### Instance matching and on-demand start

Each device caches the instances it manages, and STDIO is fixedly stateful; instance matching follows tools and permissions TL-23: it is decided by session_id, the real device binding, the effective start arguments and the real cwd the device confirms, and the existing source-name dimension may be kept. The order of object keys does not affect the Key, and the order of argument arrays does; a key being re-sealed does not equal the effective value changing. meta, agent_id, run_id, a single call's tool arguments, manifest content and success or failure results take no part in the Key. The Key and the plaintext start arguments MUST NOT enter ordinary responses or logs.

Within the same session the main agent, subagents and later runs share the live instances of the same Key; different sessions are isolated. The device receives only an opaque ownership id consistent with the already-authenticated session isolation scope, interprets neither agents nor runs, and MUST NOT treat each run as a new ownership. An instance is reused only with the same session, the same real device binding and the same Key; a replaced device definition cannot reuse the original connection merely because the id is the same.

No instance is pre-started when the reading location or the start arguments change. An actual call obtains the matching instance on the device it specifies: reuse it if live, otherwise start it and complete the MCP handshake. Choosing the original device and directory again afterwards may reuse the original instance if it is still live. Concurrent requests creating the same instance MUST converge, and JSON-RPC responses MUST NOT be crossed to another call.

The physical record of an instance belongs to the device, while business state still enters the journal through tool state. MCP consumers uniformly obtain resources from the pool, releasing no shared instance when a tool source, agent or run closes; the pool manages ownership, concurrent creation, invalidation and recycling per tools and permissions TL-24..TL-26. Acquisition and the start and end of protocol requests refresh a 120-second idle lease, and with active non-zero there MUST NOT be recycling; invalidation removes and does not replay the current call. Physical resources are closed only when the idle period is complete and there is no active, or released by the device Runtime owning the resource exiting as a whole. Closing an old instance MUST NOT stop another session's or another Key's instance.

### Manifest discovery separated from the instance handshake

Manifest discovery keeps, per agent run and tool source name, the single completed result. Only when there is no record is preparation done on the then-current device; one discovery includes reading the complete manifest of tools/resources/prompts by the declared capabilities and the extension protocols. An existing record is reused whether ok or failed; switching devices, changing directory, a Mailbox consumption configuration, waiting for recovery and a node-change takeover within the same run all re-probe nothing (TS-05). A crash before the discovery result is committed recovers preparation per TS-08, and cannot pass an in-memory result off as a persistent fact.

When the current workspace's device actually cannot start STDIO MCP, the preparation failure is recorded in this run, with no fallback to another device. HTTP MCP with device omitted is connected directly by the engine; when explicitly specified, it prepares, handshakes, discovers and calls only on that device.

Whole additions and removals of the MCP manifest take effect at a step boundary: kept items reuse the recorded result, new names are discovered for the first time, and removed items leave the model manifest; a same-named item added back still reuses this run's original result. An internal start-argument change changes only the instance Key, and cannot be treated as the manifest being unprobed; TS-06 and TL-07 interpret configuration updates by this distinction. A new run has independent discovery results.

When A discovered successfully and the first actual call is later on B, B may start the process and initialize, but MUST NOT tools/list, resources/list or prompts/list again. The handshake result of the new connection is used only for this connection, replacing neither the run's tool manifest nor the extension-protocol declaration. When B does not support the corresponding protocol operation or the start fails, this tool call fails, revoking neither A's discovery result nor falling back to A to execute.

### Call results and recovery

A preparation failure is saved in tools.resolved; a directory resolution, instance start, handshake or execution failure during an actual call enters this tool.ended. Errors are explicitly declared by the producer with stage and error code, not parsing the body to judge the failure stage. A side-effecting request is not automatically replayed within one call; a new call explicitly initiated by the model has a new call id (TL-09, EX-04).

When approval is needed, the device identity, effective directory and recovery basis are frozen in the complete action at approval start; the first dispatch happens only after approval, and recovery consumes the approval snapshot and the effective configuration before the approval start, changing the executed object because of neither the latest workspace, directory nor a same-named device definition change. After losing the right or a stop, dispatching MUST NOT continue nor late outcomes be handed in (D-06, L-06, T-23).

### The remaining device boundaries

Permission consumers compare only by the device path rules, calling no host `Path.resolve`. The hit paths of Glob/Grep likewise use the real working directory the device declares. The read denials of file tools come only from an explicit `paths.read.deny`. The command sandbox assembles its policy from this call's `paths.write.allow`, `paths.write.deny` and `paths.read.deny`, and the device executes by the declared capabilities (PM-23, DV-10, DV-41).

User images are uniformly materialised through the file port; content identity, complete file publication and conflict checking keep retries from overwriting an existing attachment, and the API entry reads and writes no OS file itself. The complete publication of a file write and the expected-digest check are implemented by the device. Context archiving, large results, media and skill copies all use the formal file port's data root and primitives.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 应当看到 |
|---|---|
| 技能来源仅在 devices，Skill 引用它 | 技能正常加载；Agent 不能切换、直接复制或任意浏览该来源 |
| 当前设备首次准备 STDIO MCP 时无法启动程序 | 保存 failed；设备没有进程启动或清单请求；HTTP MCP 正常独立准备 |
| 上述失败后切换设备或更新整个 MCP 清单 | 已探测源仍 failed；只有新增名字首次发现 |
| A 发现成功，产品配置更新设备或工作目录，尚未调用 MCP | 无实例启动、无握手、无清单请求 |
| 切换后首次实际调用，目标设备尚无匹配实例 | 只启动和握手，再调用；清单来自原发现记录 |
| 目标实例启动失败或新连接不支持调用 | 本次调用明确失败；原发现清单保持，不回退其他设备、不自动重放 |
| 显式 cwd 固定，或省略 cwd 后切回原目录 | 按真实生效目录匹配 Key；相同归属的存活实例可以复用 |
| 同源 env/命令变化、密钥仅重封存、meta 变化 | 前者对应新 Key；生效密钥相同及 meta 变化不重建实例 |
| 多请求同时创建同 Key 或并发调用 | 同归属只产生一个实例；响应按连接与请求身份配对 |
| 当前空间/目录缺失、Windows 路径、符号链接、宿主存在同名链接 | 由目标设备明确回答；不读取或继承宿主启动路径 |
| 隐藏源、复制、图片、凭据与搜索路径 | 系统资源通道与 Agent 工作空间入口不混用；设备事实不被宿主文件系统改写；读拒绝只按显式 `paths.read.deny` 判定 |
| 两个空间之间 CopyFile 跨节点传输字节 | 按块经认证设备通道逐块追加到目标设备，来源复核一致、整体摘要核对后一次改名发布；大小不受单帧上限约束，不经提示 Bus，未知结果不重放（DV-36、DV-52、DE-05、DE-06） |
| 固定设备 HTTP MCP 显式声明隐藏设备 | 完整 HTTP MCP 生命周期在指定执行点，切换空间不换目标，授权域与真实 binding 隔离池（TL-28..TL-30） |
| 审批挂起后切换目录、停止、失权或重建执行者 | 已批准对象稳定；无未经批准的新设备操作或晚结局 |

## Key trade-offs

The device uniformly provides file, command and MCP capabilities. A service that only stores objects does not constitute a device, and a resource source does not change a device's execution capability either. System and security facts are still explicitly reported, and a type cannot replace the sandbox and path facts. The workspace is chosen as the Agent entry, rejecting an extra visible configuration and exposing internal device ids.

An omitted cwd following the agent's current directory by default and an explicit directory being fixed are chosen, rejecting inheriting the device start directory, a fixed data root and following only the workspace root. Obtaining an instance by Key at the actual call is chosen, rejecting pre-starting on a directory change and unconditionally restarting on every call.

Reusing a successful or failed discovery result within a run is chosen, rejecting re-probing on a device switch or an internal argument change. The instance handshake is separated from manifest discovery, rejecting equating initialize with reading the manifest. A configuration change still takes effect at the existing step boundary, adding no second timing.

## Reuse and implementation constraints

Reuse the device file primitives, asset transfer, current workspace state, real-path declaration, MCP client and request pairing, tools.resolved, approval action snapshots, dispatch facts and historical configuration recovery. Process and file OS operations are gathered in the device layer; Local/HTTP/WS share the controlled primitives and per-operation authorisation. A reverse WS product host holds a dedicated access address and hello credentials, obtains no right to call other product business APIs, and proactively writes no agent facts.

Processes, locks, digests and complete file publication are done by the Rust device executor, introducing no new database, third-party dependency, old-protocol degradation or database compatibility branch. A new device protocol MUST be explicitly versioned up; the machine contract, producers, consumers, SDK types and behaviour tests keep the same wording.

## Acceptance criteria

When the device start directory changes, the file, Shell and STDIO MCP results of the same explicit request are unchanged. The same operation token can read and write files, run commands and use MCP; consumers branch on neither local/http nor ws.

Verify the hidden skill source, explicit workspace copy, HTTP image materialisation, explicit read denials on a Windows device and the remote search path with an isolated device. Verify through a real cross-device STDIO process that the manifest is discovered only once, that a failure is reused too, that a directory change creates an instance only at call time, that concurrent requests converge and that responses pair; verify argument updates, configuration additions and removals, recovery and bounded recycling.

The consistency check and the project's full runner pass; failure evidence comes before the fix, and regression tests verify only public behaviour, cross-component relationships and state invariants, not substituting source shape for behavioural proof.

## Glossary

| Term | Meaning |
|---|---|
| device | A working environment providing files, commands, terminals and resource operations |
| MCP manifest discovery | Obtaining a tool source's complete manifest or the failure reason within one agent run, and saving the single completed result |
| MCP instance | One physical process managed by the device and its protocol connection; an instance handshake does not equal manifest discovery |
| effective start directory | The complete real path of the directory this call selects after the target device confirms it; an input of instance matching |
| instance Key | A stable matching identifier of the effective MCP start arguments within the specified session and real device binding; shared across runs by the main agent and subagents of the same session |
