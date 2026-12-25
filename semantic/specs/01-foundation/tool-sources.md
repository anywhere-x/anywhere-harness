# Tool sources

English | [中文](tool-sources.zh.md)

This chapter belongs to the [foundation spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Tool sources

- **TS-01** A tool source is a Runtime extension point with only two methods: `prepare()` hands over the available tools and the reasons for failure; `execute(call, tool state)` executes one call, may hand over live output while executing (R-09), and hands over the result and an optional tool-state update when it ends (TS-09).
- **TS-02** Built-in tools are assembled per TL-05. When an MCP tool source brings its own tool manifest, it is assembled per the configuration definition, and the connection is established only on the first actual call.
- **TS-03** The Runtime commits `tools.resolved` before the first model call, establishing the run's initial tool manifest with `initial`, and an empty source set is allowed. Each source records its kind, name and assembly status. When an MCP provides no manifest, the connection discovers the tool source definitions; an explicitly empty manifest is recorded as `ok` with zero tools. A successful source's definitions include the tool full name, title, description, parameter schema and read-only annotation. A failed source records the reason. On recovery, the currently loadable manifest is restored from the committed record and TL-05. Historical queries still read the committed declaration (TS-05, SV-15).
- **TS-04** The foundation fixes only the outer format of `tools.resolved`; the details inside the records are defined by each tool-source module. Neither the journal nor the kernel may contain any concept specific to a kind of tool source.
- **TS-05** Each tool-source name saves only one completed manifest discovery result per run, and both success and failure MUST be reused: when resuming after a wait, or when another node takes over, if a `tools.resolved` already exists, the recorded manifest or failure is used directly; switching device or directory does not rediscover the manifest — an instance and the handshake are established on demand only when a call is really made, and an instance's initialize is not manifest discovery.
- **TS-06** The tool manifest changes only at a step boundary. When it changes, a `delta` is committed, adding or replacing per source and using `removed` to remove a source. When an MCP source needs discovering, it MUST reuse that source's already-committed successful or failed discovery result within the same run, including after a removal and re-addition. A change of internal startup arguments only changes instance matching.
- **TS-07** A preparation failure is not fatal: that tool source's tools do not enter the manifest, and the failure fact is recorded in `tools.resolved` (status=failed). When an MCP tool source has failed, a timeline notice is derived from that row (SV-01). The model learns of it from the environment reminder at the next step boundary (the `tool_unavailable` of CF-19), and execution continues as usual.
- **TS-08** Stopped during preparation: `run.ended(interrupted)` directly. On a crash there is no `tools.resolved` yet: prepare again after taking over.
- **TS-09** A tool source may have **tool state**: only the latest value is kept, organised by key (for example the list of the to-do tool, the modification time each path of a file tool read). A tool source declares a state update with the result when a call ends (a number of "key → new value", an empty new value meaning delete this key), which enters the journal with `tool.ended`; with no declaration nothing changes.
- **TS-10** When the Runtime calls `execute`, it hands that tool source's current tool state to it; a tool source MUST NOT keep state across calls anywhere other than the journal (R-06, ARC-04).
- **TS-11** How tool state is used is decided by the tool source itself (for example comparing the modification time on disk with the recorded value before writing a file, and requiring a re-read first when they differ); the Runtime and the kernel do not interpret the state's content.

A tool source decides state dependencies from the call declaration. Execution orchestration waits, along the model's call order, for the earlier item a dependency needs to be closed. A later item's dispatch reads the committed state. A call with no state dependency follows the tool's usual parallelism and side-effect rules.

The committer updates, in the same transaction as `tools.resolved`, the agent view's current complete manifest and the first discovery result of each source within this run. After a current source is removed, its first discovery result remains reusable within this run. Taking over and continuing, and context details, use the definitions in the committed view per V-26. The public tool-source summary is generated from the same manifest.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 准备工具源时崩溃 | 接手后重新准备 | TS-08 |
| 已准备过的执行在等待后恢复 | 直接用记下的清单，不重新初始化 | TS-05 |
| 产品提交非空或空的 MCP 工具清单 | 提交按配置装配的清单，无实际调用时没有连接和发现请求 | TS-02、TS-03 |

## Key trade-offs

- **Tool sources are generalised**: chosen — the journal type is called `tools.resolved`, and neither the kernel nor the journal knows any specific tool source. Rejected: naming the type after some protocol and putting protocol-specific fields in the journal — every new kind of tool source would require changing the journal type and the kernel.
- **A tool-source preparation failure is never fatal**: chosen — with one tool source fewer, the model copes on its own once it learns of it from the system reminder. Rejected: giving tool sources a "required" flag so that a required preparation failure fails the run — one more piece of configuration and one more failure branch, while the model can adjust its approach when a tool is missing anyway.
- **Reuse definitions by existing journal coordinates**. An explicit MCP manifest uses `config_seq` to reference the configuration-application row that saved the same definition. When the commit port can verify the complete definition and its original row number from the current view or from this batch's facts, it uses `definition_seq` to reference an assembly row that earlier saved directly, in the same product, session and agent, a same-named same-kind source definition. When it cannot verify, the definition is written with the assembly. Reading history and rebuilding views expand references by the original sequence number.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| tool source | The source that provides tools; a Runtime extension point | Keeping the kernel and the journal ignorant of specific protocols |
| tool state | The latest value a tool source needs to remember across calls, organised by key, entering the journal with `tool.ended` | To-do lists, file read/write timestamps and the like; restored with the journal on rewind, fork and takeover |
