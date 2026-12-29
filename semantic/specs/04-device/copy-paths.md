---
title: CopyFile's device path declaration and approval resumption
artifact: design
carrier: markdown
---

# CopyFile's device path declaration and approval resumption

English | [中文](copy-paths.zh.md)

## Problems and goals

The same sentence "copy to report.txt" points at different files on two devices. If permissions understand it by the current working directory while the device writes by its own data root, the approved file and the file actually rewritten are not the same one; and a symbolic link can make an apparently ordinary directory point at a sensitive one.

The goal is for the device that actually operates on the files to declare the real paths of both ends, and for the permission decision, the execution of the copy and the resumption after approval all to use this declaration. The ordinary paths of both ends use the same active workspace as at call time, and relative paths start from that workspace's current directory. The locator `file://<device_id>/<absolute path>` may choose, for either end, a device referenced by a usable workspace. Afterwards both ends declare the real location by their own device's `stat`; the data-root semantics of the file primitives themselves stay DV-16 and DV-20; the path scope is still decided per PM-22.

## Target behaviour

Every successful response of `stat` contains the non-empty absolute path `resolved_path`, whether or not `exists` is true. It is the real path the device obtained using the same resolution process as the file primitives, including the result of symbolic-link resolution; when the target does not exist, the existing parent directory is resolved and the non-existing path part is kept. The device creates no file in order to answer a path question (DV-16).

Before the decision CopyFile obtains the device id and `resolved_path` of the source end and the target end, fixing the actual read and write objects of this call. The read-denial list checks the actual source path, and the write scope checks the actual target path; these still take the strictest per PM-21 (PM-22). The file change references the same target path (TL-16).

## Scope and non-goals

Covers the device `stat` return contract, the production and use of CopyFile's two-end paths, their preservation in the dispatch journal, and the resumption after a human or AI approval. The local and HTTP devices in the repository use the same contract; the product device file interface and the SDK express the new file facts as they are.

It changes no other tool's arguments, path baseline or permission semantics, adds no path-resolution endpoint, configuration switch or database table, and introduces no compatibility branch for old devices. Only code and run-isolated verification are changed; a real service deployment, user data handling and external device upgrades are not part of this design.

## System boundary

| Party | Sole responsibility | Existing basis |
|---|---|---|
| Device where the file is | Produces `resolved_path` by the same resolution process as the file primitives, stating where the path is | DV-16, DV-20 |
| Device transport and SDK | Validate and pass on the device declaration, not recomputing by the engine host's file system | DV-02, DV-04 |
| CopyFile and permission decision | Fix the two-end declaration, checking read-write scope by the real paths | PM-21, PM-22 |
| Commit port and journal | Save the effective arguments, the two-end declaration and the decision basis of this dispatch | HK-04, T-22, T-23 |
| Approval resumption and execution | Read the original approval snapshot, using the already approved device and absolute path | D-06, T-23 |

## Core structure and data flow

The raw arguments provided by the model are kept in `model.call`. A `pre_tool` rejection or rewrite is handled per HK-03 and HK-04; the rewritten arguments are re-validated and, once they pass, become the effective arguments of this call. The device path declaration is produced after this, changing neither the effective arguments nor disguising an engine-assembled result as a device fact.

| Fact | Content and use |
|---|---|
| `stat.resolved_path` | The device's declaration of the real absolute location of this path, provided for both existing and non-existing targets |
| `tool.dispatched.arguments` | The effective arguments; with no hook rewrite they are the model's raw arguments, and the PM-02 content matcher reads only this |
| `tool.dispatched.resolved_paths` | The device id and real absolute path of the source and the target of this call; contains no device token or private key |
| Effective configuration before the dispatch row | The device definitions corresponding to the two ends' device ids; fixes the device identity together with the dispatch row, the keys in the definitions staying sealed |
| `allow_basis` / `deny_basis` | Record the decision and disposition basis per the existing PM-11, the path basis corresponding to the actual endpoints |

After the hook processing the effective arguments are validated: the arguments contain only the non-empty `source_path` and `target_path`. The engine chooses the device and path for both ends from the same workspace snapshot, and each end's `stat` declares the real path. Permission rules match the effective arguments, and path permissions match the two-end declaration. `{workspace}` expands, for each endpoint separately, to the declared roots of all that endpoint's device's workspaces in the effective configuration. An allow entry that cannot be expanded grants no permission, and a deny entry that cannot be expanded fails the call. When the disposition allows or requires approval, `tool.dispatched` saves the effective arguments and the two-end declaration. When either end is denied the target keeps its original state.

The actual copy only reads the source absolute path from the already-fixed source device and writes the target absolute path to the target device, using the relative arguments or the current workspace no more to recompute the landing spot. The source and target content MUST be checked and published by chunked append per DV-36. The device requests of the same tool call still follow the stable identity of EX-01 and EX-02; the device protocol explicitly provides no request deduplication ledger, and a missing result stays unknown per DV-30 and EX-04, without automatic resend.

When the Store, the Runtime or the advancing node is rebuilt after an approval suspension, the two-end declaration is restored from the original `approval.started.action`, and the same device definition is restored on the basis of the effective configuration before the approval-start row. Both ends' device directory snapshots MUST be complete and valid, conditional on neither whether the historical permissions have device_paths, falling back to neither live capabilities nor filled-in defaults. The same device id cannot be applied to another device in the latest configuration; nor can the path be re-assembled because the current working directory, the data root or the current workspace has changed. The resumption after approval does not call `pre_tool` again, does not re-decide or re-resolve the endpoints, and dispatches for the first time only after approval (D-06, HK-04, T-23).

## Chunked append copy

A single device request has a frame cap, so a file that cannot be read in one request must still be copyable. CopyFile reads the source in fixed-size chunks and appends each one to a private temporary file on the target device; once everything has arrived the device checks the whole length and SHA-256 and publishes with one rename. The engine holds one chunk of body at any moment, so whether a copy is possible does not depend on the file size. Local, HTTP, WS and cross-node RPC share this flow, and a chunk is an ordinary device request.

- **DV-36** CopyFile first takes `stat` of the fixed source absolute path: a source that is not an ordinary file fails with `NOT_A_FILE`, a missing one with `PATH_NOT_FOUND`, neither writing the target. The target's previous content is read before `begin`, for the file-change declaration (TL-16); then the target opens one chunked append with `file.write` `begin` (DV-52). It then loops in chunks from offset 0, reading one chunk and appending it before asking for the next, so the engine holds one chunk of body at any moment: each chunk is one bounded `read` whose `offset` and `next_offset` MUST join up, and each chunk body is appended to the target at once while being fed into the SHA-256. After the last chunk has been read and before it is appended the engine re-checks the source `stat`'s real path, length and `modified_at`; a difference from the start is `FILE_CONFLICT`, aborting without publishing. After all chunks it calls `commit` with the length and SHA-256 accumulated during the loop, and the device checks and publishes; a receipt whose length or digest disagrees closes as `DEVICE_PROTOCOL_VIOLATION`. The device publishes the temporary file itself, by one rename of the file the append assembled, on every host it supports, so neither the engine nor the device ever holds the whole file in memory because of the copy. An empty file likewise goes through `begin` and a zero-chunk `commit`, checking the zero length and the empty-content digest. When any read or append explicitly fails the engine calls `abort` and the target keeps its original content. A `commit` the device explicitly refuses — a declaration it disagrees with, or a destination it could not replace — fails the copy with that refusal's own code, `FILE_CONFLICT` among them, unchanged; the engine then aborts the append as well, so the device keeps no entry for a transfer that has already ended, and the abort's own outcome never replaces the refusal the caller sees. An append or commit already sent without a trusted receipt keeps `sent/unknown` per EX-04, DV-30 and DE-06, without automatic resend, abort or any other step, and executing again requires an explicit new request. After each chunk the engine updates the `tool_progress` percentage of this tool call from the transferred bytes over the `stat`-declared length (SV-13).
- **DV-52** Chunked append is the segmented mode, selected by `mode`, that `file.write`, `asset.unpack` and `asset.pack` share. `file.write` and `asset.unpack`: `begin` creates a private temporary file writable only by the device in the target's own directory and hands back the `append_id` of this append; `append` adds one chunk to the end of that temporary file and hands back the accumulated length; `commit` checks the temporary file against the caller-declared total length and SHA-256, after which `file.write` renames it once to the formal file and `asset.unpack` unpacks it into a private directory and publishes with one rename; `abort` deletes the temporary file and changes no existing entry. `asset.pack`: `begin` packs the directory once into a private snapshot beside it and hands back its id, encoded length and digest; `read` returns one range of the snapshot by the range rules of `file.read`; `abort` releases the snapshot. Without `mode` the original semantics of each primitive are kept. The device MUST reject an unknown `append_id`, a finished append, an `append` over the per-chunk cap, and a `commit` whose length or digest disagrees; none of these rejections publishes or changes a formal entry. An entry in progress belongs to the primitive, data root and target its `begin` named: no mode of another primitive continues or releases it, so a source device that serves `asset.pack` alone has its snapshots released without any grant of `asset.unpack`. An entry in progress lives only in device memory: after a device restart the old `append_id` is invalid and a leftover temporary file MUST NOT be reused by a later request. The table of entries in progress is bounded at 256 per device runtime: a `begin` that would exceed it is rejected with `RESOURCE_EXHAUSTED` and creates nothing. An entry that no mode has named for 24 hours is released at the next `begin`, whatever directory that `begin` is in, as if it had been aborted. The device runs no sweep of its own: on a runtime that sees no further `begin`, an abandoned entry keeps its file and its table place until the runtime restarts, and a table full of such entries refuses new `begin`s until then. The next `begin` in the same directory cleans up residue older than 24 hours; an append still live in the table is not residue however old its file is, and is never touched by that cleanup. The capability fact `file_append` is a single boolean, and it is true only when the binding grants all three of what a transfer needs: the append mode of `file.write`, the segmented read of `asset.pack`, and the segmented landing of `asset.unpack`. A binding that grants only some of them states false, because a caller that trusted a partial yes would reach `PERMISSION_DENIED` halfway through a transfer. This is deliberately coarser than the grants themselves: such a binding does not support chunked append as far as its caller can tell, and every tool that needs the mode fails on it with `DEVICE_UNSUPPORTED` before touching any file — CopyFile included, although a copy uses the `file.write` append alone. A binding that is to serve CopyFile must therefore grant the three primitives together.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| 一端使用普通路径，另一端定位到不同设备 | 普通路径按活跃空间解释，定位符按其设备的规则解释；权限与复制共用各自设备声明的位置 | DV-01、DV-16、PM-22 |
| 目标文件或父目录尚不存在 | `exists: false` 仍带真实路径，允许后按既有写入语义创建 | DV-16 |
| 来源不存在 | 不伪造来源内容，保留既有 `PATH_NOT_FOUND` 失败身份 | DV-16、EX-04 |
| Windows 的盘符、UNC、分隔符或大小写变化 | 路径解析由文件所在设备完成；比对遵循该设备的操作系统规则 | DV-02、DV-08 |
| `pre_tool` 改写了任一路径参数 | 两端声明对应校验通过的改写结果，规则仍匹配该生效参数 | HK-04、PM-02 |
| 审批期间切换当前空间，或重建存储与推进者 | 复用审批快照及审批开始前的生效配置固定的设备和路径，不改变批准对象 | D-06、DV-20、T-23 |
| 审批恢复缺审批快照、任一端点声明或对应历史设备定义 | 明确失败，不执行、不补默认、不从最新配置另选设备 | D-06、DV-01 |
| 设备声明的新协议响应缺少、留空或返回非绝对 `resolved_path` | `DEVICE_PROTOCOL_VIOLATION`，不继续判权或复制 | DV-02、DV-16 |
| 设备协议低于包含此必需字段的最低版本 | `DEVICE_PROTOCOL_TOO_OLD`，不降级、不以参数值代替声明 | DV-04 |
| 任一端设备不可达 | 本次调用按既有设备错误失败，不改用本机或其他设备 | EX-04、DV-01 |
| 复制普通文件、空文件与大于单次读取上限的文件 | 逐块读取并追加，来源复核一致后 `commit`，目标一次改名发布，内容与来源一致 | DV-36 |
| 复制耗时超过一个准入时钟窗口 | 每块仍以近期已验证的样本发出：窗口剩余不足一个往返时引擎对同一已验证设备另取样本，复制继续直至 `commit`，不因耗时失败 | DV-36、DV-31 |
| 设备对某一块判定其样本已过期 | 引擎丢弃该样本、另取一个，以同一请求编号重发这一块；复制继续直至 `commit`。同类拒绝再次发生则不再重试，以该拒绝失败 | DV-31、EX-04 |
| 某块读取失败、块之间不衔接或追加被拒 | 引擎 `abort`，明确失败，目标保留原内容 | DV-36、DV-52 |
| 复制期间来源的路径、长度或修改时间改变 | `FILE_CONFLICT` 并 `abort`，不发布，目标保留原内容 | DV-36 |
| 已送出的追加或 `commit` 缺少可信回执 | `sent/unknown`，不自动重发；再次执行需要显式新请求 | DV-36、DV-30、EX-04、DE-06 |
| 设备不支持分块追加写 | `DEVICE_UNSUPPORTED`，来源正文和目标都未访问 | DV-52 |
| 未知或已结束的 `append_id`、超限的块、长度或摘要不符的 `commit` | 设备明确拒绝，不发布、不改动正式条目 | DV-52 |
| 设备在追加中途重启 | 旧 `append_id` 失效并明确拒绝；残留临时文件不被复用，由下一次 `begin` 按期限清理 | DV-30、DV-52 |
| 追加进行中超过 24 小时，同目录又发起另一次 `begin` | 活追加的临时文件不是残留，不被清理；该追加继续追加并在 `commit` 正常发布 | DV-52 |
| 进行中的条目已达 256 条时再发起 `begin` | 设备以 `RESOURCE_EXHAUSTED` 明确拒绝，不创建临时文件，既有条目不受影响 | DV-52 |
| 某条目连续 24 小时没有任何模式指名 | 设备按已 `abort` 释放它：删除临时文件、移出表，旧 `append_id` 之后被明确拒绝 | DV-52 |
| 复制进行中前端查看工具卡 | 卡片按 `tool_progress.percent` 显示完成比例并随每块推进；结束后不再显示 | DV-36、SV-13 |

## Key trade-offs

Reuse `stat` to provide the real path, keeping the existing endpoints and the set of file primitives. Whether a file exists and what its path resolves to are two different facts; `exists: false` does not mean the target location cannot be declared; the engine assembling the data root, borrowing a search result or requiring the model to fill in only absolute paths can none of them replace the device declaration (DV-16).

The effective arguments and the resolved endpoints are saved separately, avoiding changing the meaning of the PM-02 content matcher after relative arguments are turned into absolute ones; the device declaration provides facts only for path permission and execution, granting no right of passage. `approval.started.action` is the persistent basis of the object awaiting approval; the first dispatch after approval keeps the same action, adding no second cross-call cache (HK-04, D-06, T-23).

The required path field belongs to the device protocol; the producers and consumers in the repository use a consistent version; the old protocol is explicitly rejected. Silently filling in the field, guessing the operating system by device name and fixing only the local path are refused, preventing the same call from executing on different objects in different deployment modes (DV-02, DV-04).

Chunked append was chosen, reusing `file.write` and `asset.unpack`: no new primitive and no continuous byte stream between devices. Each chunk is an independent device request with its own admission clock and receipt, so cancellation, cross-node forwarding and the closing of `sent/unknown` all follow the existing rules and no protocol has to be laid down for a long-lived connection. Refused: reading the whole file at once — the frame cap of one request becomes the cap on file size; the engine walking the directory itself and moving files one by one — that loses empty directories, Unix execute bits and the single publication of a whole directory, which `asset.pack` already gets right; the device holding a stateful long stream — the engine may pause arbitrarily between chunks, while a long stream occupies the connection and needs its own timeout and disconnect semantics (DV-30, DV-52). The cost is one more piece of in-progress state on the device, lost on restart, so temporary files must be recognisable and cleanable by later requests, and the state itself is bounded: a table of at most 256 entries per runtime, an entry idle for 24 hours released like an aborted one at the next `begin` (there is no background sweep), and a residue rule that never touches a file a live entry still names (DV-52).

## Reuse and implementation constraints

The local device already has a unified file-path resolution process and the ability to read absolute paths; `stat` reuses it directly. The HTTP device already has the `stat` request and response channel, and the product device file interface and the SDK already have the file-fact types; no new transport route is added.

The standard library and the device's native file system are responsible for symbolic links, the non-strict resolution of a missing target and the local path rules; the engine simulates no remote file system. The existing commit port, sealed configuration and dispatch journal carry the identity and recovery, needing no new dependency, configuration, table or separate state store. The machine contract expresses the new response field and the dispatch declaration; the actual production and consumption use only this one definition.

## Acceptance criteria

The local and the isolated HTTP device hand back an equivalent `resolved_path` under existing files, non-existing targets, symbolic links and different device roots; Windows paths are handled by the rules the device declares. The old protocol, a missing field and an illegal field explicitly fail, and no copy happens.

Reproduce on a temporary device a relative copy whose target root is outside the write scope, confirming it is no longer allowed by the current working directory; at the same time verify that the source read-denial list and the target write scope take the strictest. A PM-02 rule keeps matching the same effective arguments before and after the path declaration is added, and the executed object and the persistent record agree after a hook rewrite.

After a real approval suspension, close and rebuild the temporary Store and ToolPort, then approve and resume: read only the device and path fixed by the original approval snapshot, deciding or resolving nothing again, and dispatch for the first time once approved; when the definition of the same-numbered device in the current workspace or the latest configuration changes, the original object is still accessed, and when the persistent declaration is missing it fails and does not copy. The copy result and the file-change declaration point at the approved target, and the existing acceptance of the other tools and file interfaces keeps passing.

## Glossary

| Term | Meaning in this chapter |
|---|---|
| effective arguments | The arguments written to `tool.dispatched.arguments` after passing `pre_tool` and argument validation; follows HK-04 |
| real path | The absolute location obtained by the device where the file is resolving by the same process as the file primitives, explicitly declared by `resolved_path` |
| two-end declaration | The device id and real path of the source and the target of one CopyFile, saved in the dispatch row's `resolved_paths` |
| chunked append | The segmented mode that appends an arbitrarily long byte sequence in chunks to a private temporary file on the device and publishes once after checking, and reads a packed directory off a snapshot in ranges; shared by `file.write`, `asset.unpack` and `asset.pack` (DV-52) |
| append id | `append_id`: the handle the device hands back when a chunked append begins, invalid after a restart (DV-52) |
| device identity | The object of operation determined jointly by the device id in the approval snapshot and the device definition in the effective configuration before the approval-start row; follows DV-01 |
