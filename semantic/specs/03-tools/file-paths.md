---
title: Real path decision and approval resumption of FileTool
artifact: design
carrier: markdown
---

# Real path decision and approval resumption of FileTool

English | [中文](file-paths.zh.md)

## Problems and goals

An ordinary name in the working directory may be a symbolic link that actually points into a credential directory. Checking only the path assembled from the arguments treats a sensitive write as an ordinary file write; a read may also get around `read.deny`. What the permission MUST answer is "which file is really being operated on", consistent with the object at device execution (PM-13, PM-21, PM-22).

This chapter applies the device path declaration principle already used by CopyFile to the single-path file tools: the device produces the real location, the tool keeps the original arguments, permission and execution share the declaration, and approval resumption still visits the originally approved object. The existing path base, read-write policy, content matcher and approval rule stay unchanged (DV-08, DV-16, PM-02, D-06).

## Target behaviour

FileTool, after the pre-call hook has run and the arguments are validated, uses the device referenced by the current workspace and the current working directory to interpret the declared `path` argument, then reads the protocol 7 `stat.resolved_path` from that device. The real location of a symbolic link and of a missing target is declared only by the device; the engine does not resolve it again on the host file system (DV-02, DV-16).

The same declaration is used for path permission, the sensitive-write decision and the actual operation. Trusted read-only cannot override `read.deny`; an allow rule cannot remove a write red line, and a read does not become a write red line because it hits a sensitive file name. Write and Edit reading the old body or the diff is part of the original write form; no second read-axis decision is added (PM-13, PM-21, PM-22).

## Scope and non-goals

Covers the six actual subclasses of FileTool in the production code, and their current device, path, output identity and approval resumption.

| Existing tool declaration | Actual tool | Effective path mode |
|---|---|---|
| `edits_files = true` | Write, Edit, apply_patch | `write`: the existing write scope, denial list and sensitive-write red line |
| Non-write form and `read_only = true` | Read, List, Glob, Grep | `read`: the existing read denial list and the read-only statement |

The names in the table are only for checking coverage. The producer determines the mode once from the existing explicit attributes; the consumer does not infer by tool name, by whether a method exists, or from a missing field. The argument of the single-path fact corresponds explicitly to each tool's declared `path`, and MUST NOT be guessed from the absence of some path method.

Directory tools cover only the declared directory argument or search starting point; aligning the starting point is not interpreted as having solved recursive child filtering, nor does it change how the device search traverses and returns results. Bash, ChangeDirectory, Skill, arbitrary command text, the policy of image materialisation itself and other tools are out of scope. CopyFile keeps its two-end semantics, declaration shape and frozen design; no device endpoint, protocol version, configuration, dependency, table or deployment action is added.

## System boundary

| Where | Facts or behaviour it is responsible for |
|---|---|
| FileTool producer | Declares the arguments and read-write mode of this call, and obtains the real path on the current device and the working directory facts actually needed |
| Device holding the file | Declares the real location with the same resolution process of the existing `stat` and file primitives, and judges no permission |
| Permission consumer | Executes the original read-write policy with the declared location, and executes PM-02 content matching with the effective arguments |
| Journal and recovery | Keeps the single-path fact and the approval basis, and restores the same device definition by the pre-dispatch historical configuration |
| The six file tools | Use the same frozen device and path, keeping their own read, list, search, edit and result contracts |

## Core structure and data flow

Reuse the `read_permission_facts` and `restore_permission_facts` lifecycles. The single-path producer declares the following facts in a separate `resolved_file` field of `tool.dispatched`; the machine contract makes the required fields and values explicit for this one producer, without filling the old shape with fabricated CopyFile sources or targets.

| Field | Meaning |
|---|---|
| `producer` | Fixed as `file_tool`, stating explicitly that this is a single-path file tool's declaration |
| `mode` | Explicitly `read` or `write`, consistent with the tool's original effective attribute |
| `parameter` | Explicitly the `path` the tool declares; an omitted argument still follows the tool's original meaning |
| `device_id`, `resolved_path` | The device id of this operation and the complete real absolute path declared by the device |
| `patch_paths` | The complete real path array of a multi-file or move patch, whose first item equals `resolved_path`, listing each source and the move target immediately following it in input order. Repeated targets are kept each time, judged for permission on the same device one by one and frozen together; a denial of any target denies the whole |
| `workspace_path` | When the workspace boundary needs expanding and there is a root, saves the real path of the first verified root; when there is no such fact it is explicitly written as null, and the field MUST NOT be omitted. Historical records keep the original working directory facts |

The source path that `apply_patch` deletes or moves may go through a directory alias. If the request path differs from the real path the device returns, the same device MUST confirm the real path of the parent directory, and the call may continue only when the original file name is appended back and it is completely identical to the target real path. A last-level symbolic link is refused; the permission judgement and approval resumption still use the frozen real target.

The effective arguments are saved completely in `approval.started.action.arguments` before the approval, and in `tool.dispatched.arguments` at the first dispatch after approval. The model's original arguments are still in `model.call`; arguments rewritten by `pre_tool` are validated again, and the real path fact corresponds to the rewritten result that passed validation. Path resolution does not rewrite the arguments backwards, and content rules are not changed to match the real absolute path (HK-04, PM-02).

When this call's effective path rule needs `{workspace}`, the producer obtains the real location of all configured workspace roots of that device through the target device's `stat`. When there is no such need, the workspace roots are not queried additionally; the whole process depends on no other device.

The first decision expands the workspace boundary with all verified real roots. `workspace_path` keeps the original shape of the single-path fact, and approval resumption consumes only the approved device and path. Path resolution uses the target device's rules. An explicit wildcard permission directory keeps its original string matching meaning, without additionally probing or normalising its file system target; this chapter does not guess a remote `{home}` or `{tmp}`.

The complete flow is: the hook and argument validation complete, the producer states the arguments and mode explicitly, the current device returns the real path and the necessary working directory facts, the decision and disposition consume this fact, and the dispatch row that releases directly or requires approval saves the same declaration. Each stage reads with the existing stable sub-request identity; path queries and working directory queries use separate stages; a retry keeps the original identity (EX-01, EX-02).

The actual execution consumes only the frozen device and real path. The path entries of Read, Write, Edit, apply_patch and List and the search starting point entries of Glob and Grep are all bound by this fact; it MUST NOT happen that only the first four are fixed while the last two go back to assembling by the current workspace. Read's attachment device reference and the file change declaration also keep the same device identity; the body, list entries and search hits still follow the original output contract (TL-13, TL-16).

## Persistent approval and failure boundary

After a human approval or an AI review suspends, rebuilding the Store, Runtime or advancer recovers `resolved_file` only from the original `approval.started.action`, and restores the original device definition with the effective configuration from before the approval start row. A changed current workspace, or a latest same-id device now pointing elsewhere, can neither change the approved object; device rebuilding still follows the existing factory, deployment policy and sealed key boundary, and connection credentials are not put into path facts (D-06, DV-01, CF-17).

Resumption validates whether the producer type, arguments, read-write mode, device identity and path declaration are complete and consistent with the tool's explicit declaration. The directories, os, sandbox, workspace and scan_no_follow_symlinks of the original device directory snapshot MUST be complete; even when the historical permission has no device_paths it MUST NOT fall back to live capabilities or patch the snapshot with capability default values. A needed working directory boundary without a saved real working directory, a missing original approval snapshot, a missing historical device definition or an illegal path all fail explicitly; `stat` is not re-read, hooks or the decision are not re-run, there is only a first dispatch after approval, and there is no fallback to the current device table. The behaviour of other existing tools without single-path facts is not changed by this (D-06, T-23).

Pre-fact reads stay read-only, and cold HTTP capability or path queries do not block renewal and stop. After the execution right is lost or a cancellation, dispatch, writing or a late outcome MUST NOT continue, still following the existing execution right and stop boundary; an unreachable device, a missing protocol field or an old protocol follows the existing explicit error, and does not degrade into host path inference (L-06, EX-04, DV-04).

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 依据的约束编号 |
|---|---|---|
| Write 或 Edit 的普通参数经链接指向敏感目录 | 按真实目标命中写入红线，无人可批准时不改文件 | PM-13、PM-21、PM-22 |
| Read 的普通参数经链接指向读拒绝目录 | 按真实源路径拒绝，不返回正文或附件内容 | PM-21、PM-22 |
| List、Glob 或 Grep 的起点经链接指向读拒绝目录 | 拒绝本次目录或搜索操作，不以词法别名放行 | PM-22、DV-16 |
| 目标文件或父目录不存在 | 设备仍声明真实位置，按原写入语义判定与创建 | DV-16 |
| 目录工具没有填写可选 path | 按原当前工作目录含义取得真实起点，不跳过声明 | DV-08、PM-22 |
| 工作目录本身是设备侧链接且规则使用工作目录边界 | 由同设备声明真实工作目录，默认范围正确生效 | DV-08、PM-22 |
| 宿主存在同名链接，远端路径并非该链接 | 保留设备事实，不借宿主文件系统改变边界 | DV-02、DV-16 |
| Windows 盘符、UNC、大小写或分隔符变化 | 按设备操作系统处理真实路径及工作目录边界 | DV-02、DV-08 |
| 调用前钩子改写 path 或规则按相对参数匹配 | 事实对应生效参数，内容匹配式继续按生效参数判定 | HK-04、PM-02 |
| 审批挂起后重建存储或更换当前空间与最新同名设备定义 | 原历史设备、路径和必要工作目录事实保持，恢复不再解析或判定 | D-06、DV-01、T-23 |
| 声明缺失、生产者或模式不匹配、历史设备缺失 | 明确失败，不补默认，不执行文件操作 | D-06、PM-22 |
| 路径查询期间停止、失权或设备不可达 | 不发生后续操作或晚结局，保持既有错误身份 | L-06、EX-04 |

## Key trade-offs

The single-path producer uses a separate explicit declaration, and CopyFile's `resolved_paths` keeps its original two-end shape. The two share the device facts and the recovery mechanism, are not recognised by name branches or missing-field heuristics, and do not fabricate nonexistent sources or targets for single-path operations. The original CopyFile design and regressions continue to hold.

The six subclasses hook in at the common path entry, and the read-write policy still comes from the declared attributes. What is chosen is correcting the object of the decision, not changing the meaning of the permission: Edit adds no read axis, aligning a directory starting point does not pass itself off as recursive filtering, and command tools continue to be controlled by the sandbox (PM-22, PM-23).

Working directory facts are obtained by the producer and explicitly marked only when actually needed; the existing protocol 7 is sufficient to express this, and no device capability or configuration is added. Neither host path guessing is accepted, nor is a liveness-probe dependency added for unrelated devices.

## Reuse and implementation constraints

Reuse FileTool's declaration, current workspace and working directory resolution, protocol 7's `stat.resolved_path` and its validator. The device's unified resolution process, standard-library path rules and the native file system already cover the needed operations, with no new dependency or resolution endpoint.

Reuse ToolPort's pre-permission fact entry, the approval action snapshot, the reuse of approval results, and the historical configuration and device factory from before the approval start. Only the fact type and consumption actually needed by this single-path producer are added; no separate state table or cross-call cache is built. The stable sub-request id reuses the existing tool request identity capability; CopyFile's existing identity algorithm stays unchanged.

## Acceptance criteria

On a temporary local machine and an isolated HTTP device, the relative paths, absolute paths and directory default starting points of the six FileTools all match the actual object. Write/Edit's link red line, Read's real read denial, and the denied starting points of the three directory tools all have repeatable public behavioural evidence; the body, modification and output identity of a released file are correct, and argument rules keep their original meaning.

The device link of the working directory itself, a same-name host link, the Windows default working directory scope and the explicit read-write scope all have positive and negative evidence; when working directory facts are not needed, that query or an unrelated device dependency is not produced. A missing target is not created by the path query, and an illegal or missing fact is not treated as the current directory default.

After a real approval suspends, close and rebuild the temporary store and executor, then approve and resume: the original file and device identity hold, and hooks, the decision, `stat` and dispatch are not re-run; a missing declaration, a wrong mode, missing historical configuration, stop and loss of the execution right all do not continue the operation. Human and AI approval are both covered, and CopyFile's approved endpoints, two-end declaration and real HTTP deduplication regressions keep passing.

## Glossary

| Term | Meaning in this chapter |
|---|---|
| single-path fact | The `resolved_file` FileTool explicitly produces: arguments, read-write mode, device and real path and the necessary working directory facts |
| path mode | The `read` or `write` of this single-path operation, declared by the tool's existing effective attribute |
| real path | The absolute location obtained by the device holding the file with the unified resolution process, following the definition in the device path design chapter |
| effective arguments | The arguments saved after the pre-call hook has run and validation has passed, following HK-04 |
