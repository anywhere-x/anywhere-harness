---
title: Skills: manifest, index and the Skill tool
artifact: design
carrier: markdown
---

# Skills: manifest, index and the Skill tool

English | [中文](skills.zh.md)

This chapter belongs to the [tools and permissions spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Skills

A skill is a directory on the device: a `SKILL.md` carrying a name and a description, optionally with scripts and material. The model reads the body on demand
to complete a specific kind of task (such as the steps and templates for "publishing a PPT"). The engine stores no skills and scans no directories — the manifest is computed by the product and sent down with the configuration, each item stating clearly the name, the device, the path and an optional version number; the engine does not handle name priority (two different items with the same name is a product configuration error, rejected at load).

- **SW-01** The skill manifest is an item of the request configuration (CF-01): `skills` is an array, each item `{name, description, source_uri, version?}` — name is the name declared by the `SKILL.md` in the skill directory, description is the usage note for the model (pre-read by the product from the `SKILL.md` front matter when assembling the skill directory and sent down with the configuration — the same standing as a subagent definition's label: declared by configuration, translated literally into the system prompt),
  `source_uri` designates a skill directory or an HTTP(S) ZIP per DV-49 (DV-50). version is an optional version identifier: a single path segment (1–255 bytes, not containing `/`, `\`, `:`, control characters, and not `.` or `..`), treated as `v-default` when omitted or null; an empty string or an illegal path segment is rejected at load. **The same version MUST mean the same content; this is guaranteed by the product**: the product is responsible for changing the version number and sending it down with the configuration when it updates skill content; the engine does not read the source directory to compare content, and does not guarantee that what is delivered is the latest version. A missing name, an invalid source or a referenced device not in the effective device manifest, and duplicate skill names, are rejected at load with the field location pointed out. The source content is checked at load.
- **SW-02** The system prompt holds only the skill index: one "name + description" per skill; the body does not enter the system prompt (too long, and reading it when the model uses it is the latest version anyway). The index is assembled in XML
  (wrapped by `<available-skills>`, one `<skill name="…">` element per skill, with the description escaped inside the element — the same assembly style as the subagent definition list's `<available-subagent-templates>`
  (`<template name="…" label="…">`): short identifiers as attributes, body as the element, so that angle brackets and quotes in names and descriptions do not break the structure), with the lead-in placed outside the tags. The description comes from the configuration's skill manifest (SW-01:
  pre-read from the front matter by the product at assembly), and the system prompt translates the configuration literally — there is no "fill back after use" runtime mechanism, and the engine does not read skill files at run time. When a skill file does not exist on the device,
  it is reported truthfully by the result of the model calling the Skill tool (the tool result is that very reminder of "not found, so cannot be used"), and it is not prejudged in the system prompt.
- **SW-03** The body is read in by the read-only `Skill` tool. The arguments `skill` (skill name) and `device_id` (loading target device) are both required. `device_id` matches exactly the `devices.list[].id` of the currently effective configuration. The tool only declares that the target device id is a required string, and lists no device ids, connection addresses, credentials or transport identities (TL-04). A missing argument or a designated unknown device is rejected before any device operation. The tool reads the source according to the `source_uri` declared in the skill manifest (SW-01, DV-25). When the source and the target, after being resolved per DV-35, point to the same connection and the effective authorisation is the same, the original directory is read directly; a different device reference or data root does not require copying the source's absolute path. When the connection target or the authorisation differs, both ends are verified separately, the skill is synced to the target device's data directory, and a network source is loaded per DV-50. It returns the `SKILL.md` body and the resource locator of the actual directory. Loading may select a device not present in the workspace list, and does not change the agent's current workspace. Source read, packing, asset landing and body read (including reads after a cache hit) are independent of the agent's `permission.paths`, `permission.device_paths` and command sandbox.

  `Skill`'s `read_only` declaration states trusted (DC-04, PM-22). The explicit `allow`, `deny` and `ask` that hit this call take the strictest per PM-21, and are then disposed per PM-24. When the decision denies or the approval does not release, it MUST NOT read, pack or land. The actual device operation must still pass the product device authorisation, the device operating system's permissions and the resource ownership check (DV-05, DV-16, SW-05). When the model later reads, modifies or executes skill files through ordinary tools, each call uses the agent's file path permission or command sandbox as usual (PM-22, PM-23).
- **SW-04** A copy is located by skill name and version number: `assets/skills/<name>/<version>/` under the executing device data root is the only copy path of that version, and no sync record is kept. At load the `SKILL.md` of that path is read directly; when the read explicitly returns `PATH_NOT_FOUND`, the whole directory is synced once by the current declaration and then read. Sync landing reuses the existing copy of the same version (DV-14), without overwriting or creating a duplicate directory. Any agent, session and node reuses the same copy by the same path. When the original directory is missing, on another device error, or when it is still missing after a re-sync, a device error is returned.
- **SW-05** A synced copy is published by the executing device's asset landing primitive to `assets/skills/<name>/<version>/` under the data root the product declares
  (DV-14, DV-20). The data root and the working root may overlap. Skill loading, approval and resumption do not check the position of the copy relative to the workspace. The version is the version declared by the configuration, default `v-default` (SW-01). The device writes the complete copy in a private temporary directory and then publishes with one rename; when the target already exists, the existing copy is used. The package is received by chunked append (DV-52), so whether a sync is possible does not depend on the size of the skill directory. The data root is managed by the product, the copy path is determined by name and version, and the absolute path the device returns enters the journal with the tool result for looking back.

  Relative paths of ordinary file tools are still based on the current working directory. When the model calls an ordinary tool to access the copy, it uses the same file permission, device system permission or command sandbox as accessing other paths on the same device (PM-22, PM-23, DV-16). A re-transfer is judged by whether the version path exists (SW-04).
- **SW-06** The engine generates the effective configuration from the skill manifest in the subagent request definition. The `skills` in the definition
  is an array or the literal `"all"`, with elements of the same shape as SW-01. `"all"` and omitting both mean inheriting the skill manifest effective for the parent agent when sent: the engine filters out the items whose source is reachable by this run's effective device manifest (items referencing a device not in the device manifest are removed), then freezes it into the subagent configuration. An empty array means
  no skills. Other string values are rejected at load. When the product Markdown omits
  `skills` or writes `$inherit`, it is sent down as inherited (that is, omitted), and the product no longer pre-fills the manifest. Dispatch and follow-up take effect at the configuration timing of CF-11.
- **SW-07** When the source or target device of a skill is unreachable, this `Skill` call fails with `DEVICE_UNREACHABLE` and does not switch to another device. Other skills and tools remain available.
- **SW-08** Packing and landing are device primitives (DV-14): asset packing (the source device returns the directory as a byte stream in an agreed format, and the engine attaches the version manifest `MANIFEST.json` inside the package: name, version, entry list)
  and asset landing (the executing device unpacks the byte stream to the declared path, publishes atomically once complete, and reuses when a same-name one exists).
  The package reaches the executing device by chunked append (DV-52): the engine takes the package bytes chunk by chunk and appends them, the attached version manifest being counted into the package length and SHA-256, and `commit` checks it before unpacking and publishing. After each chunk the engine updates the `tool_progress` percentage of this `Skill` call from the transferred bytes over the package length (SV-13).
  The Skill tool is the packer of the skill manifest; the primitives are generic directory transport and know neither skills, nor version numbers, nor manifests — the version path and the manifest are generated by the Skill tool per the declaration (SW-04), and the device only does the transport and the same-name ruling.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| `skills` 里缺 name / device / path | 装载时拒绝，报出字段位置 | SW-01 |
| device 不在生效配置的设备清单里 | 装载时拒绝（引擎无法从那台设备取） | SW-01 |
| 清单里两个同名技能 | 装载时拒绝（重名优先级由产品处理，引擎不猜） | SW-01 |
| path 在设备上不存在 / SKILL.md 缺失 | 这次 Skill 调用失败并说明原因 | SW-03 |
| 技能所在空间就是当前空间 | 不拷贝，直接读原目录交回正文与原路径 | SW-03 |
| 同版本第二次调用 | 不重传，直接读版本路径下的已有副本 | SW-04 |
| version 换了值 | 版本路径不存在，整目录同步到新路径；旧版本目录保留 | SW-04 |
| 没写 version 的技能 | 按 `v-default` 路径同步一次后一直沿用；内容更新由产品换版本号声明 | SW-01、SW-04 |
| version 为空串或含路径分隔符等非法字符 | 装载时拒绝，报出字段位置 | SW-01 |
| 技能所在设备离线 | 这次调用失败（DEVICE_UNREACHABLE），别的技能不受影响 | SW-07 |
| 子代理定义省略 skills 或声明 "all" | 继承父代理发送时已生效的技能清单，按本次设备清单筛选后冻结进子代理配置 | SW-06 |
| 继承筛选后没有任何可达来源 | 子代理技能清单为空清单，装载不拒绝 | SW-06 |
| 子代理定义的 skills 是 "all" 之外的字符串 | 装载时拒绝 | SW-06 |
| 模型想执行技能里的脚本 | Bash 等普通工具照常裁决并执行各自的沙箱策略 | SW-03 |
| 技能路径命中代理文件读写拒绝或执行设备没有命令沙箱 | 技能加载按自身的规则与设备授权执行，同步副本照常落入产品数据根 | SW-03、SW-05、SW-08 |
| Skill 命中显式工具权限规则 | `allow` 按 PM-21 表态，`deny` 拒绝，`ask` 按 PM-24 处置。只有裁决放行才访问技能内容 | SW-03 |
| 技能所需的设备操作被拒绝 | 产品设备授权或设备操作系统权限拒绝时，这次 Skill 调用失败，保留设备失败原因 | SW-03 |
| 已同步技能后切换执行设备 | 在指定的新目标设备按版本路径读取或同步，交回该设备上的目录与正文 | SW-03、SW-04、SW-05 |
| 缺少 `device_id` 或指定未知设备 | 派发前明确拒绝，不接触设备 | SW-03 |
| 交替为同一技能指定两个目标设备 | 各设备按自己的版本路径读取或同步，不改变当前工作区 | SW-03、SW-04 |
| 副本读取返回 PATH_NOT_FOUND | 只重同步一次；仍缺失或其他错误按设备错误结束 | SW-04 |
| 另一代理或会话已发布同版本副本 | 直接读取同一版本路径，不再搬运 | SW-04、DV-14 |

## Key trade-offs

- **The engine scans no directories and stores no skills**: chosen — the product computes the manifest and sends it down with the configuration. Rejected: the engine scanning the skill directories of each device at startup — a device may be offline and a directory may change, and "the snapshot at startup" is old news by execution time; also rejected the engine maintaining a skill library itself — which skills to use is the product's answer to "what should this agent know", not a fact of the engine.
- **The index goes into the system prompt, the body is read on demand**: chosen — the system prompt holds only name + description. Rejected: injecting every body into the system prompt — the bodies of dozens of skills blatantly occupy the context, and the model pays for them even when it does not use them; the Skill tool lets the model read on demand, and only what is used is paid for.
- **Skill loading and working-file operations each have their own authorisation**: `Skill`'s read-only declaration states trusted, syncing publishes only to the product device's data root, and the product may still set explicit permission rules for `Skill` (SW-03, PM-22). When the model later operates on skill files, ordinary tools decide file or command permissions as usual.
- **The version path is the fact; no sync record is kept**: chosen — the deterministic path `assets/skills/<name>/<version>/`, synced when it cannot be read, reused when a same-name one exists (SW-04, DV-14). Rejected: keeping a sync record per agent and checking version and identity — records belonging to agents make every new session and every subagent carry another copy of the same content, and copies accumulate linearly with the number of sessions; also rejected the engine reading the source directory to compare content — reading the source across devices on every load is exactly the overhead on-demand loading is meant to save. The cost is that **the same version meaning the same content becomes the product's contractual duty** (SW-01): when the product changes content without changing the version number, all devices keep using the old copy and the engine does not backstop; under `v-default` a content change takes effect only by changing the version number or the skill name.
- **Version-number judgement is in the tool, not in the device**: chosen — the device only provides the generic directory transport primitive (DV-14). Rejected: the device remembering "the last synced version" or knowing asset types — the device keeps no engine state (DV-06) and does no business reasoning; the version manifest is written into the package by the engine at packing, readable by anyone, not lost on restart, and adds no state to the device.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| skill | A directory on the device: a `SKILL.md` carrying a name and a description, optionally with scripts and material | The manual the model reads on demand (a manifest item of CF-01) |
| skill index | The XML list of "name + description" in the system prompt (`<available-skills>`, one `<skill>` element per skill) | How the model decides whether to read the body (SW-02) |
| Skill tool | The read-only tool of the core family: syncs the skill directory and returns the body and the landing path | The only entry by which the body enters the context (SW-03) |
| synced copy | The copy of the skill directory that lands in the executing device's data directory after cross-device sync | Located by the data root (SW-05), reused by version path (SW-04) |
| version path | `assets/skills/<name>/<version>/`: the only location of a same-name same-version copy on the executing device | The basis of sync-when-unreadable, reuse-when-exists (SW-04) |
| data directory | The `assets/` of the executing device's data root (DV-20): holds synced copies | Its position relative to the workspace does not affect loading (SW-05) |

### Industry terms

| Term | Definition | Used for |
|---|---|---|
| front matter | The metadata block wrapped by `---` at the head of a Markdown file | Where the `SKILL.md` declares the name and description (SW-02) |
| packing | Turning a directory into a byte stream in an agreed format (with relative paths and content) | The form of cross-device transport (DV-14) |
