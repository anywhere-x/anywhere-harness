---
id: copy-file-resolved-paths
title: Permission decision, execution and approval recovery of a file copy share the real endpoints the devices declare
proves: [DV-01, DV-02, DV-04, DV-08, DV-16, DV-20, PM-02, PM-13, PM-21, PM-22, HK-04, D-06, T-23, EX-01, EX-02, EX-04, TL-16]
edge: [执行设备环境：一端使用普通路径，另一端定位到不同设备, 执行设备环境：目标文件或父目录尚不存在, 执行设备环境：来源不存在, 执行设备环境：符号链接指向敏感目录, 执行设备环境：Windows 的盘符、UNC、分隔符或大小写变化, 执行设备环境：`pre_tool` 改写了任一路径参数, 执行设备环境：审批期间切换当前空间，或重建存储与推进者, 执行设备环境：审批恢复缺审批快照、任一端点声明或对应历史设备定义, 执行设备环境：设备声明的新协议响应缺少、留空或返回非绝对 `resolved_path`, 执行设备环境：设备协议低于包含此必需字段的最低版本, 执行设备环境：任一端设备不可达]
---

English | [中文](copy-file-resolved-paths.zh.md)

## Given

The copy tool's source and target may be on the same device, on different devices, or in different data roots of
the same isolated HTTP service. Files and sensitive directories are all temporary test material. Both ends'
devices interpret paths differently from the engine's current working directory, the devices support the current
protocol and explicitly report their operating system.

## When

1. Use an ordinary relative path as the source and a locator to designate the target on another device, and read
   the file facts of an existing file at both ends, a not-yet-existing target and a symbolic link. Also verify the
   behaviour with two ordinary paths, two locators and no active workspace. Verify separately the ordinary target,
   the target in a sensitive directory, the source read-deny list and the target write scope, keeping the model
   arguments and the effective arguments after the pre-call hook rewrote them.
2. Decide permission for a Windows device's declared drive-letter path and UNC path; for a declaration that is
   missing, empty, of the wrong type or not a fully absolute path, as well as an old protocol and an unreachable
   device, initiate a copy each.
3. Actually copy on the same device and on two data roots of the same HTTP service, repeating the same
   sub-request; check that reading, fact lookup and writing do not reuse each other's results from another
   primitive.
4. Go through direct release, human approval and AI review separately; after the approval suspends, close and
   rebuild the temporary store and executor, change the same-numbered device definition in the current workspace
   and in the latest configuration, then approve the recovery.
5. On recovery remove the original approval snapshot, either end's declaration or the original historical device
   definition separately and check the failure behaviour; also verify that the device error identity is kept when
   the source does not exist.

## Then

- Each path selects its device independently. Two ordinary paths use the active workspace, and two valid locators
  may be used when there is no active workspace. Every successful file fact carries the complete real absolute
  path the device declared, the target included when it does not exist; the device does not create the target in
  order to resolve the path. Symbolic links and Windows paths are handled by the device where the file lives, and
  the engine MUST NOT stitch host directories to guess a result.
- The rule's content matching keeps matching the effective arguments; path permissions match the explicit real
  positions of both ends. Source read-deny, target write scope and the sensitive-target red line take the
  strictest, and an allow rule MUST NOT remove a red line. When either end refuses, the target keeps its
  original state.
- The copy and the file-change declaration point at the approved target; each file primitive of the source and
  the target uses an independent, stable sub-request identity, and a retry of the same sub-request keeps the
  original identity. The actual target bytes are correct, and no fake success appears where completion is returned
  but nothing was written.
- Dispatch rows released directly and those requiring approval both save both ends' declarations and effective
  arguments. Approval recovery restores the original device by the effective configuration before the original
  approval snapshot, uses only the stored real paths, does not re-run hooks, decisions or path resolution, and
  dispatches for the first time after approval.
- When a persistent fact is missing, a path declaration is invalid, the protocol is old or the device is
  unreachable, it fails explicitly, MUST NOT write the target, and MUST NOT switch to the current workspace, the
  latest same-named device or a local fallback. A missing source fails with the existing PATH_NOT_FOUND and does
  not fake source data.

## Glossary

- Both ends' declarations: the device id and real path of a copy call's source and target respectively; for the
  meaning see the device path design chapter.
- Effective arguments: the arguments that take part in rule matching after the pre-call hook and argument
  validation, following HK-04.
- Sub-request identity: a stable device request number distinguished jointly by this tool call's identity, the
  source or target role and the file primitive.
