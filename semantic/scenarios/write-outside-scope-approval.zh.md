---
id: write-outside-scope-approval
title: 范围外的写在三种处置下进入审批而不是直接拒绝
proves: [PM-22, PM-24]
edge: [工具与权限：规则数组为空、写操作在 `write.allow` 之外, 工具与权限：`ai_review` 且人在场，拿不准的写入]
---

# 范围外的写在三种处置下进入审批而不是直接拒绝

[English](write-outside-scope-approval.md) | 中文

<a id="given"></a>

## 前提

本地设备（`type: "local"`）绑定工作区；权限为 `workspace_default` 预设，`write.allow` 含 `{workspace}` 与 `{tmp}`。本地运行时在 Ready 帧上报命名目录事实（DV-27），`{tmp}` 因此可以展开。

<a id="when"></a>

## 经过

1. 配置 A：`presence=attended`、`attitude=cautious`。模型调用 `Write` 写工作区外的绝对路径。
2. 配置 B：`attitude=ai_review` 且 `permission.reviewer` 带有效期限。同一调用。
3. 配置 C：`presence=unattended`、`attitude=cautious`。同一调用。

<a id="then"></a>

## 应该看到

- A：调用挂起为 `Ask { reviewer: User }`，等待人类审批；批准后写入完成，拒绝则按拒绝结束（PM-24 在场谨慎行）。
- B：调用交给 AI 审查员，挂起为 `Ask { reviewer: Ai }`；不再因「写范围有条目无法展开」被挡在审批之外（PM-24 ai_review 行）。
- C：无在场审批人，按处置文案拒绝（PM-24 不在场行）。
- 三种情况都不再出现「Writing requires an explicit permission rule or a matching write scope.」的平面拒绝：范围外是「拿不准」（PM-22），不是「拒绝」。
- 本地设备的审批事实来自 Ready 帧的目录事实快照，不再报 `MISSING_FACTS`。

<a id="glossary"></a>

## 术语表

- **拿不准（unsure）**：路径既不在 deny 也不在 allow 里的判定结果，交处置表决定问人、直接做还是拒绝。
- **处置表**：PM-24 按 `presence` 与 `attitude` 组合给出的最终动作。
