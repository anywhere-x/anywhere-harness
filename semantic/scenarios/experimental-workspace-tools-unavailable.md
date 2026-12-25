---
id: experimental-workspace-tools-unavailable
title: The experimental workspace tools enter no agent's manifest, and the product can still choose the location
proves: [TL-05]
edge: [工具与权限：显式选择和权限规则包含实验性内置工具]
---

English | [中文](experimental-workspace-tools-unavailable.zh.md)

## Given

The product configures two workspaces, and a same-name file has different content in the two places. The current active workspace is A. The agent's `tools` allowlist explicitly includes `Read`, `ChangeDirectory` and `SwitchWorkspace`, and the permission rules declare `ask` for each of the two experimental tools.

## When

1. Observe the tool manifest actually sent to the model. The model still generates `ChangeDirectory` and `SwitchWorkspace` calls. Check the outcome, approval, dispatch and current workspace of both calls.
2. The model calls `Read` on a relative path. The product then submits a configuration changing the active workspace to B, and after the configuration takes effect the model reads the same relative path again.

## Then

- The model's manifest contains `Read`, and does not contain `ChangeDirectory` or `SwitchWorkspace`. The explicit allowlist and the `ask` rules do not make them available.
- Both experimental tool calls are rejected before approval and dispatch, with no approval item and no dispatch record. The active workspace and the current working directory are still the original values, and the first read returns A's content.
- The product configuration takes effect as usual, the agent reads in B, and B's content is returned.
