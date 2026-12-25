---
id: workspace-config-missing
title: A configuration that deletes the workspace section or the active field does not reuse the old workspace
proves: [DV-01, DV-08, CF-01]
edge: [执行设备环境：`workspaces` 整段被删或 `active` 缺失]
---

# A configuration that deletes the workspace section or the active field does not reuse the old workspace

English | [中文](workspace-config-missing.zh.md)

## Given

The agent already has a usable workspace; then a new configuration that deletes the whole workspace section or
lacks the active field is read in.

## When

1. Read in the new configuration and read the agent's current workspace.
2. Call the file read, directory listing and command tools respectively.
3. Rebuild the views from the journal and repeat the reads and the calls.

## Then

- There is no usable workspace, and it does not fall back to the old record; the result is the same before and
  after the rebuild (CF-01, DV-08).
- File and command tools are refused before dispatch, with no corresponding dispatch row, and do not touch the
  old workspace or any other default directory (DV-01).

## Glossary

- **Active field**: `workspaces.active` in the request configuration, which declares the current workspace
  explicitly.
