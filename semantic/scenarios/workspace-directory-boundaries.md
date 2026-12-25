---
id: workspace-directory-boundaries
title: A committed tool position declaration enters the configuration baseline of the next input
proves: [DV-08, CF-21]
edge: [执行设备环境：已提交的旧工具位置声明参与历史配置重放]
---

English | [中文](workspace-directory-boundaries.zh.md)

## Given

The session is initially effective in workspace A. A tool call declares a workspace change in its own
`tool.ended`, records the active workspace as B and commits. The subsequent product input no longer re-declares
the workspace and follows the configuration already in effect.

## When

1. After the tool commits the workspace change, send the next user message, with the configuration not
   re-declaring the workspace.
2. The engine reads in that input and expands the effective configuration.
3. The session rewinds to before the workspace change, replays the effective history again, and checks the
   baseline's value.
4. A fork copies the history containing that workspace change; check the baseline the new session reads.

## Then

- When the next input is read in, the configuration baseline reflects the workspace change the tool committed:
  the active workspace is B, even though that input itself declared no workspace (DV-08).
- The configuration baseline contains the workspace changes committed by historical tool calls, and the merge
  order with the input's declaration is stable: the workspace change the tool committed takes part in the baseline
  computation of the next intake (CF-21).
- Rewind brings the baseline back to the state at the end of the effective history; a fork makes the new session
  read the same baseline as at the checkpoint. The three stores behave the same.

## Glossary

- **Configuration baseline**: the currently committed effective configuration used for comparison and merging
  when an input is read in (CF-21).
- **Tool position declaration**: the workspace change carried by `tool.ended.workspaces`; once committed it takes
  part in the subsequent configuration baseline.
