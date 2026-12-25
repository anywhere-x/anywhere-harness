---
id: bash-frozen-execution
title: Bash dispatch records the device execution facts, and approval resumption reuses the original working directory and sandbox
proves: [T-23, D-06, V-13]
---

# Bash dispatch records the device execution facts, and approval resumption reuses the original working directory and sandbox

English | [中文](bash-frozen-execution.zh.md)

## Given

The session can execute tools on several devices. The model uses `cwd` to specify the device and working directory for `Bash`. The device returns its authenticated identity and the real working directory.

## When

1. A command with sandbox constraints is directly allowed, then a command needing no sandbox constraints is directly allowed.
2. An approval is initiated. Before approval, the symbolic link of the original location argument is modified to point at another directory. The real directory of the original approval is kept.
3. The approved call is resumed. Another approval attempt resumes after the original device identity has changed.
4. The journal, tool results and public tool cards of both branches are read.

## Then

- The internal journal of a direct dispatch saves the actually configured device id, the stable device identity and the real working directory; with a sandbox it saves the three groups of paths delivered, and without a sandbox `sandbox_paths` is `null`.
- Approval start records the above facts at once. When the original device is available, it executes once in the originally approved real directory along the approved sandbox paths, and the redirected directory has no new result.
- When the device identity has changed, the original call is rejected and nothing is dispatched to a replacement device.
- The public tool card keeps the effective arguments and the result. `bash_execution` appears only in the internal journal.

## Glossary

| Term | Meaning |
|---|---|
| Real working directory | The absolute directory the device resolved and confirmed to exist |
| Stable device identity | The device identifier confirmed after device authentication, saved separately from the reference id in the configuration |
