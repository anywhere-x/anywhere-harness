---
id: device-selection-edges
title: Device-selection boundaries: no usable workspace, a background process's device, and read-back after restart
proves: [DV-01, DV-08, BP-01]
edge: [执行设备环境：代理还没有当前空间（生效配置的 `workspaces` 段没给激活空间），文件或命令类工具被调用, 执行设备环境：当前空间已经不在生效配置的空间清单里（配置换过）, 执行设备环境：读输出 / 停止后台进程没声明设备, 执行设备环境：引擎重启]
---

# Device-selection boundaries: no usable workspace, a background process's device, and read-back after restart

English | [中文](device-selection-edges.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. The request configuration of session `s-dv` declares device
`dev-a`, and the working directory is on it — the device's connection information and starting point exist only in this request configuration,
and the deployment configuration has no device list (CF-13, DV-01).

## When

1. After removing the active field, call a file or command tool. Call again after rebuilding the views.
2. Submit a configuration whose active workspace id is not in the new workspace list.
3. When reading output or stopping a background process, check the cases where the registration row lacks a device id, or disagrees with the original start declaration.
4. Restart the engine, check the current workspace and working directory, then execute a command using a relative path.

## Then

- When the active field is missing, files and commands are refused before dispatch, and the result is the same before and after rebuilding.
- When the active id is not in the list, the configuration is refused, and the inbox and the journal stay as they were.
- A registration lacking a device id cannot be used to read the log or stop the process, and the original process is still running.
- After the restart, the committed active workspace, working directory and relative-path resolution continue in effect.

## Glossary

- **Device state**: an agent's current device plus its working directory on each device; after an engine restart it is
  read back from here.
