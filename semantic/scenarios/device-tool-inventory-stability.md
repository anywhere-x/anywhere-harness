---
id: device-tool-inventory-stability
title: The built-in device tools' manifest stays the same after the workspace and capabilities change
proves: [TL-05, DV-01, DV-02]
edge: [工具与权限：同一 `tools` 与角色下切换工作空间、换设备、设备改为 Local/HTTP/WS, 工具与权限：同一 `tools` 与角色下没有可用空间、设备不可达或设备不支持所需能力, 工具与权限：公开读面与模型请求对照同一份配置]
---

English | [中文](device-tool-inventory-stability.zh.md)

## Given

The same agent uses a fixed built-in tool allowlist. It includes `Bash`, the file tools and the workspace tools.
There is an HTTP device that can execute commands.

## When

1. Look at the public tool manifest and the tool manifest sent to the model. Run a harmless command on the
   executable device through `Bash`.
2. Keeping the allowlist and the agent role, switch the workspace and the device connection method respectively,
   and compare the cases of no current workspace, an unreachable device, a missing command capability and no
   required sandbox.
3. Call `Bash` in the above cases where execution is not possible.

## Then

- Both paths list `Bash`. When switching the workspace or the device, and when a capability is insufficient, the
  tool names, order, parameter schema and descriptions are identical item by item.
- The executable device receives the authorised command, and the model receives the command output.
- With no workspace or an insufficient capability, only that tool call is refused, with the reason given. No
  command request is sent to the device or the host, and no command side effect is produced.

## Glossary

- **Built-in tool manifest**: the declared list the engine builds from the explicit tool configuration and the
  agent role.
