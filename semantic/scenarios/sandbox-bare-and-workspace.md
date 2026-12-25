---
id: sandbox-bare-and-workspace
title: No sandbox when permissions have no boundaries, and a command uses the new directory after the product switches workspace
proves: [DV-08, DV-09, DV-10, PM-23]
edge: [执行设备环境：没有边界且设备没有沙箱, 执行设备环境：产品配置更新工作目录后再跑命令]
---

English | [中文](sandbox-bare-and-workspace.zh.md)

## Given

The device can declare that it has no sandbox. The product can declare permissions with no path boundaries, or
use `{workspace}` to limit the writable directory. Two workspaces have different working directories, each with
a distinguishable marker file.

## When

1. Prepare commands with no path boundaries and with a `{workspace}` write boundary for the device that has no
   sandbox.
2. The product selects A in the first message, then submits a configuration update selecting B. In both places run
   a command that reads the relative-path marker.

## Then

- When the host allows execution without a sandbox and the permissions have no path boundaries, an ordinary
  command gets a no-sandbox policy.
- When there is a write boundary, `{workspace}` expands to all the configured workspace roots on the executing
  device. When the device reports that it has no sandbox, the engine still hands over the restricted policy, and
  the device is responsible for enforcing the policy.
- After the product configuration takes effect, the command can read the new workspace's marker. Both commands
  execute in their own selected working directory.

## Glossary

- **No boundaries** means the write scope is the whole disk and there is no deny list.
- **`{workspace}`** expands to the set of workspace declaration roots of the executing device in the calling
  agent's effective configuration.
