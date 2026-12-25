---
id: workspace-device-removal-fallback
title: An explicit fallback location is adopted when a device is removed, and conversation still works with no device
proves: [DV-01, DV-08, CF-03, CF-19, SA-05]
edge: [执行设备环境：正在使用的设备被配置删掉（当前空间引用的 `device` 不在新 `devices.list` 里）]
---

English | [中文](workspace-device-removal-fallback.zh.md)

## Given

The main agent and the subagent each execute in their own workspace. The main agent may receive updated device and workspace definitions in later messages, and a subagent follow-up carries the fallback workspace and directory explicitly declared at send time.

## When

1. The main agent intakes a user configuration that removes the old device and explicitly selects the new device's workspace, and goes on accessing relative paths.
2. Before the subagent receives the follow-up, its current device is removed from the parent agent's updated manifest; the main agent moves again after sending, and only then does the subagent intake the follow-up.
3. In another round, during the message's queueing the subagent switches on its own to a still-valid device, then intakes the follow-up. Another time only the device is temporarily offline.
4. Clear the device manifest, give no valid fallback location, or make the fallback workspace's id conflict with a different still-valid workspace declaration of the subagent, respectively. Check the workspaces still switchable. Redeliver and rebuild the views, also verifying old-format journal rows.

## Then

- The main agent uses the new workspace this user request explicitly selected. The subagent continues using its original workspace and directory that still reference a valid device. A workspace referencing a removed device leaves the effective list.
- When the subagent's current device is removed, at most the active fallback workspace and actual directory frozen when the main agent sent are added. If it already has a valid workspace with the same id, the same path and the same device, it uses its own directory. The parent agent's other workspaces are not added, and other still-valid subagent workspaces and directories are kept.
- A temporary outage triggers no fallback switch. The follow-up still updates devices and permissions per the declaration at send time, keeping the subagent's model. The fallback-switch reminder states the reason for the device removal and the location taking effect, and the same event is reminded only once.
- When there is no valid fallback (including a valid-workspace conflict with the same id but a different path or device), there is no active workspace and the location is reminded as unavailable. The product may declare a still-valid location with a later request. The model can go on replying, and dispatched tools and background processes continue to be handled per the original rules.
- Preview, intake, redelivery and rebuild results agree, and relative paths execute in the finally effective directory. Old-format journal rows replay per the original rules.

## Glossary

- **Fallback location**: the workspace definition and actual directory the main agent declares when sending a follow-up, adopted only when the subagent's current device has been removed.
- **Device removal**: the device id no longer exists in the effective configuration manifest; different from being temporarily unreachable.
