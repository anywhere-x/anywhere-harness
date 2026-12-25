---
id: same-device-workspaces
title: When several workspaces reference the same device, they share run data and process identity
proves: [DV-08, DV-20, BP-02, BP-05]
edge: [执行设备环境：同一台设备被多个空间引用]
---

English | [中文](same-device-workspaces.zh.md)

## Given

Two workspaces with different working directories reference the same device entry, and the data root is declared by that device.

## When

1. In the first workspace run a command that will move to the background, recording the process identity and the complete log location.
2. Switch to the second workspace, then stop that process through the background-process registration.

## Then

- The switch changes only the workspace and working directory, and the referenced device is unchanged; the original process can still be stopped by its registered identity.
- The run data is still in the same device's data root, and the second working directory has produced no second process-log directory.

## Glossary

- **Device reference**: the device field in a workspace points at the device entry's identity.
