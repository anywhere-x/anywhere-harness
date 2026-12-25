---
id: device-entry-data-roots
title: One device execution process publishes run data per device entry
proves: [DV-20]
edge: [执行设备环境：要不同的数据根, 执行设备环境：多个设备条目声明不同的数据根]
---

English | [中文](device-entry-data-roots.zh.md)

## Given

The product configures two Local device entries with different ids in the same session. The two entries are executed by the same device run instance and each declares a different data root. Two workspaces reference the two entries respectively, both working roots separated from the data roots.

## When

1. In the first workspace run a command that will move to the background, printing recognisable log content.
2. Switch to the second workspace and run another command that will move to the background, printing different log content.

## Then

- The two background-process declarations name the corresponding device entry and workspace respectively, and report the same device run instance.
- The absolute log paths of the two declarations lie under the `process-logs/` of the corresponding entry's data root respectively. Reading by path yields each command's actual output. Each directory holds only its own log, and neither working root has produced a process-log directory.

## Glossary

- **Device entry**: the device reference the product declares in the session configuration's `devices.list`, together with its connection information and data root.
- **Data root**: the directory where this device call stores run data.
