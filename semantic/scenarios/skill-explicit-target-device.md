---
id: skill-explicit-target-device
title: Skill loads by the required device id and reuses that device's skill copy
proves: [SW-03, SW-04, SW-05, DV-25]
edge: [工具与权限：缺少 `device_id` 或指定未知设备, 工具与权限：交替为同一技能指定两个目标设备]
---

English | [中文](skill-explicit-target-device.zh.md)

## Given

The effective configuration contains one skill source and two writable target devices. One of the targets does not appear in the current workspace list. The two targets use independent product data directories.

## When

1. Check the `Skill` arguments the model sees. Try omitting `device_id`, then designating a device id that does not exist.
2. Select target A, target B and target A in turn for the same skill. Read each time the skill body, the returned directory, the device operations and the current workspace.

## Then

- `skill` and `device_id` are both required. The tool declaration only states what the target device ID is for and lists no device, including devices not associated with a workspace. Omitting it or an unknown device is rejected before dispatch, and the device receives no operation.
- Selecting A and B for the first time publishes one complete copy respectively, returning the target device and the actual directory. Selecting A again reuses its copy. The current workspace is unchanged.

## Glossary

- **Target device**: the device explicitly designated by this `Skill` call; the directory attached to the body is on that device.
