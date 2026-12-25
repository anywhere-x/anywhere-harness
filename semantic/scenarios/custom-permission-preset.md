---
id: custom-permission-preset
title: The product's permission display name and the engine's preset reference take effect and are echoed separately
proves: [PM-26, PM-28, SV-09]
edge: [工具与权限：产品自组权限以 `name: team_safe` 标记并写全开关、写入范围与说明，没有 `preset`, 工具与权限：`preset` 引用未知名字，即使写全显式权限, 工具与权限：同一权限同时带 `preset: readonly` 与产品显示名]
---

# The product's permission display name and the engine's preset reference take effect and are echoed separately

English | [中文](custom-permission-preset.zh.md)

## Given

The product assembles one complete main-agent permission: it states presence, attitude, the write scope and a description, and is tagged with the permission display name `team_safe`; this is not an engine-defined preset, and no permission preset reference is filled in.

## When

1. Load this configuration, read it in with a message, then read the public configuration and the agent status snapshot.
2. Keep the permission structure unchanged and replace only the permission display name, then compare the effective permissions and the decision and disposition of the same call.
3. Separately load a configuration carrying `preset: readonly` and a product permission display name, and check the complete preset expansion and the echo of both fields.
4. Put a name not defined by the engine into `preset`, and submit once even with the explicit structure written out in full.

## Then

- The product's permission display name is kept as is; with no preset reference no preset is merged in on account of the name, and a main agent's complete permission missing a required field is still rejected (PM-26, PM-28).
- Changing only the permission display name does not change the effective permissions, the decision, the disposition or the AI approval input; the snapshot's `permission.name` is the value the product declared (PM-28, SV-09).
- A defined preset is expanded in full, including its ask/deny rules; the configuration and the snapshot keep `preset` and `name` respectively, and the effective result is not written back into the reference (PM-26, PM-28).
- An unknown `preset` is reported per `INVALID_CONFIG` pointing at the preset reference; it is not treated as a display name or silently ignored (PM-26).

## Glossary

- **Permission preset reference**: `permission.preset`, used to look up a preset the engine has declared and expand it.
- **Permission display name**: `permission.name`, a product tag that is only passed through and echoed and takes no part in the permission calculation.
- **Effective permissions**: the structure actually used for the decision and disposition after expansion and merging.
