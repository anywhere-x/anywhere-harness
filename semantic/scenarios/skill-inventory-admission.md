---
id: skill-inventory-admission
title: A skill manifest must reference the devices and absolute paths this request declares
proves: [SW-01]
edge: [工具与权限：`skills` 里缺 name / device / path, 工具与权限：device 不在生效配置的设备清单里, 工具与权限：清单里两个同名技能]
---

English | [中文](skill-inventory-admission.zh.md)

## Given

The product sends a message to the main agent through the signed interface. The configuration declares one Windows device and a skill manifest each for the main agent and the subagent.

## When

1. Omit the skill name, the device or the path respectively, then submit a blank usage note, an undeclared device and duplicate skill names.
2. Submit a POSIX path for the device declared as Windows, and submit a relative path in the subagent definition.
3. Submit a valid Windows path with the same request id, filling the same skill name and different usage notes in the main and the sub manifest.

## Then

- An illegal manifest is rejected at message admission, and the error points out the configuration field and the item index. The same request id can still submit a valid manifest.
- Configuration validation needs no access to the device. The skill index in the main agent's request uses the main agent's own manifest and usage notes, and the index carries no device path.

## Glossary

- **Skill manifest** is the skill names, usage notes, source devices and directories the product declares with the request configuration.
