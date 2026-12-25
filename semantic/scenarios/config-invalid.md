---
id: config-invalid
title: A configuration that cannot be loaded errors explicitly - field position, variable name, implementation to do, plaintext key
proves: [CF-01, CF-13, CF-14, CF-15, CF-17]
edge: [地基：部署配置里写错端口名或实现类型, 地基：部署配置里的 `${VAR}` 引用了没设置的变量, 地基：部署配置声明了还没实现的实现类型, 地基：部署配置里出现 `provider` 段（含 `type`）, 地基：`mcps` 段缺 `transport`、缺 `url`（http）或缺 `command`（stdio）, 地基：封闭清单位置（api_key/token/auth）出现明文]
---

# A configuration that cannot be loaded errors explicitly - field position, variable name, implementation to do, plaintext key

English | [中文](config-invalid.zh.md)

## Given

Reproduced with a real engine process and a scripted model service.

## When

1. The deployment configuration has a wrong port name or implementation type: loading errors and points out the field position, and the process does not start (CF-13) — a wrong configuration does not quietly come up with mismatched ports.
2. A `${VAR}` in the deployment configuration references a variable that is not set: startup fails and reports the variable name, without silently leaving it empty (CF-14).
3. The deployment configuration declares an implementation type not yet provided: assembly errors explicitly with "implementation to do", not falling back to an existing implementation (CF-15).
4. A `provider` section (with `type`) appears in the deployment configuration: loading rejects it as an unknown component — the protocol implementation is selected by the request configuration's `model.provider`, and there is no such place on the deployment side; writing it errors naming the field, not silently ignored (CF-01, CF-13).
5. An item in the `mcps` section lacks `transport`, lacks `url` (http) or lacks `command` (stdio): rejected at the format-validation stage, reporting the field position — a tool source is not silently dropped (TL-07).
6. A closed-list position (`model.api_key`, `devices.list[].token`, `hooks[].auth_secret`) is written as bare plaintext instead of an `$enc` transport envelope: the write boundary rejects it directly (400), the configuration does not land in the journal, and the error carries no plaintext (CF-17).

## Then

- All five mistakes stop the process at the startup/loading stage, and the error message points out the position or the variable name (CF-13, CF-14, CF-17).
- A "declared but missing implementation" does not silently degrade (CF-15).
- A `provider` section cannot enter the deployment configuration: loading rejects it as an unknown component, and model configuration has only the one path of the request configuration (CF-01, CF-13).
- A plaintext key cannot enter the configuration, nor the journal (CF-17).

## Glossary

- **Implementation to do**: the implementation type the configuration declares has no corresponding implementation in the current version; assembly must error and must not substitute a similar implementation.
