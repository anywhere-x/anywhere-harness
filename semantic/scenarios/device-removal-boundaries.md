---
id: device-removal-boundaries
title: After the configuration removes a device, no working location or background-process outcome is fabricated
proves: [DV-01, DV-08, BP-02, BP-05]
edge: [执行设备环境：正在使用的设备被配置删掉（当前空间引用的 `device` 不在新 `devices.list` 里）, 执行设备环境：配置变更删掉了有后台进程在跑的设备]
---

English | [中文](device-removal-boundaries.zh.md)

## Given

The agent's chosen workspace references device one; device one still has this agent's background-process registrations. Device two is still usable.

## When

1. A new configuration removes device one, keeping the current workspace declaration and device two.
2. Request reading a file, executing a command, and stopping the background process registered on device one.

## Then

- The file and command are refused before dispatch, silently switching to neither device two, and the original workspace id is not rewritten.
- Stopping the background process explicitly states that the registered device is unavailable, touching no same-named process on other devices.
- The background-process registration is still kept; a device disappearing from the configuration does not mean the process has already ended.

## Glossary

- **Background-process registration**: the process identity, owning agent and original device facts the engine records.
