---
id: device-probe-shell-declaration
title: The liveness probe presents the device's declared command interpreter as it is
proves: [DV-02, DV-21, DO-05, DO-09]
edge: [执行设备环境：探活一台有 shell 能力的设备, 执行设备环境：探活一台没有 shell 能力的设备]
---

English | [中文](device-probe-shell-declaration.zh.md)

## Given

The product holds a device definition with a usable Shell, and an HTTP device definition that explicitly reports the Shell as unavailable.

## When

1. Query the capabilities and system information through the product's device liveness-probe entry, for each device.
2. Request command execution against the device without a usable Shell.

## Then

- The capable device returns the actual interpreter, for example /bin/sh; for the incapable device `shell` is as-is the empty string, and the rest of the system information is still returned normally.
- The incapable device's command request is rejected as DEVICE_UNSUPPORTED, and no execution request is sent to the device.

## Glossary

- **System information**: the operating system, architecture and command interpreter reported by the device itself.
