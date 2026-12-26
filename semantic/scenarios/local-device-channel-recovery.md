---
id: local-device-channel-recovery
title: The engine recovers the device after the local device channel fails
proves: [EW-04, EW-05]
edge: [运行设施：本机设备子进程意外退出]
---

English | [中文](local-device-channel-recovery.zh.md)

## Given

The host has started the local engine with the deployment configuration, naming the device executable as `server.local_runtime.device_executable`. The engine is ready, and the product can read files through the local Runtime.

## When

1. Make the engine-owned device subprocess exit unexpectedly.
2. Wait for the engine to finish pairing the local Runtime, then read the same file.
3. Shut down the engine normally.

## Then

- The diagnostic log records the stage of the channel's first closure and the device's exit status.
- The same engine keeps working. After the old device exits, the engine starts and verifies a new instance, and a new read under the same device succeeds.
- When the engine shuts down, it reclaims the new device subprocess.

## Glossary

- **Pairing**: the startup step in which the engine verifies the device identity, capabilities and private channel protocol.
