---
id: runtime-private-config
title: The runtime keeps the deployment configuration private
proves: [RT-07, RT-08]
edge: [服务接口：已有部署配置文件的权限允许其他账户读取]
---

English | [中文](runtime-private-config.zh.md)

## Given

The caller's data root already holds a deployment configuration file with over-broad permissions. The new configuration may contain deployment secrets, and the launcher needs to overwrite it and start the engine.

## When

1. Start the engine with a complete deployment configuration, reusing that data root.
2. Check the generated configuration's access permissions and stop the engine normally.

## Then

- When creating or overwriting the deployment configuration, restrict it to the current account for reading and writing before writing the content.
- The engine still starts and stops normally by the caller's configuration.
- The file stays in the caller-designated data root and is not put into the runtime distribution package.

## Glossary

- **deployment configuration**: the configuration that selects the storage, message bus, listening address and deployment secrets at startup.
- **current account**: the operating-system account that starts this engine process.
