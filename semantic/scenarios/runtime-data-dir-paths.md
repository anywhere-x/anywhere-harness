---
id: runtime-data-dir-paths
title: Data-root paths in the runtime
proves: [RT-07, RT-08]
edge: [服务接口：调用方给出相对或尚不存在的数据根]
---

English | [中文](runtime-data-dir-paths.zh.md)

## Given

The product has installed the runtime package and the host has designated a Rust engine executable, using an isolated host working directory. The caller chooses its own data root for the engine; the existing directory holds caller files, and the new directory's parent may also not yet be created.

## When

1. The product designates an existing data root by a relative path and by an absolute path respectively, starts the engine with a deployment configuration, then stops normally.
2. The product designates a not-yet-existing data root by a relative path and by an absolute path respectively, starts the engine with a deployment configuration, then stops normally.
3. For the four data roots above, start and normally stop the engine without providing a deployment configuration.
4. After each start check the engine health over HTTP, and after stopping check where the data and the deployment configuration landed.

## Then

- All starts become ready normally and can return a healthy status over HTTP.
- A relative path starts from the host working directory at call time; a non-existent data root and its parent directories are created before startup.
- With a deployment configuration, the engine reads the configuration written this time; the configuration file and the SQLite database designated by a relative path in the configuration are both in the same data root, without concatenating the data-root path twice.
- Without a deployment configuration, the default SQLite database also lands in the designated data root.
- After stopping, the caller's data root, database, deployment configuration and existing caller files are all still kept.

## Glossary

- **data root**: the engine instance's data directory designated by the caller.
- **host working directory**: the working directory the product is in when calling the runtime entry.
