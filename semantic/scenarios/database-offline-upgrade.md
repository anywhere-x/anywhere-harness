---
id: database-offline-upgrade
title: A normal engine start does not upgrade; the embedding host checks for exclusivity before starting
proves: [DB-04, RT-10]
edge: [服务接口：内嵌库升级失败或部署锁已占用]
---

English | [中文](database-offline-upgrade.zh.md)

## Given

The host uses the engine delivered with the product and an isolated local data directory.

## When

1. Call the offline upgrade before the first start, then start the engine normally.
2. Attempt the offline upgrade while running and after stopping respectively, and check the version.
3. Change to an unsupported version and attempt a normal start and the offline upgrade respectively.

## Then

- An empty directory is not given a database by the upgrade command. The first start uses the complete baseline; exclusivity cannot be obtained while running, and no upgrade is needed after stopping at the same version.
- An unsupported version is rejected, and the old data is unchanged. An upgrade failure is received by the host, which does not go on starting.
