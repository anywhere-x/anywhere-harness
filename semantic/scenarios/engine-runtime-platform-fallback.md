---
id: engine-runtime-platform-fallback
title: The SDK runtime starts the engine from the installed platform package
proves: [RT-02, RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：宿主显式指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：平台包清单的平台或架构与当前不一致]
---

English | [中文](engine-runtime-platform-fallback.zh.md)

## Given

The host has installed `@anywhere-x/engine-runtime` together with the entry package `@anywhere-x/engine` and the platform package `@anywhere-x/engine-<os>-<cpu>` of the current platform. The platform package carries the engine executable with the device executor beside it, and a manifest stating its platform, architecture and each executable's digest.

## When

1. The host calls `startEngine()` without `executablePath` and without `ANYWHERE_ENGINE_BIN`, then reads the ready address and stops.
2. The host sets `ANYWHERE_ENGINE_BIN` to another executable and calls again without `executablePath`.
3. In an isolated copy of the platform package, the host rewrites the manifest to state another platform, and calls `startEngine()` again without `executablePath` and without `ANYWHERE_ENGINE_BIN`.

## Then

- The started program is exactly the executable of the current platform's platform package, resolved from `process.platform` and `process.arch`, and the connection address comes from its actual ready line. The launcher tried no other platform's package. The device executor sits beside the started engine, exactly where the engine starts it from, and its content matches the digest the manifest declares for it.
- The host's designation takes precedence: the second call starts the executable named by `ANYWHERE_ENGINE_BIN`, not the platform package's.
- The third call does not start the mismatched executable: the startup is refused, the launcher does not switch to another source, and the refused start creates no data root and no child process.
