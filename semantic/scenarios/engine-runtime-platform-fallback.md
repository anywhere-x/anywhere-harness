---
id: engine-runtime-platform-fallback
title: The SDK runtime starts the engine from the installed platform package
proves: [RT-02, RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：宿主显式指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：平台包清单的平台或架构与当前不一致, 服务接口：宿主指定的引擎可执行文件路径为空或仅含空白]
---

English | [中文](engine-runtime-platform-fallback.zh.md)

## Given

The host has installed `@anywhere-x/engine-runtime` together with the entry package `@anywhere-x/engine` and the platform package `@anywhere-x/engine-<os>-<cpu>` of the current platform. The platform package carries the engine executable alone, with a manifest stating its platform, architecture and the engine executable's digest. The device executor is not in it: that comes from the device platform package `@anywhere-x/device-<os>-<cpu>`, and the host has put its path into the deployment configuration as `server.local_runtime.device_executable`.

## When

1. The host calls `startEngine()` without `executablePath`, then reads the ready address and stops.
2. The host passes another executable as the `executablePath` argument of `startEngine()` and calls again.
3. In an isolated copy of the platform package, the host rewrites the manifest to state another platform, and calls `startEngine()` again without `executablePath`.
4. The host calls `startEngine()` with an `executablePath` that is empty or whitespace only, and once with `executablePath` given as `null`.

## Then

- The started program is exactly the executable of the current platform's platform package, resolved from `process.platform` and `process.arch`, and the connection address comes from its actual ready line. The launcher tried no other platform's package. The device executor is not in that package and the launcher resolves none: the path the host put into `server.local_runtime.device_executable`, taken from the device platform package `@anywhere-x/device-<os>-<cpu>`, is in the generated engine configuration verbatim.
- The host's designation takes precedence: the second call starts the executable named by `executablePath`, not the platform package's.
- The third call does not start the mismatched executable: the startup is refused, the launcher does not switch to another source, and the refused start creates no data root and no child process.
- The fourth call is refused before the data root and the child process are created: the error names both sources, the platform package's engine is not started in its place, and no data root exists afterwards. A designation given as `null` is read as omitted instead: only the platform package's engine is started, the ready address comes from it, and the data root is the one the host named.
