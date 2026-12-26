---
id: engine-runtime-missing-platform
title: The SDK runtime reports a startup error when no engine executable is available
proves: [RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，当前平台的引擎平台包也未安装或不可用]
---

English | [中文](engine-runtime-missing-platform.zh.md)

## Given

The host has installed `@anywhere-x/engine-runtime` and has not passed `executablePath`; no environment variable names an engine executable. The platform package `@anywhere-x/engine-<os>-<cpu>` of the current platform is not installed. A program named `anywhere-engine` happens to exist on the host's `PATH`, and a sibling directory holds a source tree with a built `anywhere-engine`.

## When

1. The product calls `startEngine()`, omitting `executablePath`.
2. The product captures the startup rejection and checks this round's temporary directory and processes.

## Then

- Startup is rejected before creating the data root and the child process. The error names both sources: the host's designation (the `executablePath` argument) and the current platform's `@anywhere-x/engine-<os>-<cpu>`.
- The program on `PATH` is not started. The launcher looks for an engine at no conventional location and uses no sibling source tree or build directory.
