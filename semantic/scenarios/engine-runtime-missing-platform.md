---
id: engine-runtime-missing-platform
title: The SDK runtime reports a startup error when no engine executable is designated
proves: [RT-03]
edge: [服务接口：未提供引擎可执行文件路径就调 `startEngine`]
---

English | [中文](engine-runtime-missing-platform.zh.md)

## Given

The host has installed `@anywhere-x/engine-runtime` and has not set `ANYWHERE_ENGINE_BIN`. A program named `anywhere-engine` happens to exist on the host's `PATH`.

## When

1. The product calls `startEngine()`, omitting `executablePath`.
2. The product captures the startup rejection and checks this round's temporary directory and processes.

## Then

- Startup is rejected before creating the data root and the child process. The error explains that the path can be designated through `executablePath` or the host's `ANYWHERE_ENGINE_BIN`.
- The program on `PATH` is not started.
