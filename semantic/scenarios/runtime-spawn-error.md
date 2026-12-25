---
id: runtime-spawn-error
title: A spawn error from the runtime
proves: [RT-03, RT-05, RT-07]
edge: [服务接口：指定的引擎可执行文件不存在或无法执行]
---

English | [中文](runtime-spawn-error.zh.md)

## Given

The host designates a non-existent engine executable in `executablePath`. The launcher can create the data root automatically, and the caller is also allowed to provide its own directory.

## When

1. The host calls the launcher with a deployment configuration, using respectively the automatic data root and an existing caller directory.
2. The host captures the startup Promise's rejection, continues executing and exits normally.
3. Check the automatic data root and the caller's original directory.

## Then

- The Promise keeps the operating system's error code and the designated path. The host has no uncaught child-process error, and does not exit because of this startup failure.
- The failed child process's stdio is closed, and the automatically created private configuration and directory are cleaned up.
- The caller's original directory and files are kept. The launcher does not retry with another executable.

## Glossary

- A **process creation error** is the structured error returned when the operating system refuses to start an executable.
