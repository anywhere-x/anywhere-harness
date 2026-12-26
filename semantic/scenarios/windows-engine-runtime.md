---
id: windows-engine-runtime
title: The SDK runtime on Windows
proves: [RT-01, RT-02, RT-03, RT-05, RT-06]
---

English | [中文](windows-engine-runtime.zh.md)

## Given

A Windows x64 host starts the same-platform Rust engine from the installed SDK package. The engine installation directory and the data root contain spaces and Chinese characters, and requests are sent over local HTTP.

## When

1. The host explicitly designates the engine executable and starts from a separate installation directory. Read the health status with the actual ready address.
2. Call stop normally. After another start, close the stdin control pipe held by the parent process and wait for the engine to exit.
3. Another start passes no `executablePath`, with the platform package of the current platform not installed.

## Then

- The launcher uses the Windows x64 engine provided by the host, and the HTTP connection address comes from the complete ready line.
- Both the fixed stop frame and the parent-end EOF trigger the engine's graceful exit. The stop result returns after the child process has actually exited.
- When no path is provided, startup is rejected before creating the process, and the error names both sources: the `executablePath` argument and the current platform's `@anywhere-x/engine-<os>-<cpu>`.

## Glossary

- A **control pipe** is a stdin channel held only by parent and child processes, used to tell the engine to enter the stop flow.
