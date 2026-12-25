---
id: runtime-stop-cleanup
title: Stop and cleanup in the runtime
proves: [RT-06, RT-07]
edge: [服务接口：并发调用 `stopEngine`, 服务接口：子进程在 `stopEngine` 前已退出]
---

English | [中文](runtime-stop-cleanup.zh.md)

## Given

The launcher has started its own child process. When no data directory is provided, a temporary directory may hold a configuration containing deployment credentials; the directory is the launcher's responsibility to clean up.

## When

1. The child process first exits normally or is forcibly terminated, then the stop entry is called.
2. Another start launches two stop calls at the same time, then calls the stop entry again.
3. Another start's process ignores the normal stop signal, and after the stop budget expires the launcher terminates it forcibly.

## Then

- An already-exited process no longer waits for an exit event that has already happened; the stop entry returns the real exit mode and cleans up the automatically created configuration directory.
- Concurrent calls all wait for the same actual stop to complete, returning the same exit code; a repeated call does not re-report a forced termination as a normal termination.
- A normal stop takes precedence, and only on timeout is the process forcibly terminated; a data directory the caller provided itself is still kept and cleaned up by the caller.

## Glossary

- **private temporary configuration**: the deployment configuration the launcher writes in the automatic data directory, readable and writable only by the current account.
- **stop budget**: the bounded wait from the normal stop signal being sent until a forced termination is allowed.
