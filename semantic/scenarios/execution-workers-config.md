---
id: execution-workers-config
title: The deployment configuration refuses the retired execution-process count
proves: [EW-01, CF-13]
edge: [运行设施：部署配置声明已退役的执行进程数量]
---

English | [中文](execution-workers-config.zh.md)

## Given

A local deployment configuration that can start, with its working directory and listening port isolated beforehand.

## When

1. Write `server.execution_workers: 1` into the deployment configuration and start the engine.
2. Check the exit status, the startup announcement and the working directory.

## Then

- The process reports that `server.execution_workers` has retired, and startup fails.
- The process has published no listening address, and the working directory holds no engine database or deployment lock.

## Glossary

- Deployment configuration: the declaration that selects and configures the infrastructure when the process starts.
