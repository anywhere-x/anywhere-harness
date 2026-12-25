---
id: rust-device-unsandboxed-paths
title: Rust Device 的无沙箱工作目录和日志使用系统账户权限
proves: [DV-12, DV-28]
edge: [执行设备环境：Rust Device 无沙箱命令使用宿主为沙箱登记的目录]
---

[English](rust-device-unsandboxed-paths.md) | 中文

<a id="given"></a>

## 前提

同一个系统账户启动 Rust HTTPS Device 和独立的反向 IPC Device，两者都允许无沙箱执行。该账户可写一处 HTTPS Device 登记为受保护的目录。反向 IPC Device 的受限请求单独声明可写目录。

<a id="when"></a>

## 经过

1. 分别通过 HTTPS 和独立的反向 IPC，把该目录用作无沙箱命令的工作目录。
2. 通过 HTTPS，把该目录作为无沙箱后台命令的数据根，并查询该目录中的文件。
3. 通过 HTTPS 请求受限命令在该目录中启动。通过反向 IPC 请求受限命令在另一处可写目录启动，尝试写入受保护的目录。

<a id="then"></a>

## 应该看到

- 两个 Device 的无沙箱命令都可以按系统账户的实际权限写入工作目录。
- HTTPS Device 正常登记后台命令，并在该数据根下写入进程日志。文件原语也可按账户权限查询文件。
- HTTPS Device 在启动前拒绝受限请求。反向 IPC Device 有可用沙箱时只允许写入请求声明的可写目录。没有可用沙箱时在启动前拒绝。受限请求均未写入受保护的目录。

<a id="glossary"></a>

## 术语表

| 术语 | 定义 |
| --- | --- |
| 反向 IPC | 反向 WS 宿主通过私有管道向独立 Device 子进程发出调用。 |
| 受保护的目录 | HTTPS Device 为受限命令明确登记的目录。 |
