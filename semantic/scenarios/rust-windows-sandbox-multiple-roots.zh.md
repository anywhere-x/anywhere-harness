---
id: rust-windows-sandbox-multiple-roots
title: Rust Windows 实际探测并按本次授权写根执行命令
proves: [DV-09, DV-10, DV-11, DV-41]
edge: [执行设备环境：Windows 设备, 执行设备环境：Windows 多个可写目录及后续收窄, 执行设备环境：Windows 配置写拒绝子目录]
---

[English](rust-windows-sandbox-multiple-roots.md) | 中文

<a id="given"></a>

## 前提

用 Windows 上真实的 Rust Device 和 NTFS 临时夹具，启动反向设备通道，固定使用设备探测通过的 PowerShell。测试目录 A、B 互不包含。

<a id="when"></a>

## 经过

1. 先被动读取能力，再显式请求探测并重新读取能力。
2. 请求一个带写拒绝子目录的受限命令。
3. 显式授权设备的私有临时目录和 A、B，用前台命令分别写入两个根；再次运行时只保留私有临时目录和 A，后台命令尝试读 B 并写 A、B。

<a id="then"></a>

## 应该看到

- 未探测时是 none；实机探测通过后声明 windows-acl-write，并明确不支持读和写排除、支持多个写根、部分保证。被动读取不启动探测，返回已验证的事实。
- 写拒绝子目录不被忽略，命令在启动前返回 DEVICE_UNSUPPORTED。
- 首次 A、B 都能写；收窄后 A 可写、B 可读但不能写，旧授权不带入下一次执行。
