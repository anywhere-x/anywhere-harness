---
id: windows-sandbox-host-scope
title: Windows 受限写根遵守内嵌 Device 的宿主目录限制
proves: [DV-28, DV-41]
---

[English](windows-sandbox-host-scope.md) | 中文

<a id="given"></a>

## 前提

在 Windows 实机运行内嵌 Rust Engine 和 Local Device。宿主将工作区的一个子目录列入 `scope.deny_roots`，并显式允许无沙箱命令。工作区另有一个名称前缀相同的同级目录。

<a id="when"></a>

## 经过

1. 通过产品执行入口发送一个缺少凭证的受限命令。
2. 使用有效凭证申请覆盖受保护子树的父目录，随后改为只授权同名前缀的同级目录和设备的私有临时目录。
3. 使用有效凭证另发一次无沙箱请求，向受保护子树中的测试文件写入内容。

<a id="then"></a>

## 应该看到

- 产品入口拒绝缺少凭证的请求，命令不启动。
- 写根覆盖受保护子树时，入口在启动前返回 `PERMISSION_DENIED`。同级写根按实际目录关系获准，写入成功。
- 独立的无沙箱请求经宿主的 `allow_unsandboxed` 授权后按系统账户权限执行，写入测试文件成功。宿主的目录保护适用于受限命令的写根准备，符合 DV-12 与 DV-41。

<a id="glossary"></a>

## 术语表

- 宿主目录限制由设备宿主配置，与会话的写拒绝列表分别判定。
