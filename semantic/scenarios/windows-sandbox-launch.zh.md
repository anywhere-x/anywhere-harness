---
id: windows-sandbox-launch
title: Windows Rust Device 校验授权路径并启动受限 PowerShell
proves: [DV-09, DV-11, DV-13, DV-41]
edge: [执行设备环境：Windows 准备失败或授权根无法验证]
---

[English](windows-sandbox-launch.md) | 中文

<a id="given"></a>

## 前提

在 Windows NTFS 上运行交付形态的 Rust Device 可执行文件。设备已选定 PowerShell。测试经反向设备通道发送受限命令，并在原生 Job 启动器上验证空写授权。

<a id="when"></a>

## 经过

1. 在沙箱能力尚未验证时请求受限命令。显式探测后向两个含中文、空格或单引号的目录写入文件。
2. 收窄下一次命令的写根。分别验证空写授权、写排除、读排除，以及显式获准的无沙箱执行。
3. 把一个合法写根与一个异常写根放入同次请求。异常路径分别是目录联接、带联接祖先的目录、含联接和上级跳转的路径、带通配符的路径、卷根及共享根。
4. 从交付的 Device 可执行文件读取原生启动器的许可说明。

<a id="then"></a>

## 应该看到

- 沙箱能力尚未验证时，受限命令返回 `DEVICE_UNSUPPORTED`。验证通过后，PowerShell 按请求的路径和文字写出文件。
- 收窄后只授权当前写根。空写授权保留正常读取并拒绝创建文件。受限请求带写排除时在启动前拒绝。Windows 命令按系统账户读取权限执行。宿主显式允许的无沙箱请求使用普通启动路径。
- 异常授权根在准备阶段返回 `not_executed`。合法候选根和联接目标维持原有 ACL。合法候选根可以用于下一条正常命令。
- 交付的 Device 可执行文件提供原生 Windows 启动器许可说明，内容与随源码登记的许可一致。

<a id="glossary"></a>

## 术语表

- Windows 原生启动器在 Device 进程内使用受限令牌、ACL 与 Job 管理命令进程。
