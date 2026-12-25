---
id: windows-private-temporary
title: Windows 私有临时目录、命令环境与写授权
proves: [DV-11, DV-13, DV-21, DV-41]
---

[English](windows-private-temporary.md) | 中文

<a id="given"></a>

## 前提

在 Windows 实机上启动两个 Rust Device，分别读取设备声明的私有临时目录。使用 PowerShell 及 NTFS 上的隔离夹具。

<a id="when"></a>

## 经过

1. 读取两个 Device 的临时目录事实。对同一个 Device 使用不同的数据根执行命令，只授权该 Device 的私有临时目录。检查默认 TEMP、TMP 和调用方传入的中文环境值。
2. 显式覆盖 TEMP、TMP，分别给予覆盖目录写授权和空写授权。另用真实外部进程检查 PowerShell 管道。
3. 在两处授权写根内创建文件，然后尝试更改文件的 ACL。后续命令只保留其中一处写根，尝试在原写根内写入。
4. 传入与宿主可信环境冲突的 PSModulePath，检查命令是否启动。
5. 分别关闭临时目录为空和非空的 Device。另在带 `OWNER RIGHTS` 继承条目的父目录下创建 Device 私有临时目录，验证能读出其中的标记。

<a id="then"></a>

## 应该看到

- 两个 Device 声明不同的私有临时目录。数据根变化后，默认 TEMP、TMP 仍引用同一个 Device 的私有临时目录。中文环境值保持原样。
- TEMP、TMP 覆盖值传给命令。显式授权允许写入覆盖目录。空写授权时无法写入。PowerShell 管道保留外部进程输出。
- 受限命令在授权目录内创建文件成功，追加 ACL 授权被拒绝。后续命令按本次写根授权，原写根的授权不会留在新令牌里。
- 与宿主可信环境冲突的 PSModulePath 使请求在命令启动前被拒绝。
- Device 关闭时回收空的私有临时目录，保留包含命令数据的目录。带 `OWNER RIGHTS` 继承条目的父目录下，Device 新建的私有临时目录可供受限命令读取。

<a id="glossary"></a>

## 术语表

- 私有临时目录是一个运行设备独立拥有并向调用方声明的随机目录。
- 写根是一次请求明确授权命令写入的目录。
