---
id: rust-windows-sandbox-http
title: Windows 直连 HTTP 按宿主授权启动受限命令
proves: [DV-09, DV-10, DV-11, DV-16, DV-28, DV-32, DV-34, DV-41]
---

[English](rust-windows-sandbox-http.md) | 中文

<a id="given"></a>

## 前提

在 Windows NTFS 临时目录中启动真实 Rust Device 的回环 HTTP 监听器。宿主启用运行设备，禁止裸执行。独立的目录用于本次写授权和对照。

<a id="when"></a>

## 经过

1. 使用有效设备凭证被动读取能力。分别用仅新建请求与普通 `file.write` 写入同名文件，核对内容和 ACL。读取能力后发送无沙箱策略的命令。
2. 用显式探测读取 Windows 沙箱声明。只授权本次写根和设备的私有临时目录，发送一条命令依次写入获准目录和对照目录。
3. 使用同一写范围打开受限 PowerShell 交互终端，发送输入。终端尝试越界写入，在获准目录留下自身和子进程的 PID，然后等待下一次输入。确认两个进程都存活后，从 HTTP 关闭终端。
4. 打开另一个受限终端，输出超过保留窗口的数据，写入结束标记并正常退出。分别从偏移 0 和已淘汰的偏移请求快照。

<a id="then"></a>

## 应该看到

- 被动能力查询返回 Windows 和 PowerShell 语法，未验证的沙箱仍为 `none`。仅新建请求返回 `FILE_CONFLICT`，保留原文件。普通 `file.write` 更新内容并保留目标 ACL。文件操作后的被动查询仍显示沙箱为 `none`。
- 无沙箱命令返回 `PERMISSION_DENIED` 和 `not_executed`，标记文件未创建。
- 显式探测返回 `windows-acl-write` 和部分写限制能力。命令能写入获准根，在对照目录的写入失败并返回非零退出码。
- 交互终端收到输入后仍遵守写范围。关闭回执确认终端已关闭，Windows 进程表中 PowerShell 和它的子进程均已退出。
- 快照返回 `gap`、连续的 1 MiB 尾部字节和正常退出状态。两次快照保留相同的尾部数据，字节偏移对应实际长度，尾部包含结束标记。
