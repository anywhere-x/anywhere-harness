---
id: rust-windows-sandbox-invalid-root
title: Rust Windows 先核实所有授权根再修改目录 ACL
proves: [DV-13, DV-41]
edge: [执行设备环境：Windows 准备失败或授权根无法验证]
---

[English](rust-windows-sandbox-invalid-root.md) | 中文

<a id="given"></a>

## 前提

Windows NTFS 上创建一个写根以及一个指向另一目录的目录联接，记录两个目录原访问列表。

<a id="when"></a>

## 经过

1. 依次以目录联接、含上级跳转的联接路径、卷根作为第二写根，同一请求第一写根保持有效。
2. 另以与安装或保护路径重叠的目录申请授权。

<a id="then"></a>

## 应该看到

- 每次准备明确拒绝，不返回可启动目标的受限实例。前序有效写根和真实联接目标的访问列表保持不变。
- 安装或保护路径重叠时不得添加能力。
