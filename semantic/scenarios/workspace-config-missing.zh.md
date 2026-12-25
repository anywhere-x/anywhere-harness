---
id: workspace-config-missing
title: 配置删除空间或激活字段后不沿用旧空间
proves: [DV-01, DV-08, CF-01]
edge: [执行设备环境：`workspaces` 整段被删或 `active` 缺失]
---

# 配置删除空间或激活字段后不沿用旧空间

[English](workspace-config-missing.md) | 中文

<a id="given"></a>

## 前提

代理已有可用空间，之后读入一份删除空间整段或缺少激活字段的新配置。

<a id="when"></a>

## 经过

1. 读入新配置，读取代理当前空间。
2. 分别调用文件读取、目录列表与命令工具。
3. 从流水重建视图后重复读取与调用。

<a id="then"></a>

## 应该看到

- 没有可用空间，不回退到旧记录；重建前后结果相同（CF-01、DV-08）。
- 文件与命令类工具在派发之前拒绝，没有对应派发行，不碰旧空间或其他默认目录（DV-01）。

<a id="glossary"></a>

## 术语表

- **激活字段**：请求配置中的 `workspaces.active`，明确声明当前空间。
