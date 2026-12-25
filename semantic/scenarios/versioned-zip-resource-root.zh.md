---
id: versioned-zip-resource-root
title: 系统资源的版本目录直接包含资源内容
proves: [DV-50]
---

# 系统资源的版本目录直接包含资源内容

[English](versioned-zip-resource-root.md) | 中文

<a id="given"></a>

## 前提

系统使用 ZIP 加载技能与 STDIO MCP 程序包。

<a id="when"></a>

## 经过

1. 读取一个内容直接放在归档根的 ZIP。
2. 读取一个内容放在唯一顶层包装目录的 ZIP。
3. 读取一个有两层包装目录的 ZIP。
4. 读取一个含越界成员或重复位置的 ZIP。

<a id="then"></a>

## 应该看到

- 前两种包的内容在同一层。版本目录直接包含技能或程序的内容。
- 两层包装只去掉外层，里面的目录结构原样保留。
- 含非法成员或重复位置的 ZIP 无法成为待发布的资源包。

<a id="glossary"></a>

## 术语表

- **版本目录**：由资源名称及版本标识定位的资源根。
