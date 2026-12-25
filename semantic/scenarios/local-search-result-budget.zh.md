---
id: local-search-result-budget
title: 本机搜索有大量命中时其他会话仍可使用设备
proves: [DV-22, EW-04, EW-05]
---

[English](local-search-result-budget.md) | 中文

<a id="given"></a>

## 前提

两个会话使用同一个引擎和本机 Runtime，工作空间里有大量普通文件和搜索命中结果。

<a id="when"></a>

## 经过

1. 第一个会话执行本机内容搜索，命中结果的编码大小超过 128 KiB，并在设备声明的结果范围内。
2. 搜索结案后，第二个会话读取一个已知存在的小文件。

<a id="then"></a>

## 应该看到

- 搜索结果满足设备和引擎共同声明的界限。只交付部分内容时，结果明确声明部分性。
- 另一个会话在同一本机 Runtime 上成功读到文件。

<a id="glossary"></a>

## 术语表

- **本机 Runtime**：引擎启动并独占使用的设备子进程及其私有通道。
