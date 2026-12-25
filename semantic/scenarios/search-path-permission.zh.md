---
id: search-path-permission
title: 搜索工具的路径规则只匹配搜索起点
proves: [TL-15, PM-02]
edge: [工具与权限：权限规则给 Glob / Grep 写 `path_matches`]
---

[English](search-path-permission.md) | 中文

<a id="given"></a>

## 前提

代理当前工作目录已明确；产品对 Glob 和 Grep 的搜索起点声明点名审批规则。

<a id="when"></a>

## 经过

1. 分别指定命中规则与不命中规则的 path，使用相同的搜索表达式。
2. 省略 path，按当前工作目录搜索；另让 pattern 包含会命中路径规则的文字。

<a id="then"></a>

## 应该看到

- 规则只看 path 所声明的搜索起点，命中时点名审批。
- 省略 path 时搜索从当前工作目录开始；规则不会把 pattern 当成路径。

<a id="glossary"></a>

## 术语表

- **边界场景**：正常操作之外，需要明确结果且可重复验证的情况。
