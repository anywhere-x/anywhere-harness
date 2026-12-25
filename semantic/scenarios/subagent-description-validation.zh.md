---
id: subagent-description-validation
title: 子代理职责说明必须是非空字符串
proves: [CF-11]
edge: [地基：子代理定义缺 `description`（或非非空字符串）]
---

# 子代理职责说明必须是非空字符串

[English](subagent-description-validation.md) | 中文

<a id="given"></a>

## 前提

产品配置子代理定义，模型需要按职责说明决定派遣对象。

<a id="when"></a>

## 经过

分别装载没有职责说明、空串、全空格、空值、数字和数组的子代理定义，并对照有效说明。

<a id="then"></a>

## 应该看到

- 非法定义在装载时拒绝，错误位置精确到 `subagents[0].description`，不以名称替代职责（CF-11）。
- 有效职责说明原样保留，显示名缺省仍由既定规则产生（CF-11）。

<a id="glossary"></a>

## 术语表

- **职责说明**：子代理定义中给模型选择派遣对象的 `description` 字段。
