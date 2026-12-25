---
id: workspace-active-not-in-list
title: 请求配置拒绝引用清单外的激活空间
proves: [CF-01]
edge: [地基：`workspaces.active` 不在 `list` 里]
---

[English](workspace-active-not-in-list.md) | 中文

<a id="given"></a>

## 前提

产品已创建会话，准备投递第一条带完整配置的消息。工作空间清单只含 `fixture`。

<a id="when"></a>

## 经过

1. 在同一配置中声明 `workspaces.active` 为 `absent`，提交消息。
2. 用同一请求编号重新提交，把激活空间改成清单中已有的 `fixture`。

<a id="then"></a>

## 应该看到

- 第一次请求在配置装载时返回 `INVALID_CONFIG`，详情指出 `workspaces.active`，收件箱与会话流水均不增加。
- 修正后的请求成功投递，说明第一次拒绝没有占用该请求编号。

<a id="glossary"></a>

## 术语表

- **激活空间**：请求配置中 `workspaces.active` 引用的工作空间。
