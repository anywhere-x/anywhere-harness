---
title: 对话展示
artifact: design
carrier: markdown
---

# 对话展示

[English](README.md) | 中文

<a id="problems-and-goals"></a>

## 问题与目标

同一条回答从逐字生成变成正式条目时不应闪烁或出现两次。更换布局也不应重读会话。两个客户端包分别提供不带风格的对话数据和产品可选的展示。

<a id="scope-and-non-goals"></a>

## 范围与非目标

本篇属于生态层。产品提供授权连接、翻译、卡片、阅读偏好和业务动作；引擎只提供公开读面（DC-06、SV-02、SV-03、SV-13）。不涉及产品数据库和引擎执行逻辑。

<a id="chapters"></a>

## 章节

| 文件 | 内容 |
|---|---|
| [对话数据层和骨架](presentation.zh.md) | 事实归属、风格和行身份 |

<a id="acceptance-criteria"></a>

## 验收标准

[对话展示设计](../../conversation-presentation/design.md)列出公开入口和产品浏览器场景。数据层与骨架可分别加载，产品只通过包入口装配。

<a id="glossary"></a>

## 术语表

对话条目、骨架风格和展示节点见[设计术语表](../../conversation-presentation/design.md#术语表)。
