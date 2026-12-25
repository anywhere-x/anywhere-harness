---
id: conversation-live-reconnect-order
title: 回答输出中重连不颠倒思考和回答
proves: [CVD-02]
edge: [对话展示：回答输出中重连]
---

[English](conversation-live-reconnect-order.md) | 中文

<a id="given"></a>

## 前提

一次执行已有前一步的正式回答。当前一步的思考和回答都已显示，但本步尚未提交。

<a id="when"></a>

## 经过

1. 用户在回答输出中重连，收到同时包含本步思考和回答的实时快照，快照中回答先于思考。
2. 本步提交，正式条目接管实时预览。

<a id="then"></a>

## 应该看到

- 前一步的回答仍在原处；当前一步始终先显示思考、再显示回答。
- 重连不改变本步预览的身份；正式条目接管后没有重复的思考或回答。
