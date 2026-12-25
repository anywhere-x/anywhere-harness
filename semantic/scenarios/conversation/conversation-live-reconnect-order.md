---
id: conversation-live-reconnect-order
title: Reconnecting while an answer streams does not swap thinking and answer
proves: [CVD-02]
edge: [对话展示：回答输出中重连]
---

English | [中文](conversation-live-reconnect-order.zh.md)

## Given

A run already has the formal answer of the previous step. The thinking and the answer of the current step are both on screen, but this step has not been committed.

## When

1. The user reconnects while the answer is streaming and receives a live snapshot containing both this step's thinking and its answer, with the answer before the thinking in the snapshot.
2. This step commits, and formal entries take over the live preview.

## Then

- The previous step's answer stays where it was; the current step always shows the thinking first, then the answer.
- Reconnecting does not change the identity of this step's preview; after the formal entries take over there is no duplicate thinking or answer.
