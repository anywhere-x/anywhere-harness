---
id: conversation-classic
title: The same conversation data shown in the current style and laid out flat
proves: [CVS-01, CVS-02]
edge: [对话展示：同一组条目重复展示和改用平铺]
---

English | [中文](conversation-classic.zh.md)

## Given

A run contains a triggering input, a finished wait, two completed tool calls and a formal answer at the end.

## When

1. The same entries are shown in the current style twice, then laid out flat in the original order.
2. A process record is appended after the answer.

## Then

- The current style puts the input before the block, hides the finished wait, groups the tool calls and retains the trailing answer. Showing it again does not repaint.
- The flat layout still shows the original order and the finished wait. When a process record follows the answer, the answer is no longer kept at the tail of the block, and the old marker is cleared.
