---
id: timeline-long-model-text
title: History keeps a long model body and thinking in full
proves: [V-13, SV-02]
---

English | [中文](timeline-long-model-text.zh.md)

## Given

A run commits a model body, thinking and a tool result exceeding the tool preview cap.

## When

1. After the run ends, the product opens this run's history details.

## Then

- The model body and thinking are byte for byte identical to the original text.
- The tool result's message body is still a bounded preview, with an ellipsis at the truncation point.
