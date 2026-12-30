---
id: timeline-long-model-text
title: History keeps a long model body and thinking in full
proves: [V-13, SV-02]
---

English | [中文](timeline-long-model-text.zh.md)

## Given

A run commits a model body, thinking and a tool result that are all long — past the former tool preview cap.

## When

1. After the run ends, the product opens this run's history details.

## Then

- The model body and thinking are byte for byte identical to the original text.
- The tool result's message body is exactly the text the tool committed (in this run the offloaded preview TL-19 kept), with no further cut and no ellipsis from the projection.
