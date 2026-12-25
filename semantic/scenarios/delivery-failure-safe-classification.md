---
id: delivery-failure-safe-classification
title: A failed delivery keeps only a safe error classification
proves: [O-07, DC-01]
---

# A failed delivery keeps only a safe error classification

English | [中文](delivery-failure-safe-classification.zh.md)

## Given

A cross-agent delivery has not yet taken effect. An exception occurs while it is being delivered, and its body may contain text handed back by an external system.

## When

1. The delivery attempt returns an exception whose body carries a synthetic marker; no real credentials or business data are used.
2. The system records the failure and schedules an ordinary retry.
3. The persistent failure diagnostics are read.

## Then

- The failure record contains only a safe error code with an explicit classification.
- No exception body is stored truncated as is; the synthetic marker does not enter the persistent failure reason.
- The retry count and timing are updated by the existing rules, and the delivery identity is not changed.

## Glossary

- Synthetic marker: text for tests only, with nothing sensitive, that makes it easy to confirm the propagation path.
- Safe error code: the diagnostic identity the producer chooses from an explicit classification; it contains no arbitrary exception body.
