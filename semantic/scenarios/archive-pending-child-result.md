---
id: archive-pending-child-result
title: Ordinary archiving is allowed only after the subagent result delivery completes
proves: [AR-12, IB-10]
edge: [地基：归档时还有子代理结果在路上]
---

English | [中文](archive-pending-child-result.zh.md)

## Given

The main agent has ended, and a subagent's ending produced a result not yet delivered. The session has no other work blocking archiving.

## When

1. Ordinary archiving is requested before the result is delivered.
2. After the original delivery takes effect, archiving is requested and then unarchiving.

## Then

- While the result is in transit, archiving is rejected, and the rejection receipt contains that delivery.
- After the delivery takes effect, archiving is possible, and unarchiving keeps the same result's request identity, send time and source.

## Glossary

- **Delivery in transit** means a delivery already persistently registered but not yet written into the target inbox.
