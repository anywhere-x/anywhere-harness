---
id: delivery-effect-deletion-atomic
title: A cross-agent effect and the deletion of its delivery are indivisible, and a retry does no harm to a new run
proves: [O-03, O-04, O-06, SA-03, SA-04, S-05]
edge: [运行设施：投递效果完成、删除投递行之前失败]
---

English | [中文](delivery-effect-deletion-atomic.zh.md)

## Given

A create-subagent, follow-up send, subagent message, return-result or stop-subagent delivery is about to take effect.

## When

1. Inject one failure while the delivery row is being deleted; another time, writing the task fails after the subagent has been created.
2. Remove the fault, retry, then deliver the same identity again.
3. After the stop succeeds, the target starts a new run; then the old stop identity is retried.

## Then

- On failure the effect, the execution-right change and the deletion roll back together; a creation leaves no half-made subagent without a task.
- A failure publishes no completion hint and lights no result-delivery pump; success commits the effect once and then deletes the source delivery.
- Retrying an old stop that has already completed cannot reclaim the right of the new run again, and fills in no second run ending either.
- A compaction interruption and the subagent result still belong to the same successful stop transaction.

## Glossary

- **Delivery identity**: the stable id fixed when that cross-agent action is produced; a retry keeps using it.
