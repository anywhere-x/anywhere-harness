---
id: delivery-backoff
title: Delivery backoff and races - transient failures double the delay, taking effect in order, a preempted stop winds down only once
proves: [O-05, O-06, O-07, O-09, O-10]
edge: [运行设施：投递一直失败, 运行设施：子代理中途消息和执行结果同时待投, 运行设施：两个停止节点先后收回同一个子代理, 地基：同一批草稿重复提交]
---

# Delivery backoff and races - transient failures double the delay, taking effect in order, a preempted stop winds down only once

English | [中文](delivery-backoff.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

Session `s-life`: main agent `m`, subagent `c-1`. One stop delivery and two result
deliveries are in the delivery table one after another.

## When

1. The stop-subagent wind-down fails midway (releasing the lease throws): the
   whole batch rolls back with no half-finished wind-down; the attempt count
   goes up by one, and the next attempt time is pushed back doubling from 1
   second (O-07); when it is redelivered at expiry, the wind-down and the lease
   release complete at once (O-05).
2. Two result deliveries from the same source to the same target: while the
   earlier one has backed off into the future after a transient failure, the
   later one, even when due, MUST NOT take effect first; after the earlier one
   recovers, both take effect in production order (O-09).
3. Two stop nodes reclaim the same subagent one after the other: one finishes
   the wind-down first, and the other finds the subagent already idle when it
   arrives — it only deletes the delivery and does not write `run.ended` a
   second time (O-07 classifies "preempted" as one kind of transient failure,
   and O-04 only deletes the delivery for an idle subagent).
4. The node crashes before a delivery takes effect: after the claim expires at
   30 seconds it is redelivered; taking effect = writing the target row with
   the delivery id as the source key and deleting the delivery, and an
   existing source key is handled as "already taken effect" — redelivery
   produces no second copy (O-06, O-03).
5. A delivery has failed 10 times in a row, or was produced more than 5 minutes
   ago and has still not taken effect: the diagnostics list the delivery id,
   the kind, the attempt count, the last failure reason and the waiting
   duration, and record no delivery content (O-10).

## Then

- Claiming only avoids duplicated work: claim credential + expiry at
  "current time + 30 seconds" (O-06); correctness comes from the idempotent
  taking-effect of the source key (O-03).
- A transient failure is not given up on: no maximum count is set, backoff
  doubles from 1 second and is capped at 5 minutes (O-07).
- Same source and same target take effect strictly in production order
  (O-09).
- What is exposed as a fault is the facts (id, count, reason, duration), not
  the delivery content (O-10).

## Glossary

- **Transient failure**: a retryable failure such as a busy database, a node
  crash, or a stop wind-down preempted; redelivered after backoff (O-07).
- **Claim**: the credential and 30-second expiry written before a delivery, to
  avoid two nodes delivering the same one (O-06).
