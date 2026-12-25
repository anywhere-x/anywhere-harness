---
id: delivery-crash-points
title: Two crash points of a delivery - a crash after taking effect does not repeat, a crash before it takes effect exactly once
proves: [O-03, O-06, AR-12]
edge: [运行设施：投递生效的事务提交后、节点崩溃, 运行设施：投递生效前崩溃, 运行设施：会话里还有没生效的投递就请求归档]
---

# Two crash points of a delivery - a crash after taking effect does not repeat, a crash before it takes effect exactly once

English | [中文](delivery-crash-points.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. Subagent `sub-1`'s
result travels to the main agent `m` as one cross-agent delivery; the node handling
the delivery may crash at any moment.

## When

1. The node crashes after the transaction in which the delivery takes effect has committed: the delivery row is deleted and the target row is written — after the restart it is not delivered again (O-03).
2. The node crashes before the delivery takes effect: nobody has touched it. It is redelivered after the claim expires; the source key guarantees that even if it is delivered several times it takes effect only once (O-06, O-03).
3. Archiving is requested while the session still has deliveries that have not taken effect: archiving is refused — the target of a delivery cannot be an archived agent (AR-12).

## Then

- Beyond the two crash points there is no third state: either it has taken effect (no repeat) or it has not (the redelivery takes effect exactly once) (O-03, O-06).
- A session with deliveries in flight cannot be archived (AR-12).

## Glossary

- **Source key**: what is recorded on the delivery row as "which fact this entry comes from"; it is what deduplicates when a delivery arrives more than once.
