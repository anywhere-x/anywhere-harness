---
id: engine-internal-wait-same-commit
title: A BL-12 suspension commits with the dispatch and the lease deletion
proves: [BL-12, C-03, L-05, R-03]
edge: [运行设施：引擎内立即等待且为本步唯一未结调用]
---


# A BL-12 suspension commits with the dispatch and the lease deletion

English | [中文](engine-internal-wait-same-commit.zh.md)

## Given

This step of the main agent has only one call, going through the BL-12 suspension path: there is a waitable source, so `wait.started` is written and the step suspends — not the BL-22 skip. It is this step's only open call. `step.started` and `model.call` are still in the pending-follow buffer. The advancer holds the current lease credential.

## When

1. Adjudication allows.
2. The engine puts the dispatch, the wait start and the release of the lease into the same commit.
3. The commit completes.

## Then

- `step.started`, `model.call`, `tool.dispatched` and `wait.started` are in the same transaction, and the lease deletion is in this transaction too.
- After the commit the agent is suspended, and the original credential no longer holds the lease.
- There is no window of "the dispatch is committed but the wait has not started" or "the wait has started but the original credential still holds the lease".

## Glossary

- **BL-12 suspension path**: with a waitable source, `wait.started` is written and the execution right released.
- **BL-22 skip path**: without a waitable source, no `wait.started` is written and the skip result is handed back directly.
