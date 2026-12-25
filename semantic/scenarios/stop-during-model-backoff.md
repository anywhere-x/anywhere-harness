---
id: stop-during-model-backoff
title: The product stops the run during a model backoff wait
proves: [R-02, SV-13, S-05, W-09]
edge: [服务接口：退避等待中产品停止执行]
---


# The product stops the run during a model backoff wait

English | [中文](stop-during-model-backoff.zh.md)

## Given

The model service of one user request returns a retryable failure, the agent has entered the backoff wait, and the live view shows the retry countdown.

## When

1. Wait until the backoff wait has actually begun, then stop that agent through the product entry.
2. Wait for the current advance to end, and read the run outcome, the agent state and the live view.

## Then

- The stop cancels the backoff wait in progress and calls the next model attempt no more; the model service was called only once (R-02, W-09).
- The run ends with the stopped-by-user outcome, and the agent returns to idle (S-05).
- The live view after the end keeps no countdown, thinking or tool entries of this run (SV-13).

## Glossary

- **Backoff wait**: the wait between a retryable failure and the next attempt; it can be cancelled by a stop signal.
