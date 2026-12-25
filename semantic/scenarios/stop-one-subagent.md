---
id: stop-one-subagent
title: The product stopping a single subagent accepts the delivery first, and winds down by the actual state when it takes effect
proves: [SK-05, S-06, O-04]
edge: [服务接口：停止一个子代理, 服务接口：拿主代理编号去停子代理]
---

# The product stopping a single subagent accepts the delivery first, and winds down by the actual state when it takes effect

English | [中文](stop-one-subagent.zh.md)

## Given

The session contains a main agent and one subagent; the subagent may be executing, or may already be idle.

## When

1. The product calls the stop-single-subagent entry, and submits the same round of stop repeatedly.
2. Drive the stop delivery to take effect, observing a running and an idle target separately.

## Then

- The entry writes only one stop delivery carrying the target's run identity and returns `stopping`; no ending row has been written early at the time of the return, and a repeated acceptance does not deliver twice (SK-05, S-06).
- A running target ends with the stopped outcome when the delivery takes effect and returns to idle (S-06).
- When the target is already idle, `stopping` is still returned first; taking effect only deletes the delivery, and fabricates no run or ending row (O-04).
- The main agent id and a nonexistent id are rejected by the existing closed error (SK-05).

## Glossary

- **Single-target stop**: the product explicitly names one subagent; stopping the main agent does not stop it along with.
