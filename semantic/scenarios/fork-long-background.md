---
id: fork-long-background
title: Two boundaries of fork and injection - a very long subagent background, and subagents running in the source
proves: [F-04, CP-02, F-07]
edge: [地基：子代理背景很长, 地基：分叉时来源会话有子代理在跑]
---

# Two boundaries of fork and injection - a very long subagent background, and subagents running in the source

English | [中文](fork-long-background.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Session `s-fk` has dispatched a subagent whose run record is very long. A new session is forked from the prefix of `s-fk`.

## When

1. The injected subagent background is very long: it is still one injected row, handled into one passage by compaction before the first step (F-04, CP-02) — a long background does not turn it into several rows, and nothing beyond discarding information by truncation is done.
2. At fork time the source session has a subagent running: fork as usual; the subagent is not copied, and the result is delivered only to the source session (F-07).

## Then

- However long, the background is one row of fact, and folding is left to compaction (F-04, CP-02).
- A fork copies the prefix facts and does not copy activity in progress; the ownership of the subagent's result is unchanged (F-07).

## Glossary

- **Injection**: the way the subagent background is compressed into one row written into the new session's context.
