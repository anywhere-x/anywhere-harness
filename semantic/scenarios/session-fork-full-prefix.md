---
id: session-fork-full-prefix
title: A fork keeps the complete session journal prefix
proves: [F-10, F-11, F-12, F-13]
edge: [地基：会话分叉的前缀包含交错的子代理流水]
---

# A fork keeps the complete session journal prefix

English | [中文](session-fork-full-prefix.zh.md)

## Given

The product's main agent dispatches a subagent and ends one run. The subagent has already written journal before this checkpoint and can keep running after the checkpoint.

## When

1. The product selects the forkable checkpoint given by the timeline and submits a fork. Another product also requests a fork using this source id.
2. The product retries the fork request, and submits a different checkpoint with the same request id. The source and the target each keep running their own new messages.
3. The product archives the target and retries the original fork request, then restores the target. The product forks again using a checkpoint of the target's newly added run.

## Then

- The source product's fork succeeds, and the other product cannot read that source. The target copies all rows up to the checkpoint, and every field except the outer session id is identical to the source. The fork divider immediately following points to the source checkpoint.
- The new session's main agent keeps the original id and is idle at the start. The historical subagent's journal may be kept, while its runs, leases, inbox content and pending items stay with the source. The new history on both sides is appended separately.
- The original request returns the same session both before and after the target is archived, and the same id with different content is rejected. After restoration every copied row still exists, and forking again keeps the existing prefix and dividers.

## Glossary

| Term | Meaning |
|---|---|
| Checkpoint | A history boundary made public by the engine, at which a fork or rewind is possible |
