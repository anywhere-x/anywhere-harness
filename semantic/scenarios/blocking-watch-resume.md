---
id: blocking-watch-resume
title: The block observer's fallback and the late resolve - patrol fills in the resolve, and a second decision after release
proves: [W-06, W-04, A-06]
edge: [地基：观察收件箱的节点崩溃，或“有消息”提示丢失, 地基：阻塞开始后、释放租约前 `resolve` 已到]
---

# The block observer's fallback and the late resolve - patrol fills in the resolve, and a second decision after release

English | [中文](blocking-watch-resume.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. The main agent `m` hangs on an inbox wait, and an observer node is responsible for releasing the block when the inbox has content.

## When

1. The node observing the inbox crashes, or the "message arrived" hint is lost: nobody sends a resolve. Patrol scans and finds "the inbox has content, the wait has not ended", fills in a resolve, the wait completes and the run resumes (W-06, A-06).
2. A resolve has already arrived after the block began but before the advancer released the lease: after releasing, the releaser does not simply go to sleep but decides the wake condition once more and goes on to advance (W-04) — the late resolve is not lost, and it does not take the next user message to rescue it.

## Then

- A wait does not hang forever because the observer disappeared: patrol is the fallback releaser (W-06).
- "Deciding once more after release" keeps the race between resolve and release from costing an extra round of waiting (W-04).
- A filled-in resolve and a normal resolve take the same ending path (A-06).

## Glossary

- **Observer**: the party that watches the inbox while the agent is suspended and releases the block on its behalf; after a crash, patrol takes over this duty.
