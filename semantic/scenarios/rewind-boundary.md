---
id: rewind-boundary
title: Boundaries of rewind - across a compaction cut point, rewinding away a dispatch step, a request to rewind a subagent rejected
proves: [RW-06, RW-10, RW-07, RW-11]
edge: [地基：回退到被压缩隐藏的消息之前, 地基：回退掉了派遣子代理的那一步, 地基：请求回退某个子代理]
---

# Boundaries of rewind - across a compaction cut point, rewinding away a dispatch step, a request to rewind a subagent rejected

English | [中文](rewind-boundary.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Session `s-rw`, where a stretch of the conversation has been folded by compaction, and the main agent has dispatched subagent `sub-3`.

## When

1. The rewind target is before a message hidden by compaction: the hidden marker is withdrawn by calibration, and the folded message becomes visible again (RW-06).
2. Rewinding away the step that dispatched the subagent: the subagent is still in the session and still appears in the subagent panel; the main agent will still receive its result later (RW-10, RW-07) — a rewind is an in-session replay and does not withdraw an external dispatch that has already happened.
3. Requesting to rewind a subagent: rejected (RW-11) — the object of a rewind is the main agent's session, and a subagent has no independent rewind.

## Then

- Compaction's folding follows the rewind calibration, and the hidden content comes back (RW-06).
- After the dispatch row is rewound, the subagent exists as usual and its result is delivered back as usual (RW-07, RW-10).
- The rewind entry recognises only the main session (RW-11).

## Glossary

- **Hidden marker**: the marker after a compaction cut point saying "this stretch has been folded"; withdrawn when a rewind crosses the cut point.
