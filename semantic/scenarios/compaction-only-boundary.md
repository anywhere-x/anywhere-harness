---
id: compaction-only-boundary
title: A compaction-only run ends directly, does not keep running for new messages, and asks no stop hook
proves: [CP-12, K-13, R-12, HK-14, W-02, W-03, D-07]
edge: [地基：只为压缩而起的执行（`stop_reason=compaction_done`）, 工具与权限：只为压缩而起的执行]
---

English | [中文](compaction-only-boundary.zh.md)

## Given

The agent is idle with compactable history; at the start only one compaction request is intaken, and the product has configured a stop hook.

## When

1. The compaction request wakes one run, which generates the summary and the original-text archive.
2. During the compaction another message enters the inbox, not yet intaken. Observe two cases separately: a new request that can wake, and a system notification that does not wake.
3. After the compaction succeeds, end this run directly, without entering the ordinary model loop because of the new message.
4. The upper-layer advancer or patrol handles the inbox by the existing wake rules: the waking request is intaken at the start of the next run; with only a non-waking notification it stays idle and the notification stays in the inbox.

## Then

- The compaction-only run's end reason is compaction_done, with no ordinary model step; the wind-down neither checks nor intakes the inbox, and the new message has no `input.received` of this run.
- The model context has no ordinary-run-end reminder for this run.
- The product's stop hook is not called even once, and the compaction's completion fact is still kept.
- The waking request corresponds to a new run id, and its intake commits together with the new run's start; a non-waking notification cannot start a run on its own merely by being unread.

## Glossary

- **Compaction-only run**: a run that at its start intakes only a compaction intent, with no other question to answer.
