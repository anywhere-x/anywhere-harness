---
id: product-timeline-mix
title: Snapshot consistency of the live document in a mixed scenario: opening a new connection at any cut point equals continuous application from the start
proves: [SV-13, SV-03]
edge: [服务接口：页面在模型逐字输出中途打开, 服务接口：执行结束后打开页面, 服务接口：重试时同一步已推过半截逐字输出, 服务接口：客户端断线重连]
---

# Snapshot consistency of the live document in a mixed scenario: opening a new connection at any cut point equals continuous application from the start

English | [中文](product-timeline-mix.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

Scenario: one run covers thinking + body + two synchronous tools (Bash with live output), a failed
tool, and a final answer after rate-limit backoff; then a further run with only thinking and body. Session main agent `m` goes through the complete
two runs, and all live events are recorded in issue order.

## When

1. Apply all live events from the start continuously into one document by the consumer application rules (SV-13: deduplicate by `rev`, align an `append`'s
   `offset` with the absolute length in hand, tail-trim `tool_output` by the same rule) — this is the baseline.
2. At each event cut point, verify that prefix application throws no protocol error (offset aligned throughout).
3. Terminal-state comparison: the result of replaying the events is identical item by item to the live store's snapshot (rev and items).
4. Both runs have ended: the live snapshot has no entries (the run ending deletes all of that run's entries).
5. The landed model card body and the tool card's `replaces` (persisted in the payload, promoted on read) are complete.

## Then

- Snapshot ≡ the result of applying the events in issue order: disconnecting at any moment, taking the snapshot and continuing to read gives a result completely
  identical to continuous consumption from the start (the structural guarantee of SV-13, not relying on a resend window).
- After the runs end, a new connection's live snapshot is empty; the timeline and the snapshot are the only facts (MB-06).
