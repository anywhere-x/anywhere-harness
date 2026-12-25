---
id: compaction-stop-ownership
title: A stop during compaction is wound down completely by the new holder of the execution right
proves: [CP-09, CP-16, L-04, L-06, L-09, S-05, SA-04, SV-09, SV-13]
edge: [服务接口：压缩上下文进行中]
---

English | [中文](compaction-stop-ownership.zh.md)

## Given

The agent is in the summary call, and the compaction declaration has been persisted with the execution right; the trigger, the position where the manual compaction intent is consumed, and the content the hook asked to keep are all given explicitly by the producer.

## When

1. The user stops the main agent through another entry; another time the main agent stops a subagent that is compacting.
2. The stopping party reclaims the execution right, completes the wind-down together with the run end per the compaction declaration, and the old summary call receives a cancellation.
3. Stop again, then resume or take over that agent; also do a control where the node advancing it crashes during a summary call and is taken over.

## Then

- While the compaction is in progress only live progress is shown, and the ordinary stage of the agent snapshot stays empty.
- A user stop and a parent-agent stop both leave only one interrupted-compaction outcome, with the owning run, trigger, consumption position and hook content complete; there is no successful cut point or summary.
- The original context does not fold, the manual compaction intent is consumed once, and resuming does not summarise again; the stopped subagent still hands back a stopped result.
- The old holder of the execution right MUST NOT write a result or clear the declaration, and when completion races with a stop there can only be one compaction outcome.
- The plain-crash control fabricates no interrupted outcome; taking over the same run can start the summary again.

## Glossary

- **Compaction declaration**: the identity of this compaction, registered on the lease by the holder of a valid execution right, together with the information needed to wind down completely.
