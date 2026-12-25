---
id: takeover-gap-table
title: Takeover from crashes in every gap - between dispatch and handover, mid-compaction, between two steps, budget already full
proves: [S-02, S-07, CP-09, K-14]
edge: [地基：崩在“提交派发”和“交执行方”之间, 地基：崩在压缩的摘要调用中间, 地基：接手时步数预算已满, 地基：两个节点同时接手, 地基：崩在两步之间（没有开着的步）]
---

# Takeover from crashes in every gap - between dispatch and handover, mid-compaction, between two steps, budget already full

English | [中文](takeover-gap-table.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Node A advances the main agent `m`'s run, and node B stands by.

## When

1. Node A crashes between "commit the dispatch" and "hand to the executor": the dispatch row has landed. The node taking over consults the crash fill-in table and fills in `tool.ended(unknown)` — an unknown outcome is truthfully written as unknown (S-02, S-07).
2. Node A crashes in the middle of the compaction summary call: compaction has no row yet, and takeover fills in nothing; when continuing, `pre_step` re-decides whether to compact (CP-09, S-07).
3. The step budget is already full at takeover: the run is wound down as COMPLETED — a budget cap is not a failure, the same rule as normal execution (K-14, S-07).
4. Two nodes take over at the same time: exactly one wins the lease, and the loser does nothing (S-07).
5. A crash between two steps (no open step): there are no rows to fill in, and continuing starts from the next step boundary (S-07).

## Then

- Every gap corresponds to one row of the fill-in table: unknown is filled in after dispatch; nothing is filled in mid-compaction or between two steps (S-02, S-07).
- The rows the taker fills in and the rows the original advancer wrote land in the same journal, and the views stitch together into one complete run (S-07).
- A budget cap is likewise wound down as completed on the takeover path (K-14).

## Glossary

- **Fill-in table**: the mapping between crash positions and the journal rows to fill in; the sole basis of takeover recovery.
