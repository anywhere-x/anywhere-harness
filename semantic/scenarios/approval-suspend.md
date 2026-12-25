---
id: approval-suspend
title: Approval suspends and resumes - the step has not ended, the lease is released first
proves: [A-01, A-02, A-04, D-04, R-03, T-23, W-04]
edge: [地基：解除阻塞的节点在恢复前崩溃]
---

# Approval suspends and resumes - the step has not ended, the lease is released first

English | [中文](approval-suspend.zh.md)

## Given

The main agent `m`'s effective configuration has one permission rule: the decision for the tool `Bash` is `ask` (requires approval), and the approval deadline is 10 minutes.

## When

1. A user message wakes a run, and in the first step the model wants to call `Bash`.
2. The tool socket adjudicates by the rule as `ask`: it writes only `approval.started` (call id, the complete action awaiting approval, why approval is needed, the deadline), writes no dispatch row, and returns Suspended. The kernel returns SUSPENDED, and this step does not end (A-04).
3. The advancer releases the lease (W-04). The agent state is in-run + suspended, this item is in `view_agent`'s pending blocks, and patrol does not take it over as a crash.
4. The user approves; the integration layer calls `resolve(block id, approved)`, writing `approval.ended(approved)`, committed on its own.
5. The node that resolved the last block contends for the lease and resumes this step: it restores the originally approved action from the approval snapshot, commits the dispatch row for the first time and hands it to the tool for execution.
6. The tool ends → `tool.ended` → `step.ended` → on to the next step.

## Then

- During the approval the journal has no new model or tool rows, and the lease table has no row for this agent.
- `approval.started` comes before `tool.dispatched`; after the approved resumption there is exactly one `tool.dispatched` row, and the model is not asked again in between.
- What resumes is the same step (the `step` number is unchanged).
- If the user rejects: `approval.ended(rejected)` → `tool.ended(denied)`, the tool is not executed again, and the model sees the rejection reason (A-02).
- Corner case: the node that resolved the block crashes before resuming; patrol finds "needs advancing, no lease", another node resumes this step (W-06), and `tool.dispatched` is not written twice (source-key deduplication).
