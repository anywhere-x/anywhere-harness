---
id: wake-decision
title: Who should start - the four-row decision and contending for the lease
proves: [W-01, W-02, W-03, W-04, W-05, W-06, W-07, W-08]
edge: [地基：结束关放行后才到的消息, 地基：解除阻塞的节点在恢复前崩溃]
---

# Who should start - the four-row decision and contending for the lease

English | [中文](wake-decision.zh.md)

## Given

The main agent `m` of session `s-1` is idle, and the inbox holds one wakeable user message.

## When

1. After the committer has written a batch of rows it decides once: idle + a wakeable item present → contend for the lease.
2. Two nodes decide at the same time: a conditional update lets exactly one win; the other exits at once, neither queuing nor retrying.
3. The node that won is the advancer; after running it writes `run.ended`, and then decides once more — a message that arrived after the run ended starts the next run immediately.
4. Some run suspends waiting for approval: it releases the execution right; after the approval answer commits, the last block is resolved, W-02 decides "resume this step", and the node that won the lease carries on.
5. When every node has missed it, patrol is the fallback: it scans for agents that "need advancing but have no valid lease" and takes over.

## Then

- The decision has only four rows: in-run, nothing; suspended with all blocks resolved, resume; idle with a wakeable item, start; anything else, nothing (W-02).
- Contending for the lease, at most one succeeds; whoever does not win exits (W-05).
- Only two places start an advance: the decision after a commit and patrol (W-08); nowhere else may pull up a run on its own.
- An approval passing does not change the state to "in-run" — otherwise W-02 would always hit the first row, and the agent would never resume.
- The run title takes the title of the message that woke this run (IB-11).
