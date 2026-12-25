---
id: rewind-run
title: Rewind - append one row, draw the dead zone, views recomputed from scratch match
proves: [RW-01, RW-03, RW-04, RW-05, RW-06, RW-10]
edge: [地基：回退时有子代理在跑]
---

# Rewind - append one row, draw the dead zone, views recomputed from scratch match

English | [中文](rewind-run.zh.md)

## Given

The main agent `m`'s journal reaches row 32: both runs have `run.ended`, and row 20 is the first run's `run.ended`. Currently idle.

## When

1. The user requests a rewind to N = 20. The rewind target lands on a run boundary (RW-01), the main agent is idle, and it is allowed (RW-02).
2. One row `session.rewound(to_seq=20)` is appended, sequence number 33. Rows 21…33 become the dead zone (RW-03).
3. The views are recomputed: ordered entries with row number greater than 20 are deleted; entries with row number not exceeding 20 but whose last-updated row number is in the dead zone are re-folded and calibrated with live rows (RW-06).
4. The user requests a rewind to row 25 again: row 25 is in the dead zone, rejected (RW-04).

## Then

- The rewind appends only one row, deleting or modifying no existing row; sequence numbers keep rising.
- Dead zones can stack, and the dead zone left by the second rewind merges with the first.
- The three views after the rewind match "recomputing from scratch with rows 1…20 only" entry by entry (RW-06).
- Rows in the dead zone still occupy source keys: resending the same request id is rejected, and a new id must be used (RW-05).
- With a subagent running in the meantime: the rewind proceeds as usual, and the subagent is neither rewound nor stopped (RW-10); the result it hands back later enters the main agent's inbox as usual.
