---
id: boundary-injection
title: Step-boundary injection - a producer's reminder enters the journal and the context
proves: [R-10, R-11, V-18, T-24, V-26]
---

# Step-boundary injection - a producer's reminder enters the journal and the context

English | [中文](boundary-injection.zh.md)

## Given

Session `s-70` has been created, with main agent `m`. The assembly registers a test producer (`source=probe`) that returns a notice at the step-3 boundary (kind=system_notice, title "probe", one entry of body) and "none" at the other boundaries. The model advances by script.

## When

1. Steps 1 and 2 advance normally, the producer returns "none" both times, and the journal has no injection row.
2. Before step 3 begins, the injection point at the end of `before_model` executes in turn: intake the inbox (empty) → the configuration has not changed, no swap → the tool sources are unchanged, no further preparation → call the producer and obtain the notice.
3. The Runtime turns the notice into one row of `input.received` (kind=system_notice, source=probe, source key `probe:{run id}:2` — the step number is the previous step's), lands it in one commit, and then appends it to the in-memory context with `context_entries`.
4. `step.started` is written (step number 3), and this step asks the model — the model's input contains that notice.

## Then

- The injection row comes before `step.started`, at the same boundary (T-24); `kind=system_notice` yields no timeline card.
- The model's input for this step contains the notice body (V-18: the context changes only by projection from committed rows).
- Re-entering the same boundary because of compaction: the step number is unchanged, the source key is the same, finding that the row already exists it does not call the producer again, and does not inject twice.
- The injection row is committed and the pending-follow `step.started` is still in the buffer when the node crashes: after takeover there is no open step, and it re-enters `before_model` at the next step boundary; the source key is the same, the existing injection is confirmed from the committed view and skipped.
- In a normal re-entry and in a takeover continuing from a consistent snapshot, the producer is called only once, and the journal read count of the ordinary path is zero.
- The step resumed from an approval suspension gets no injection (it does not go through `before_model`); the next boundary calls the producer as usual, and the change is not lost.
- The producer throws an exception: this run is wound down as failed (K-05), not silently skipped.
- On a normal end and on suspension, the in-memory context handed back equals the context rebuilt by `context_for()` (except the system slot, V-18).
