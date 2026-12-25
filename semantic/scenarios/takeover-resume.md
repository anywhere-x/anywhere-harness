---
id: takeover-resume
title: Takeover after a node crash: continuing this run
proves: [S-01, S-02, S-07, L-01, L-02, L-09, P-02, T-10, T-13, M-03, C-10, V-19]
edge: [地基：接手节点也崩溃]
---


# Takeover after a node crash: continuing this run

English | [中文](takeover-resume.zh.md)

## Given

Session `s-52` is already created, the main agent's id is `m`, and two nodes (two store connections) point at the same database.
The model advances by script: the first step asks for a tool call, and at step 3 of execution node A crashes (no more renewing,
no lease release, the process gone).

## When

1. Node A advances the run: steps 1 and 2 each have one tool call, completed; step 3's model answer
   carries two tool calls, one dispatched and not finished, the other not yet dispatched. Node A crashes here.
2. After the lease expires, node B's patrol scans to "the view says running, with no valid lease", grabs the
   expired lease — becoming this run's new holder, and renewing starts as usual.
3. Takeover fills in rows: an attempt that is asking the model gets no row filled in (an in-progress attempt is not in the journal); a dispatched call with no outcome gets `tool.ended(interrupted ·
   unknown)` filled in, the message body truthfully stating "result unknown"; a call not yet dispatched gets none; an open step
   gets no `step.ended` filled in.
4. Rebuild the context from the views (after compaction that is "summary + after the cut point"), and continue from this open step:
   the undispatched call is dispatched and executed as usual, and in the context the model receives, the tool results of the first two steps are both there,
   and the result of the dispatched one is "result unknown".
5. This step finishes, later steps advance as usual, and in the end `run.ended(completed)`.

## Then

- **No second `run.started`**: this is the same run continuing, not a new run.
- The source key of a takeover fill-in row is derived deterministically from the numbers (call id / attempt ordinal / step ordinal): on a repeated
  takeover (the taking-over node crashed too) the rewrite lands on nothing, exactly one row (T-14).
- By `run.ended` the `run` / `step` / `model` pairs are all closed (T-10, T-13).
- The ToolMessage of "result unknown" was handed to the model: it is neither success nor failure, and the model can go and
  check the external state itself (S-01).
- Two nodes take over at the same time: exactly one grabs the lease, and the loser does nothing (L-01).
- Control group — a user stop (SK-05) still winds it down: `run.ended(interrupted)`, the agent returns to idle,
  and the next message starts a new run (S-05).
- A suspended agent (waiting for approval / the inbox / a tool answer) is not in running, and takeover does not touch it:
  resuming goes through resolve / A-06 (S-04, S-07).

## Step-count cap check after takeover and approval recovery (C-10, V-19, K-14)

Run the same session once more, with `max_steps=3`:

1. The run reaches the end of step 2 and node A crashes (this step's `step.ended` is already in the database).
2. Node B takes over and continues: the step number of step 3's `step.started` is 3 — the step number is derived by the commit port from
   `view_agent.step` (C-10); the taking-over side neither counts on its own nor adds one when taking over.
3. Step 3 ends, `view_agent.step=3` reaches `max_steps`, and the run ends as COMPLETED
   (K-14): it neither runs extra because the taking-over side "counts again from 0" nor runs short.
4. Control group — resuming after an approval suspension: step 2 suspends midway waiting for approval, and after approval this step finishes,
   `step.started` is still 2; the next boundary does the cap check as usual. The resumed step is not reopened or recounted.

What should be seen: on the takeover and recovery paths the `step` of every step-level row agrees with the `step.started`
it belongs to; `view_agent.step` is unchanged after recomputation (V-03).
