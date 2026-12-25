---
id: subagent-final-followup-runs
title: A subagent receives a nudge during its final answer, and the two runs hand back results separately
proves: [K-13, SA-04, SA-05, W-03]
---

English | [中文](subagent-final-followup-runs.zh.md)

## Given

The main agent has dispatched a subagent to complete a task. The subagent is, in this run, outputting its final answer with no tool call, and the product's ending hook has not asked to continue.

## When

1. Before the subagent's final answer completes, the main agent sends a follow-up "hurry up and tell me"; the nudge has entered the subagent's inbox and has not yet been intaken at an ordinary step boundary.
2. The subagent completes the original task's final answer and ends the original run. The original run's `run.ended` and the cross-agent delivery handing back that run's result are committed in the same transaction, and the result body is the original task's final answer.
3. The upper layer schedules the nudge by the existing W-03, starting the subagent's next run with a new run id, and intaking the nudge at the run start.
4. The subagent answers the nudge and ends the second run, handing the second run's result back to the main agent separately.

## Then

- The original run does not call the model once more because of the unread nudge; the original answer has its own run terminal and independent result delivery, and is not replaced by the post-nudge answer.
- The subagent has two `run.started` and two `run.ended`, with different run ids; the nudge's `input.received` belongs to the second run, not to the original run.
- The two runs each have one result delivery, each referencing its own run id and carrying that run's final answer; the main agent's inbox can receive the original task result and the nudge reply separately.
- Waiting for a manual trigger of the next run is not required; the upper layer can still start the next run immediately by W-03 after the original run winds down. The SA-04 rule of each run handing back a result stays unchanged.

## Glossary

- **Follow-up**: the main agent sending the next user message to an existing subagent.
- **Result delivery**: the cross-agent delivery by which a subagent hands this run's result back to the main agent at the end of each run.
