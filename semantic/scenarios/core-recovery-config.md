---
id: core-recovery-config
title: Maintenance-run takeover, budget ending and subagent follow-up configuration keep their persistent semantics
proves: [CP-12, CP-16, R-06, S-07, K-14, R-12, CF-03, CF-04, CF-08, CF-11, CF-23, SA-08, PM-25, PM-28]
---

English | [中文](core-recovery-config.zh.md)

## Given

The agent already has a complete history. The user requests only compaction, or runs the last step given by the configuration. Another session's main agent has already dispatched a subagent, and the subagent uses the already-read model and frozen permissions.

## When

1. Start a run only for compaction, and lose the advancing node at three positions — the start already committed, the compaction success committed but the run end not, and the compaction failure committed — then take over on a new node.
2. The model gives the final answer on the last step, and the stop hook vetoes or demands failure respectively; also cover the wall-clock budget running out while the model is returning.
3. The main agent updates the subagent definition and then sends a follow-up; the follow-up goes through cross-agent delivery, the inbox and intake, and the subagent continues to the next step.
4. While the subagent's open step is suspended, update the main definition and send a follow-up, resume that step on a different node, then enter the next step; redeliver the same delivery and rebuild the views.

## Then

- The compaction-only identity commits atomically with the run start; takeover starts no ordinary model or tool step. A committed compaction outcome is not compacted again, a failure is not retried automatically either, and the run ends with compaction_done.
- When the budget runs out the stop hook is not called, the run ends with completed and an explicit budget reason, and the same end row keeps the run_truncated reminder.
- Updating the main definition does not itself change the subagent's already-read configuration. The follow-up carries the complete configuration, and a stable delivery identity produces no second message when it is delivered repeatedly.
- Resuming the open step uses the original configuration, and the follow-up takes effect only after being intaken in the next step; the current instance and a rebuilt instance use the same already-read configuration. The model id is kept as-is or stays undeclared, with no reverse lookup; the preset and name of the frozen permissions are kept as-is.

## Glossary

- **Maintenance run**: a run started only for a manual compaction, which does not enter the ordinary model loop.
- **Already-read configuration**: the complete configuration intaken with that agent's input, recoverable from its journal and views.
