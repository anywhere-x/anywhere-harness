---
id: takeover-step-boundary
title: After finishing the old step, takeover decides the next step from a normal boundary
proves: [K-10, K-11, K-12, K-14, CF-03, S-07, M-03, T-10]
edge: [地基：接手已有模型回答但尚未结束的步]
---

# After finishing the old step, takeover decides the next step from a normal boundary

English | [中文](takeover-step-boundary.zh.md)

## Given

A run crashes after the model has already answered, possibly still missing some tool results, or possibly with all tool results committed and the step not yet ended. There are also crash sites where the current step has given a final answer, or where the model attempt is not yet complete.

## When

1. The original advancer is shut down, and the on-disk journal is taken over using a new storage connection and a real runtime.
2. The step budget is set to already full, and the wall-clock budget is set to already full; in another path a user message carrying a new configuration is queued.
3. Takeover is done separately on the sites where all tool results are committed, where the current step has a final answer with no tool call, where the model attempt is not yet complete, and where the user stops while a tool is resuming.

## Then

- The old step fills in only the calls lacking results, and calls already completed or already recorded with an unknown result are not re-executed; once all tools are complete the original step ends exactly once, and subsequent model calls use the next step's number (M-03, T-10, K-10, S-07).
- After finishing step 3, when the step cap or the wall-clock cap is already full, the model is not asked again, and the end reason is explicitly the corresponding budget cap; no extra fourth step is started (K-11, K-14).
- When continuing is allowed, the old step is ended first, then the new step's checks, intake and start are called; the old tools still use the old configuration, the new configuration takes effect only in the new step after intake, and hooks do not pierce through into the old tool phase (K-11, K-12, CF-03).
- The current step's final answer with no tool call completes through the ending gate, not taking an earlier tool answer as this step; an unfinished model attempt is asked again within the original logical step, the existing start row is not duplicated, and earlier tools are not re-executed (K-10, S-07, T-10).
- When the user stops while a tool is resuming, the current run leaves only one stop outcome and opens no new step or new model call (K-10, S-07).

## Glossary

- **Old step**: the logical step whose start fact has been written before the crash and whose end fact has not yet been written.
