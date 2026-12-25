---
id: compaction-reserve-budget
title: The prediction reads the usage baseline to trigger, and the cut point keeps to the tail budget
proves: [CP-02, CP-03, CF-10]
edge: [地基：预判的 usage 基线有效但字符估算远低于阈值（长中文会话）, 地基：尾部预算内放不下两条消息]
---

English | [中文](compaction-reserve-budget.zh.md)

## Given

A long Chinese-language conversation in which the model has already answered many turns successfully: the agent state view has a valid `context_used` (the usage baseline of the last successful model call plus the estimate of messages added since). Configured `window=128000`, `trigger_ratio=0.8`, `reserve_ratio=0.1`, with a tail budget of 12800 tokens.

## When

1. The user keeps conversing, and the product's ring shows the context is already 800K. At this point the character estimate (body ÷ 4, excluding tool definitions and protocol wrapping) is only around three hundred thousand, below the threshold; while `context_used` is already far beyond `window × trigger_ratio`.
2. The `pre_step` before the next step begins makes the prediction: it reads `view_agent.context_used` and compares it with the threshold.
3. The prediction triggers compaction, and the cut point accumulates from the latest live entry backwards up to the tail budget.
4. After compaction completes, running continues; the ring's number falls back, consistent with the post-compaction context (summary + tail originals).
5. In another session, after compaction completes `context_used` is cleared (the baseline-invalid window), the decision falls back to the character estimate, neither spinning nor missing.

## Then

- The prediction still triggers when the character estimate is below the threshold and the usage baseline is over it: the quantity judged is `context_used`, not the character estimate.
- The cut point lands within the tail budget: the estimated tokens of the kept segment (after the cut point) do not exceed `window × reserve_ratio` (when two messages do not fit, the single most recent one is kept).
- The cut point does not land on a tool-result entry (a call and its result must not be split — an existing property of CP-03).
- When the baseline is invalid, the prediction falls back to the character estimate, behaving the same as the old path.
- After compaction `context_used` is cleared, and the next successful model call re-establishes the baseline (an existing property of V-19).

## Glossary

- **Tail budget**: the token budget for keeping original text after compaction, `window × reserve_ratio`; the cut point converges backwards from the latest entry by it.
- **Usage baseline**: the number in the agent state view's `context_used`: the usage (prompt+completion) of the last successful model call plus the estimated increment of messages added since; of the same source as the product's ring (V-19).
