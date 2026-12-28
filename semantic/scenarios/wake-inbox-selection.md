---
id: wake-inbox-selection
title: Messages are still selected by rule when the inbox is backlogged
proves: [W-02, W-04, W-06, D-07, IB-11, A-06, BL-22, BP-08, CP-10, DV-18]
edge: [地基：收件箱积压大量不符合唤醒或解除等待条件的消息]
---


# Messages are still selected by rule when the inbox is backlogged

English | [中文](wake-inbox-selection.zh.md)

## Given

The inbox has more than 32 execution-environment end notices, and the background-process settlement explicitly declares `runtime_ended` and `wake=false`.

## When

1. An idle agent first receives a subagent result carrying the wake flag, then receives the user's manual-compaction message and an ordinary message. Observe the judgement when there is no run outcome yet, after normal completion, after failure and after interruption respectively.
2. In another run `WaitMailbox` is called. A waitable cross-agent delivery is already in flight. First a progress message without the wake flag is written, queued after all the execution-environment end notices; then the same message carrying the wake flag is written before the wait starts and after suspension respectively, again queued last.
3. When the arrival hint after suspension is lost, patrol observes again. This step has another pending block, released only afterwards. A foreground command looking at the same inbox meets this order too.

## Then

- The idle judgement takes only the identity and title of the first message that meets the conditions; the body, configuration and the rest are fetched when the run intakes. When there is no run outcome yet or the run completed normally, the earliest subagent result can wake. After a failure or interruption, the earliest user message is the manual compaction, and its identity and title serve as the run's origin.
- With only execution-environment end notices, the inbox wait stays pending, and the progress message without the wake flag leaves it pending too: the wake flag decides this exactly as it decides waking an idle agent (D-07). The same message carrying the wake flag ends the wait, even when it is queued last: one that already exists ends the wait on the spot, and one arriving after suspension is still discovered by the observer or patrol. The foreground command's yielding uses the same condition.
- The wait result only reports that the inbox has content. Only after all remaining blocks are released does the original step resume; each unread message keeps its identity and arrival order, left for the ordinary run to intake.
