---
id: rewind-to-seq
title: The run card declares the rewind target to use when dropping this turn
proves: [RW-01, RW-11, RW-12]
edge: [地基：撤掉第一轮, 地基：撤掉中间一轮, 地基：执行还没结束, 地基：子代理的执行已经结束]
---

# The run card declares the rewind target to use when dropping this turn

English | [中文](rewind-to-seq.zh.md)

## Given

The main agent has three runs. The first two have ended, and the third has just begun and not yet ended. There is also a subagent, one of whose runs has already ended. The waking message of every run is a user input.

## When

1. Read the main agent's timeline.
2. Wait for the third run to end, and do a rewind using the rewind target declared on the second run's run card.
3. Then do a rewind using the rewind target declared on the first run's run card.
4. Read the subagent's already-ended run card.

## Then

- The first run's `rewind_to_seq` is the journal beginning (0). After rewinding with it, this turn and everything after it enter the dead zone.
- The second run's `rewind_to_seq` is the nearest run boundary before it. After rewinding with it, the second turn and everything after it enter the dead zone, and the first remains.
- While the third run has not ended, its `rewind_to_seq` is null.
- The subagent's already-ended run card has `rewind_to_seq` null.
- Each turn's user input text is still on that turn's input card; no separate field is set.

## Glossary

- **Rewind target**: the `rewind_to_seq` on a run card.
- **Run card**: the entry on the timeline of category `run`.
- **Input card**: the timeline entry of the user message that woke this run.
