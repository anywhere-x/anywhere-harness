---
id: compaction-environment-baseline
title: The compaction summary carries the environment baseline - after the reminder is folded away, memory is carried by the summary
proves: [CP-17]
edge: []
---

# The compaction summary carries the environment baseline - after the reminder is folded away, memory is carried by the summary

English | [中文](compaction-environment-baseline.zh.md)

## Given

The session has run for a long time and the context has crossed the threshold, triggering compaction (CP-02). The model context holds the environment reminder (model, permission description, current device and working directory, all available devices, CF-19).

## When

1. Compaction begins at a step boundary: the summary prompt fixedly requires that the environment baseline known at the end of the folded segment — which model is in use, what the permissions are, on which device and in which working directory it currently is, and which devices are available — be written into the "Current Environment" section of the summary body.
2. The summary completes: the original text before the cut point (including the environment reminder row of the time) is folded away, and the model context becomes system prompt + summary + original text kept from the cut point + this compaction-point reminder.
3. The next step's model call: the model reads the environment baseline from the summary, and behaves as before the fold (knowing which device it is on and which tools it can use).
4. The environment really changes (the product switches the device definition): the environment reminder at the next step boundary injects the difference by snapshot comparison, not relying on the old baseline in the summary.

## Then

- The summary body contains the four elements of the environment baseline: model, permissions, current device and working directory, and the list of available devices (CP-17).
- After the fold the model does not "lose memory" because the environment reminder was compacted away — environmental memory is carried by the summary (CP-17).
- An environment change still goes through the snapshot-difference injection at the step boundary, and the summary baseline does not block it (CF-19, CP-17).
