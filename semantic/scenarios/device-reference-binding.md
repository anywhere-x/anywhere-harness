---
id: device-reference-binding
title: A different device reference does not require copying a skill, and an unchanged reference cannot reuse a replaced target either
proves: [DV-35, SW-03]
---

English | [中文](device-reference-binding.zh.md)

## Given

The skill declares a source device and an absolute directory. The target uses another reference, connects to the
same HTTP address as the source, uses the same effective device token, and has a different data root.

## When

1. Select the target to load the skill, and look at the operation that needs approval.
2. Keep both references unchanged, point the target at another HTTP address, and load again.

## Then

- The first approval involves only the original directory and body, creates no copy, and does not change the
  decision because the same token is resealed.
- The second approval fixes the source and the target separately, and determines the copy location by the target's
  data root; it cannot reuse the original device's directory facts.
