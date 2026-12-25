---
id: stop-ownership-races
title: A stop winds down only after taking the right, and a late hint harms no new run
proves: [S-05, T-10, MB-02, MB-03, MB-07, L-04, L-06, L-09]
---

English | [中文](stop-ownership-races.zh.md)

## Given

The original advancer holds the execution right, and a stop request or a parent-agent stop delivery is about to take effect; the bus allows a hint to be delayed until the next run.

## When

1. After the stopping party reads the initial state and before it reclaims the execution right, let the original run complete normally; another time, start a new run immediately afterwards.
2. Complete the wind-down through a user stop and through a stop-subagent delivery respectively.
3. Hand the previous stop hint to a new run that still holds a valid right; then use early hints with and without a corresponding persistent stop delivery as controls.
4. Stop the main agent, and check the target of the hints it produces.

## Then

- A run that has completed normally is no longer filled in as interrupted; when the run has changed, the wind-down corresponds only to the new run after the right was taken.
- The stopping party releases its own execution right, and the original compaction declaration and stop wind-down rules still stay consistent.
- An old hint does not cancel the new run; a direct hint MUST act only on a fact that the right has been lost, and an early hint MUST be matchable to a persistent stop delivery and the same run.
- A hint carries identity only and carries no credential; stopping the main agent broadcasts only its own hint and produces no subagent-stop delivery or hint.

## Glossary

- **Early hint**: a hint used to speed up the target's stopping when a persistent stop delivery already exists and the right has not actually been taken yet.
