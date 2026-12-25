---
id: session-history-lazy-runs
title: The first screen reads the most recent complete runs; earlier runs expand on demand
proves: [V-16, SV-02]
edge: []
---

# The first screen reads the most recent complete runs; earlier runs expand on demand

English | [中文](session-history-lazy-runs.zh.md)

## Given

A long session has several finished runs. The most recent two have a complete tool course and an empty course respectively. An earlier run has tool records after its answer as well.

## When

1. The product requests the first screen, asking for the most recent two runs to carry their complete course directly.
2. The user pages forward, then expands an earlier run. Click quickly and repeatedly, and collapse and expand again after the details are already displayed.
3. The user rewinds the session while another old detail is still in flight.

## Then

- The first screen pages by run, the most recent two being explicitly marked complete, including the run with an empty course. Earlier finished runs show the run card and the waking input. When the actual tail entry is a body, that answer is displayed.
- The history-page summary of the same run is on the same page. An earlier run shows its real course when expanded, and concurrent clicks send only one detail request. Expanding again at the same version reuses the details.
- After the rewind the page applies only details within the current history generation. During paging and expansion, the live subscription still uses its own observation position.

## Glossary

| Term | Meaning |
|---|---|
| Complete run | The run card together with all its committed course having been read |
| Run summary | The run card, waking input and qualifying tail body of a finished run, for collapsed display |
