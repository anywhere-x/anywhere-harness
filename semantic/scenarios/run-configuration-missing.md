---
id: run-configuration-missing
title: A machine delivery wakes a Run before any configuration was declared
proves: [D-07, R-05, R-12]
edge: [地基：装配失败（没有开着的步）]
---

# A machine delivery wakes a Run before any configuration was declared

English | [中文](run-configuration-missing.zh.md)

## Given

The agent is idle and has never received a product input, so it has no effective configuration. No earlier Run of this agent ended abnormally.

## When

1. A machine delivery carrying the wake flag (a subagent result or a background-process notice) arrives in the inbox.
2. The agent wakes and the Run starts as any Run does: `run.started` is written with the delivery as its trigger and the delivery is intaken; the agent is running and holds the execution right.
3. At the first step boundary, before the model is asked, the Run finds that no effective configuration exists and ends as a business failure.
4. A later patrol or wake decision looks at the agent again.

## Then

- The journal holds `run.started` followed by `run.ended` with `outcome=failed`, and no `model.call` row between them (D-07, R-05).
- The failed ending carries the run-ended reminder and its `stop_reason.kind` is `failed`, naming the missing configuration as the failure reason (R-05, R-12).
- The agent is back to idle, its execution right is released, and a later claim finds no Run to replay (R-05).
- This is a Run that failed, not a damaged projection: a configuration position ahead of the journal is still refused as inconsistent (R-05).
