---
id: timeline-terminal-actual-tail
title: The actual tail entry of a terminal run on the timeline
proves: [SV-02]
edge: [服务接口：已结束执行的正文后还有思考、工具或后续输入]
---

English | [中文](timeline-terminal-actual-tail.zh.md)

## Given

An ended run contains the user message or inbox message that explicitly woke it, the model output a body, and afterwards there may still be thinking, tools or non-waking input.
The order of timeline entries is decided by `(seq, idx)` coordinates, and several entries of the same row are distinguished by `idx`.

## When

1. The product reads an ordinary history page, encountering respectively runs with thinking, tools, non-waking user input and non-waking inbox messages after the body.
2. The product reads a run whose actual tail entry is the body, and a run with no process entries.
3. For these runs read the run details and the pre-expanded history page respectively; then read a run not yet ended.
4. When the read-out entry list order differs from the coordinate order, still judge the actual tail entry by the largest coordinate among all process entries, including the case of the same `seq` with different `idx`.

## Then

- The ordinary history summary independently keeps the user input card or inbox message card matching the run card's `trigger.request_id`.
- First take the largest `(seq, idx)` among all process entries, and return it as the body only when that entry itself is `model.call.content`; when the tail entry is thinking, a tool or a later input, the earlier body is not returned.
- When the actual tail entry is the body that body is still returned; when there are no process entries an empty entry list is returned.
- Run details, pre-expanded history pages and unfinished runs still return all process entries, and the response field shape stays unchanged.

## Glossary

- **actual tail entry**: the entry with the largest `(seq, idx)` among this run's complete process entries, not including the run card itself.
- **pre-expanded history page**: a history page that directly carries complete run processes, requested through `expand_recent`.
