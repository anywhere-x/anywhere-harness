---
id: timeline-history-pages
title: Opening a long conversation reads the history interface first: paging by run, paging and expansion read only old entries
proves: [SV-01, SV-02, SV-03, V-21]
edge: [服务接口：打开一段很长的对话, 服务接口：展开一次已结束的执行, 服务接口：已结束执行的正文后还有思考、工具或后续输入, 服务接口：事件流或历史接口缺 `session_id`]
---

# Opening a long conversation reads the history interface first: paging by run, paging and expansion read only old entries

English | [中文](timeline-history-pages.zh.md)

## Given

The session's main agent is idle, and the history contains several finished runs. One of the runs read in a waking message, and also read in a message received after the answer.

## When

1. The product reads the first screen by run count, pages forward with the returned `before`, then reads the complete course with an earlier run's `run_id`.
2. Contrast an ordinary history page with the complete course after pre-expansion, looking at the waking message, the model body and the input that follows.
3. Contrast the first screen with the main agent id omitted and passed explicitly. Send requests lacking `session_id` to the history and the subscription interface respectively.

## Then

- The first screen declares the observation cursor. Each page is delivered by run, and at the last page `before` is `null`. The details of a single run are identical to the complete course pre-expanded on the first screen (SV-01, SV-02).
- An ordinary history page keeps the run card and the corresponding waking message. When the actual tail entry is a later input, both the previous body and the later input stay in the complete course (V-21, SV-02).
- The two ways of choosing the main agent give the same first screen. Both requests lacking the session id return HTTP 400 and `INVALID_ARGUMENT` (SV-02, SV-03).

## Glossary

- **History interface**: `POST /sessions/timeline/read`, reading committed timeline entries by run.
- **Run card**: the entry on the timeline whose category is `run`: a run's title, waking message, start and end times and outcome (V-21).
- **Actual tail entry**: the entry with the largest `(seq, idx)` among all the course entries of this run, not counting the run card itself.
