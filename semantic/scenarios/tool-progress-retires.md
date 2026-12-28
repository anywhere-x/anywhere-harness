---
id: tool-progress-retires
title: A tool that can measure progress publishes a percentage while it runs, and the progress retires with the entry
proves: [SV-13]
edge: [服务接口：工具能报出进度（如分块复制的 CopyFile、触发同步的 Skill）, 服务接口：工具执行结束、失败或被停止, 服务接口：工具报出的百分比越界或倒退, 服务接口：产品收到不认识 `percent` 的旧工具卡数据]
---

English | [中文](tool-progress-retires.zh.md)

## Given

An agent is executing and a foreground tool can measure its own progress. The product has subscribed to this agent's event stream and is showing the tool card.

## When

1. The tool starts executing and reports the shares 0, 37, 37, 100 and 100 in turn; one report tries to move the share back to 36.
2. The tool finishes and its result is committed to the journal.
3. In another run the tool is stopped while executing.
4. An old product that does not know this entry receives the same data.

## Then

- When the tool first reports, a `tool_progress` entry for this call appears in the live document; the share advancing from 0 to 37 is one revision and one event, and from 37 to 100 another. A repeated 37, a repeated 100 and a backward 36 each change nothing: no revision, no event (SV-13).
- When the tool call ends or is stopped, the engine removes this call's `tool_progress` entry; the tool card is replaced by the committed result and shows no progress, and neither the journal nor the historical tool card keeps a progress (SV-13).
- A patch reaches only a progress entry's own `percent` and `label`: sending another kind's fields to a `tool_progress` entry, sending `percent` to another kind of entry, or patching an entry that is not there is refused and leaves the document unchanged (SV-13).
- When a model retry clears the previous attempt's model output of this step, a running tool's progress entry is not swept away with it (SV-13).
- A product that does not know the entry stores it in the live document as usual, draws no progress and raises no error (SV-13).

## Glossary

- progress entry: the `tool_progress` entry of the live document, carrying only a whole `percent` from 0 to 100 that the tool itself decides how to compute; follows SV-13
