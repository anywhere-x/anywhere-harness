---
id: withdraw-pending-session-input
title: Withdrawing a designated pending session input
proves: [IB-07, IB-08, SK-04, SK-09]
edge: [服务接口：延迟撤回期间出现同号新输入]
---

English | [中文](withdraw-pending-session-input.zh.md)

## Given

The product creates a session with a custom main agent id and submits an input not yet read in. Another product holds its own valid authorisation.

## When

1. The other product attempts to withdraw that input. The owning product sends another withdrawal request carrying an extra `agent_id`.
2. The owning product reads the timeline and subscribes to updates, withdraws by session and original input id, then reads the timeline again. It then repeats the same withdrawal request.
3. The owning product submits a new input using the same id, retrying the withdrawal with the first input's arrival number. It then withdraws the new input carrying the new arrival number.
4. The owning product submits that id again, and after the engine reads it in, withdraws by that id.

## Then

- The other product gets `SESSION_NOT_FOUND`. The one with the extra field gets `INVALID_ARGUMENT`. Both rejections keep the input, the observation version and the journal.
- The owning product receives `withdrawn` carrying the original input id. The subscription update and the re-read both show the input having left the inbox, carrying the same advanced cursor. The withdrawal advances the observation version only once, and the history entries and the journal are unchanged.
- A repeated withdrawal, a mismatched arrival number and a withdrawal after read-in all get `INPUT_NOT_FOUND`. Every rejection keeps the inbox, observation version and journal of that moment.
- When the new arrival number matches, the withdrawal succeeds and removes only the new input.

## Glossary

| Term | Meaning |
|---|---|
| Pending input | Product input durably placed in the inbox and not yet read in |
| Observation version | The persistent version by which a reader tells old session snapshots from new |
