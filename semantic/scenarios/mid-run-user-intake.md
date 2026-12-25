---
id: mid-run-user-intake
title: A user message intaken mid-run carries an explicit intake-moment declaration
proves: [M-11]
edge: [地基：执行开始后用户消息在步边界被读入, 地基：归档后恢复会话]
---

# A user message intaken mid-run carries an explicit intake-moment declaration

English | [中文](mid-run-user-intake.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. The main agent `m`'s session has already begun a run, the model's first call is still open, and the tool manifest contains `WaitMailbox`.

## When

1. The message that starts the run (the task itself) is intaken in the same commit as `run.started`.
2. While the model's first call is in progress, the user submits a second message to the same session. With Bash running, the command yields and moves to the background; when idle, the waiting run is woken by the inbox completing; in both cases this message is intaken at the next step boundary.
3. Observe the `input` of the next model request: the user message intaken mid-run renders as `<user received_at="…" mid_run="true">`, while the one intaken at run start has only `received_at`.
4. Compare the message list embedded in the `input.received` journal body with the context view rows: both carry `mid_run: true`, consistent with the wire.
5. Archive the session and then restore it; the rebuilt context and the model wire keep the same marker.
6. Control: a subagent result intaken at the same step boundary still renders as `<system-reminder kind="subagent_result" …>`, without `mid_run`.

## Then

- The moment declaration is stamped by the intaking party in the intake transaction, before the `input.received` body is encoded; journal, view and wire come from the same source, and it is not something any consumer infers from position (M-11).
- A user message intaken in the run-start batch does not carry the field; an old record without the field is treated as false.
- A machine delivery does not get `mid_run`: they already have their own `kind` (M-07), and a subagent result arriving mid-run is normal flow.

## Glossary

- **Intake-moment declaration**: the `mid_run` boolean field on a user message, declaring that it was intaken by a step boundary after the run started, not by the intake at run start.
