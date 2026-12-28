---
id: bash-inbox-yield
title: A message arrives in the inbox during a Bash run: it yields by moving to the background and gives the reason
proves: [DV-18, BP-02]
edge: [执行设备环境：`Bash` 执行中收件箱来了可唤醒的消息（任何类别，带唤醒标记）, 执行设备环境：`exec_shell` 声明了 `background_on_budget` 且到预算仍在跑, 执行设备环境：前台运行的命令中途转到后台]
---

# A message arrives in the inbox during a Bash run: it yields by moving to the background and gives the reason

English | [中文](bash-inbox-yield.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. The current device is `dev-1`,
and the tool manifest has `Bash`. Agent `m`'s inbox is empty at first.

## When

1. `Bash` runs a long command (budget 30 seconds); at the second second a message (of any kind, carrying the wake flag:
   user message, subagent result, background-process notification) enters this agent's inbox.
2. The engine keeps probing the inbox during execution (every 0.5 seconds, not a single check before execution), and on finding a waking row
   sets the yield event; the device side then waits at most a further 5 seconds of grace from observing this event — if the command finishes by itself within
   the grace period it hands back as usual (no move to the background), otherwise it closes out as a move to the background.
3. The model sees the output the command has already produced, the reason for moving to the background, the process id and the on-disk log path (if any).
   The body provides no operating instructions for viewing or stopping the process.
4. The `background_process` declaration of `tool.ended` carries `reason: "inbox"`; the registration row
   is written as usual (BP-02).
5. For contrast: when no message ever arrives and the budget expires into a move to the background, `reason` is `"budget"`,
   and the body says "moved to the background because the foreground budget expired, process id …".
6. When the command finished before the message arrived: the output is handed back as usual, with no move to the background and no registration.

## Then

- User messages, subagent messages and results, ordinary background-process notifications and system notifications belonging to the current execution can all trigger a yield.
  A delivery without the wake flag triggers no yield whatever its kind: a background-process notification whose origin is `runtime_ended` and that is marked `wake=false`, or a subagent message marked `wake=false`, is kept until intake at a normal step boundary.
  Hook notifications of other executions cannot make this Bash yield (DV-18, BP-08, HK-14).
- Probing runs through the whole execution: a message arriving 10 seconds into execution triggers just the same, not only a look at the start.
- The body gives the reason and gives no operations: how to do it is the job of the tool description and the system prompt (DV-18).
- The declaration and registration are as before: `reason` is only one more field in the declaration, and the registration path is unchanged (BP-02).

## Glossary

- **Inbox yield**: a new message arrives in the inbox while Bash is executing; the engine shortens the remaining foreground wait
  to 5 seconds and then moves to the background, the command yielding to the new message.
