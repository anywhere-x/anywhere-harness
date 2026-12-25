---
id: subagent-run-result-boundaries
title: Each real subagent run hands back only this run's result, and a failure hands back atomically too
proves: [SA-04, T-10, T-13, C-08, SV-10, V-26]
edge: [地基：子代理续发后失败或在装配、启动钩子、执行外层失败]
---


# Each real subagent run hands back only this run's result, and a failure hands back atomically too

English | [中文](subagent-run-result-boundaries.zh.md)

## Given

The main agent has already dispatched a subagent. The subagent can receive follow-up tasks, already has old answers in its history and inherited background, and may also have been compacted into a summary.

## When

1. Let the subagent complete normally first, then send a follow-up with a new task and fail in the model call; another path leaves only the explanation given when calling a tool, with no final answer.
2. Manufacture failures in assembly, the start hook and the run's outer layer respectively, and resume a run that has already started.
3. Interrupt the commit while recording the result delivery, retry the same wind-down, then drive the delivery repeatedly; also test exceptions after the end and the main agent's own failure.
4. Also let the subagent hand back an answer of more than 400 characters. Send one more follow-up, where in the same run a non-empty eligible answer is produced first, execution continues after the end is vetoed by a Hook, and it finally closes with an empty eligible answer. After each closing, check the reply the main agent receives and the directory preview.

## Then

- The body comes only from the last model answer of the current run that completed with no tool call; when there is no such answer it is the empty string, and history, inherited background, summaries and tool explanations MUST NOT pass themselves off as this run's result. A legitimate current answer keeps the original text (SA-04).
- Every subagent run that has started leaves one outcome and one result delivered to the real parent agent, the title following this round's task and the failure explicitly visible; an empty intake with no actual execution fabricates no end (SA-04, T-10).
- Open calls and the step close first, and the end row and the result delivery take effect in the same transaction; after a failure rolls back neither is written, and retry and resume produce one outcome and one result at most (T-13, C-08, SA-04).
- The main agent's inbox receives the subagent result carrying the wake flag only once, and the delivery identity is determined by the real subagent end position; the main agent's own failure generates no subagent result (SA-04, C-08).
- The reply keeps the complete result, and the directory's success preview takes the first 400 characters of the same result. An empty eligible answer supersedes the earlier candidate. The directory preview of a failure or interruption is empty, and the termination reason is still visible.
- The number of journal reads is zero for an ordinary closing, reading the directory and resubmitting under the original number.

## Glossary

- **This run's result**: the final model answer within the specified run id, excluding old tasks' answers or explanations given before tool execution.
