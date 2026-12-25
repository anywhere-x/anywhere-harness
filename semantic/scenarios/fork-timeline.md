---
id: fork-timeline
title: Forking from the end of an answer: the current answer is kept, the source divider is shown, and running resources are not taken over
proves: [F-01, F-02, F-07, F-08, V-21, BP-04]
edge: [地基：从第一轮回答底部分叉, 地基：分叉标记显示在复制历史末尾, 地基：分叉时来源会话有后台进程在跑]
---


# Forking from the end of an answer: the current answer is kept, the source divider is shown, and running resources are not taken over

English | [中文](fork-timeline.zh.md)

## Given

The main agent of the source session already has two complete answers, and there is no other run before the first answer. The source session also owns a subagent and a background process; they may keep running.

## When

1. The product reads the first run card and creates a new session using the `fork_to_seq` the engine declares.
2. The new session copies the journal completely up to the end of the first run, then appends one `session.forked`, recording the source session and the row number actually copied through.
3. The product opens the new session and reads the history and the model context; the user clicks the fork divider at the end of the copied history.
4. The user continues the conversation in the new session; the source session's subagent and background process hand back their results when they finish.

## Then

- The first round's input, model answer, tool process and run end are all in the new session, and the second round is not copied. The fork target is the end row number of the first run, not row 0, which would remove the first round (F-01, F-02, V-21).
- `fork_to_seq` of an unfinished run and a subagent's run card is `null`, and the product shows no fork entry (F-02, V-21).
- The new session's fork divider sits after the copied history, with the source session and the row number actually copied through as payload; clicking it opens the source session and positions at the end of the first run, even when that position needs earlier history to be read (F-08).
- The model context of the copied history is kept entry by entry, with a trusted fork reminder appended at the end: from this boundary on it is a new session, the original agents are for reference only and cannot be followed up or reused; committed content in the history is not rewritten by the fork (F-01, F-08).
- The new session has none of the source session's subagents and background processes, rebuilds none of them and takes over none of them; their results go back only to the source session, and the new session's later conversation and the source session do not affect each other (F-01, F-07, F-08, BP-04).

## Glossary

- **Fork divider**: the `session.forked` timeline entry at the end of the copied history; clicking it returns to the copy boundary in the source session.
- **Fork target**: the `fork_to_seq` the run card declares, keeping the last row of the current round's complete answer.
