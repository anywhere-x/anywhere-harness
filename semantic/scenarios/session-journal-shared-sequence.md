---
id: session-journal-shared-sequence
title: The main agent and a subagent share the session journal sequence when they interleave commits
proves: [AG-03, J-03, C-02]
edge: [地基：同一会话里主代理和子代理交错提交]
---

# The main agent and a subagent share the session journal sequence when they interleave commits

English | [中文](session-journal-shared-sequence.zh.md)

## Given

A new session receives a message, the main agent starts a run and dispatches a subagent.

## When

1. The subagent receives the dispatch and starts running, and the main agent afterwards completes its own run.
2. The subagent commits its own next step. Before the commit receipt arrives the connection breaks, and the caller re-commits with the original batch content and the original principal position.

## Then

- The subagent's start sequence is later than the parent's dispatch, and the parent's end sequence is later than the subagent's start. The whole session journal is contiguous from 1 in commit order, and each sequence number appears only once.
- The parent's predecessor position at the end is still its dispatch position. The predecessor position of the subagent's next commit is still the end of its start batch. An exact re-commit returns the predecessor position, the first and last sequence numbers and the version of the original subagent batch, and the journal row count stays unchanged.

## Glossary

| Term | Meaning |
|---|---|
| Predecessor position | The journal sequence number this principal last committed before this batch of facts |
