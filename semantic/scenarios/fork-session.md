---
id: fork-session
title: Forking a session - copy the prefix, append a marker, do not copy subagents
proves: [F-01, F-02, F-03, F-04, F-06, F-07]
edge: [地基：分叉目标为 0, 地基：单独分叉某个子代理, 地基：在新会话里续发前缀里派过的子代理]
---

# Forking a session - copy the prefix, append a marker, do not copy subagents

English | [中文](fork-session.zh.md)

## Given

In the source session `s-src`, the main agent `m` has two runs, with run boundaries at rows 4 and 8; the session also has a dispatched subagent `c-1`.

## When

1. The product requests a fork: source session, N = 4, new main agent id `m2`.
2. The engine copies rows 1…4 of `m`'s journal as a whole into the new session `m2`'s journal (sequence numbers as before), then appends one row `session.forked` (recording the source session and N).
3. The product tries a follow-up send to `c-1` in the new session: rejected as "agent does not exist".
4. Another dispatch declares inherited background: the main agent's visible context is captured at the moment of dispatch and written as the `messages` field of `session.created`.

## Then

- After the copy the two sessions have nothing to do with each other: new rows appended to the source session do not affect the new session (F-01).
- N must be the run-ending row number of a positive integer; 0 and other non-ending rows are rejected, leaving no new session or partial journal. Rewind may still use 0 to drop the first turn (F-02).
- Subagents are not copied and not affected either: they still belong to the source session (F-07).
- Only the main agent can be forked; a request to fork a subagent is always rejected (F-06).
- The injected background drops the system prompt, tool calls without results and orphaned tool results, with one system reminder at the end; there is ever only one row (F-03, F-04).

## Glossary

- **Fork**: copying the main agent's complete journal before a run boundary into a new session, then appending the source marker.
