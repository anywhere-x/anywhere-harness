---
id: long-session-reads-committed-views
title: A long session reads the committed views while it keeps running
proves: [V-26, R-06, C-01, C-02]
edge: [地基：长会话继续执行并观察最近变化]
---

# A long session reads the committed views while it keeps running

English | [中文](long-session-reads-committed-views.zh.md)

## Given

Rehearsed through the normal entries on SQLite, PostgreSQL and MySQL separately. The same session has accumulated a large amount of history, including several hundred completed subagent and background-process records. The main agent is still advancing, and another node can commit an answer. As a control, the same current state and request are exercised on a session with a shorter history.

## When

1. The user opens the first screen, pages one page of history and expands one Run. The engine keeps executing tools and handles the answer committed by another node.
2. The user keeps the main agent's activity and the background-process directory open. A subagent completes and hands its result back to the main agent. Then a background process ends and, a little later, starts again with the same id. The user views the earlier subagent and process records separately and opens the log of the old launch. In one of these a commit hint is lost, and reading continues after the connection reconnects.
3. Unrelated history is added, and the operations are repeated with the same window and the same number of changes. The product's existing behaviour is compared as a control, recording database reads and writes, event payloads and the time from operation to visibility in the UI. A committed receipt is made to be lost and is re-committed by the original id. Then a batch of view updates is made to fail before commit, and the previously confirmed content is observed.
4. One journal page of the dedicated Debug entry is recorded with the same database observation method.

## Then

- Ordinary execution, result replies, the process list, history pages and catch-up all successfully obtain the facts they need, and the journal read count of the whole ordinary call chain is zero.
- The long-history and short-history controls use the same read range. The work of an ordinary read is determined by the request window and the actual changes. When a subagent closes, the main agent's activity update delivers only that subagent's directory changes. When a background process closes, the process directory delivers only this launch's changes. Earlier records are read in batches.
- List fields, closure state, detail access and disconnected-recovery results match the product's existing behaviour. The directory payload of a single closure grows with the number of changed items. The control records include the write cost of maintaining the views.
- After reconnecting, the committed result and the process closure are displayed. The log of the old launch is still located by the original launch identity, and a late closure does not change the new launch. Re-committing by the original id only confirms the original result. The drafts of the failed batch did not enter the committed snapshot, and the watermark still corresponds to the last complete state.
- The dedicated Debug entry returns a journal page within its authorisation, and the observation can record this read.

## Glossary

| Term | Meaning |
|---|---|
| Committed view | State or entries updated by the same batch of facts, queried by ordinary operations |
| Catch-up | Continuing from the confirmed position over the committed changes that were missed |
