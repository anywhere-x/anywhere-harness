---
id: rebuilt-views-resume-normal-reads
title: After rebuilding from effective history, reads continue from the views
proves: [V-26, V-03]
edge: [地基：从有效历史重建后继续会话]
---

# After rebuilding from effective history, reads continue from the views

English | [中文](rebuilt-views-resume-normal-reads.zh.md)

## Given

The session already has completed and interrupted Runs, subagent results and background-process records. The rewind and fork positions have already been made public by the engine, and there is another independent copy that can be archived and restored.

## When

1. Rewind, fork and archive restore are executed separately. The history, agent state and associated records retained by each operation are read.
2. As a control, the views obtained by committing the same effective history in order. Reconnect with an old cursor, then read the new first screen and history pages.
3. Keep sending new messages, run tools, and read this turn's results and the background-process state.

## Then

- History handling may read the journal and rebuild the views by operation scope; the cards, results and identities kept within the scope match the incremental projection of the same effective history.
- The read surface after a rewind delivers only effective records; fork and restore obey the existing identity and cursor rules. The replay phase only computes projections, and external actions that have already happened keep their actual results.
- After restoration, ordinary sends, history paging and observation catch-up keep reading from the committed state, and the journal read count is zero.

## Glossary

| Term | Meaning |
|---|---|
| Effective history | The scope of facts that still belong to the target session under the rewind, fork and archive rules |
| Rebuild | Restoring the views by replaying the projections over the effective history |
