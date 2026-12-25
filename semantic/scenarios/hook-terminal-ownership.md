---
id: hook-terminal-ownership
title: A run's final outcome voids its unread hooks with it, and a late reply cannot pollute the new run
proves: [HK-10, HK-14, C-05, S-05]
edge: [工具与权限：不可否决的结束发生]
---

English | [中文](hook-terminal-ownership.zh.md)

## Given

The same agent has one run, and the ending hook has already written a request to continue that has not yet been read. Each hook injection has its owning run explicitly declared by the producer; the source key is used only to recognise duplicates.

## When

1. Let the run complete normally, fail, reach a hard limit, be wound down by an advancer exception, be stopped by the user or be stopped by the parent agent, respectively.
2. Make the deletion of unread hooks fail when the final outcome commits, then retry; the run also has an accepted step start that has not landed.
3. While the old hook request is still in flight, stop the old run, start a new run, then let the old request return; use respectively an already-changed execution right and a credential that is still the same.
4. The run-start hook returns an injection draft first, and then a failed run-start commit, a lost execution right or a cancelled call is simulated; separately let the initiating message be withdrawn before the commit.
5. Intake an injection that declares its owning run; deliver the same content again, and content whose owning run has been changed.

## Then

- Every final outcome commits in the same transaction as the deletion of this run's unread hooks; user messages and the new run's injections are kept, and a user message is unaffected even when its source key looks like a hook's.
- When the deletion fails, the final outcome and the step start roll back together and the unread rows remain; the retry yields exactly one pair of step start and step end and one final outcome, and the original run's injections are cleared.
- After the old hook returns it is refused because the execution right or the run identity has lapsed, and MUST NOT be written back after the cleanup; the next user question does not read the old request to continue.
- The run-start injection is in the same transaction as the run start and the intake: failure, withdrawal, loss of the execution right and cancellation all leave no orphan injection; the model is not called.
- The hook's owning run is kept as is with the intake fact; the same identity with the same content is idempotent, and a changed owning run is a content conflict.

## Glossary

- **Injection draft**: the write declaration a hook returns, which has not yet produced a persistent fact.
- **Final outcome**: the ending fact written after a run completes, fails or is stopped.
