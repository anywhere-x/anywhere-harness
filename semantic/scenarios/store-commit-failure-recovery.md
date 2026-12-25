---
id: store-commit-failure-recovery
title: After a commit hits a read-lock failure, the storage connection can still be recovered and used
proves: [N-08, N-13, C-01, C-02]
edge: [运行设施：事务最终提交失败]
---

# After a commit hits a read-lock failure, the storage connection can still be recovered and used

English | [中文](store-commit-failure-recovery.zh.md)

## Given

In an isolated database a reader keeps an established read snapshot open, and a writer is about to commit a batch of new facts. The test brings about the commit failure with the database's native lock, injecting no forged success result.

## When

1. The writer performs a batch of writes and, at commit, meets the lock held by the reader; the database refuses this commit.
2. The caller observes the failure; the reader then releases the lock. Another time the database refuses the transaction at savepoint release, or refuses the rollback after the transaction body fails, or has already rolled back the whole transaction itself.
3. Use the original writer connection to initiate a new execution-right operation, and read the earlier facts from an independent connection; a connection that cannot be safely rolled back MUST be discarded. After the outer layer catches the failure of an inner automatic rollback, try writing again.

## Then

- A failed commit leaves no active write transaction behind; the logical transaction level agrees with the real database state. When the rollback fails or the database has already rolled back, the transaction body's original exception is kept; once an inner automatic rollback has invalidated the outer layer, the outer layer's subsequent writes MUST be refused as well, and MUST NOT enter autocommit.
- The writes of this batch all take effect or none does; facts that were not successfully committed cannot be committed by accident through some later unrelated operation.
- Once the read lock is released, the original connection can keep working by the port contract, without continually reporting nested-transaction errors.
- A failed batch sends no journal, state, document or delivery notification; when the contention is released and the retry succeeds, exactly one fact and the corresponding notification are produced.
- The retry targets only the transient contention a component has explicitly classified, and does not cover up a failed transaction that was not cleaned up.

## Glossary

- Read snapshot: the consistent database content a reader sees within one transaction.
- Active write transaction: a batch of writes that has begun but has been neither committed nor rolled back.
