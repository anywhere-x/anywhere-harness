---
id: store-port-swap-mysql
title: The third storage-port implementation - MySQL 8 runs the same contract set without changing engine code
proves: [N-07, N-08, N-09]
edge: [运行设施：服务端部署把 SQLite 换成 MySQL（8.0+）]
---

# The third storage-port implementation - MySQL 8 runs the same contract set without changing engine code

English | [中文](store-port-swap-mysql.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. For the assembly registration see `packages/engine/crates/engine-server/src/assembly.rs` (the store branch) and
`packages/engine/crates/engine-server/src/config/deployment.rs` (`StoreSettings`).

## When

1. The server-side deployment swaps SQLite for MySQL (8.0+, InnoDB, utf8mb4):
   what is swapped is the port implementation (`packages/engine/crates/engine-store/src/providers/mysql/`,
   split by table family), and not one line of engine code changes (N-07).
2. MySQL's session-level GET_LOCK is used for taking sequence numbers and for
   session serialisation. A business connection that may hold locks executes
   `RELEASE_ALL_LOCKS()` before being returned to the pool; during cleanup it
   is still bound by the original borrowing deadline, and other idle
   connections can keep being borrowed. An internal borrowing that has never
   performed a named-lock operation is returned directly.
3. Two nodes contend for the same agent's lease at the same time: the
   conditional update guarantees that exactly one succeeds (N-08) — a
   fast-clock node cannot take away a slow-clock node's unexpired lease, and
   database time is the sole referee (N-04).

## Then

- The same contract test suite is all green with 162 cases on the third
  implementation, and its behaviour corresponds one-to-one with the first two
  implementations (N-09).
- Contending for a lease has no tie (N-08); the contract regression of PG and
  SQLite does not go red because a shared module changed.

## Glossary

- **Port implementation**: a database backend that satisfies the port traits in
  `packages/engine/crates/engine-store/src/store/`; the engine depends only on the port.
- **GET_LOCK**: MySQL's session-level named lock; PG's advisory lock is
  transaction-level, and the semantic difference is smoothed over uniformly by
  the pool's return path.
- **Contract suite**: the `database-contract-tests` of `anywhere-engine-store`
  (`packages/engine/crates/engine-store/tests/`), the same set of cases run by all three implementations.
