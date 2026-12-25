---
id: sqlite-startup-fence
title: A local restart reports readiness only after revoking every old lease
proves: [L-11, N-10, N-11, N-12, SK-13]
---

English | [中文](sqlite-startup-fence.zh.md)

## Given

An isolated SQLite `single` node has queryable health and readiness entries. The temporary database holds more than two pages of valid old leases belonging to this node.

## When

1. Terminate the test node forcibly and wait for the process to actually exit.
2. Hold, for now, the SQLite write lock that blocks the revocation, start a new node and read its readiness state.
3. After the write lock is released, wait for the first readiness, and check the lease holders of each page, the old credentials and the expiry state.
4. In an isolated deployment, have the revocation write refused by the database. Observe the process exit, the original leases and a later start on the same deployment directory.

## Then

- The new node's HTTP is already queryable and storage reads work normally, but the readiness check still reports recovery incomplete, and the number of patrol rounds is zero.
- At the first readiness, every old credential has been replaced by a different one, the new revocation credential has already expired, and the holder is the same as the new process's node-lock id.
- When the revocation write fails, the engine drains and reports a fixed error with a non-zero exit code, and the database keeps the old leases protected by the failed transaction. Once the fault is removed, the deployment lock can be obtained and the engine started in the same directory.

## Glossary

- Revocation credential: a value that replaces the old lease credential and expires at once, used to revoke the old execution right.
