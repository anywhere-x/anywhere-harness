---
id: lease-takeover
title: Four moments the execution right changes hands - a crash waiting for expiry, an expired lease committed before anyone takes it, waking after a pause, a patrol collision
proves: [L-01, L-04, L-09, P-02, P-01]
edge: [运行设施：推进者崩溃, 运行设施：租约刚过期、还没人抢，旧推进者来提交, 运行设施：旧推进者被暂停后醒来, 运行设施：两个节点同时巡检到同一个代理]
---

# Four moments the execution right changes hands - a crash waiting for expiry, an expired lease committed before anyone takes it, waking after a pause, a patrol collision

English | [中文](lease-takeover.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. Node A
advances the main agent `m`, and node B stands by.

## When

1. Advancer A crashes: nobody kills its lease; after 30 seconds it expires,
   patrol finds "needs advancing, no lease", and node B takes over and
   continues (L-01, P-02).
2. The lease has just expired and nobody has taken it yet; the old advancer
   comes to commit with its drafts: refused, and the old advancer gives up
   (L-04) — there is no "grace period" between expiry and being taken; the
   write right is gone the moment it expires.
3. The old advancer is paused (say the whole machine is frozen) and wakes up:
   the renewal is refused or the commit is refused; whichever happens first
   sets the execution-right-invalid flag, no row is written, and it exits
   directly (L-09).
4. Two nodes patrol to the same agent at the same time: only one wins the
   lease, and the other exits (L-01, P-01).

## Then

- For every second before and after expiry, the same agent has at most one
  legitimate writer (L-01).
- The old advancer's three ways out (refused renewal, refused commit, the
  invalid flag) all arrive at the same place: write no row (L-09, L-04).
- Patrol contending for the lease and ordinary contending go through the same
  storage port, and the outcome is decided by the conditional update (P-01).

## Glossary

- **Execution-right-invalid flag**: the exit signal set when the advancer finds
  it no longer has the execution right.
