---
id: lease-renew-stop
title: Five ways to lose the execution right while advancing - a long call, a database disconnect, a user stop, a bus disconnect, a lost hint
proves: [L-02, L-03, L-04, L-06, L-09]
edge: [运行设施：推进者卡在一次很长的模型调用里, 运行设施：推进者与数据库断开, 运行设施：用户停止（正常情况）, 运行设施：停止时原推进者与总线断开, 运行设施：用户停止时推进者正在跑, 运行设施：停止提示丢了]
---

# Five ways to lose the execution right while advancing - a long call, a database disconnect, a user stop, a bus disconnect, a lost hint

English | [中文](lease-renew-stop.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. Node A advances
the main agent `m`, and the user may press stop at any moment.

## When

1. The advancer is stuck in one very long model call: background renewal goes on
   as usual, and the execution right is not lost (L-02) — renewal occupies no
   advancing thread.
2. The advancer is disconnected from the database: the lease cannot be renewed,
   and it stops by itself 10 seconds before expiry; the commit after recovery
   is refused (L-03, L-04).
3. User stop (the normal case): the stop node reclaims the lease and writes the
   wind-down itself, and the user sees the stop at once; the stop hint arrives
   in milliseconds, and the original advancer stops at once (L-06, L-09).
4. The original advancer is disconnected from the bus when the stop comes: the
   hint cannot be delivered. When the bus is reconnected the lease is verified,
   and it stops at once; if the connection never returns, the next renewal finds
   the credential changed, in at most about 10 seconds (L-10, L-03).
5. The advancer is running when the user stops: the stop node reclaims
   forcibly, and the original advancer's later commits are refused (L-06).
6. The stop hint is lost: the original advancer finds the credential changed at
   renewal or at commit, and stops advancing (MB-07, L-03, L-04).

## Then

- Whether or not the hint got through, the convergence guarantee comes from the
  lease itself: once the credential has changed, no row can be written
  (L-04, L-09).
- The hint is only an accelerator: stopping in milliseconds (L-06); the upper
  bound of the fallback for a lost hint is decided by the renewal period.
- A long call and renewal do not block each other (L-02).

## Glossary

- **Stop hint**: the "stop at once" signal broadcast by the node that reclaimed
  the lease to the original advancer; it can be lost, and when it is, the lease
  is the fallback.
