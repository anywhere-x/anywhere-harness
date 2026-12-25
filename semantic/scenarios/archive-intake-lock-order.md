---
id: archive-intake-lock-order
title: An old advancer that lost the right intakes while archiving races it, without deadlock or message loss
proves: [AR-03, IB-04, IB-08, L-04, N-08]
---

English | [中文](archive-intake-lock-order.zh.md)

## Given

The old advancer's execution right has expired and it still holds a snapshot of messages awaiting intake; another node simultaneously requests archiving that idle session.

## When

1. The old advancer enters the atomic intake transaction and tries to move messages out of the inbox.
2. Before the messages are committed as journal rows, another connection requests archiving.
3. The old advancer goes on committing, and the database decides whether to accept it on the current execution right; archiving then continues.

## Then

- Intake, withdrawal and archiving all take the same session lock first and lock business rows second, forming no cycle of mutually waiting locks.
- The old advancer is rejected as a whole batch for having lost the right, and the inbox deletion rolls back together with the uncommitted journal rows.
- Archiving can complete, the package still holds the complete unread messages, and there is no intake journal row forged by the old advancer.

## Glossary

- **Atomic intake**: deleting the inbox messages and writing the corresponding journal rows either succeed together or roll back together.
