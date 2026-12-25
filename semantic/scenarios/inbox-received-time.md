---
id: inbox-received-time
title: The first-arrival time of a user message stays stable across the unread and read views
proves: [IB-02, IB-03, IB-04, IB-07, IB-10, M-10, V-03, SV-07]
edge: [地基：延迟读入的用户消息在重试、归档和恢复后展示发送时间]
---

English | [中文](inbox-received-time.zh.md)

## Given

SQLite and PostgreSQL each use an isolated test database; the agent already has unread user messages, and any amount of time may pass between arrival and consumption. The old unread-message fixture is used only for storage that still uses a separate arrival-time table. Messages in historical journal payloads may have a valid timestamp, or 0 or none.

## When

1. Send a message, retry and reopen the store, then intake late, observing the unread DTO, the journal message, the timeline and the model context.
2. Retry after the arrival transaction is interrupted; send messages with the same key concurrently; after intake, resend the same-numbered request again with the same body and with a different body.
3. Withdraw, take out in batches and archive messages, checking that the time records are cleaned up; cancel archiving, check the original time, then rebuild the views.
4. Read old unread messages with no time record, and historical messages with a valid, a 0 and a missing timestamp.

## Then

- received_at is the epoch seconds of the first successful arrival in the database; retrying, reopening, late consumption, archive restore and view rebuild all leave it unchanged, and the user message's timestamp equals it.
- Arrival and the time record are in the same transaction: a failure leaves no half record, and concurrent same-key sends leave only one; a retry while queued returns the original receipt (regardless of whether the body matches) and produces no second record; resending the same number after intake or withdrawal is a new input, and does not rewrite the original fact or its first-arrival time.
- Withdrawal, take-out, consumption and archiving leave no orphaned time record when deleting the hot-table message; restore restores only the original time already recorded.
- Old unread messages have no received_at, and their timestamp is 0 after consumption; a valid historical timestamp is kept as-is, and 0 or missing stays unknown, inferred from neither arrival, consumption time nor the current clock.

## Glossary

- **First-arrival time**: the server-side time recorded in the transaction in which the database accepts the message; it does not represent the client device's clock.
