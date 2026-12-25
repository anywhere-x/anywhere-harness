---
id: process-outcome-abandon-identity
title: Abandonment and closing of a background process are serialised, and an old start's result does not settle a new start
proves: [BP-03, BP-05, BP-08, BP-11]
---

English | [中文](process-outcome-abandon-identity.zh.md)

## Given

The background process has an explicit start-call identity; the waiter may be late, and the device process id may also be reused by another start.

## When

1. Let abandonment and closing each take the session lock first in turn, then execute the other.
2. Inject a failure at closing's deletion, then retry; deliver the same start's result twice.
3. Register a new start for the same device process id, let the old result and a late cancellation arrive, then hand back the new result.

## Then

- When abandonment completes first there is no notification and no wake; when closing completes first it notifies only once, and if the notification and the deletion fail they roll back together.
- The start call id MUST be the same as the current registration; an old result does not delete the new registration, and the normal results of the two starts have independent stable notification identities.
- A new start can have its own waiter; an old waiter's exit or a late cancellation clears no new waiter, and the new result still closes out normally and wakes once.
- Abandonment stops only the observation, sending no terminate-process request to the device.

## Glossary

- **Start-call identity**: the tool call id of the actual start or move-to-background that the registration row records.
