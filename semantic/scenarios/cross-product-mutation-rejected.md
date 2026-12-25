---
id: cross-product-mutation-rejected
title: A cross-product session mutation is rejected and lands no fact
proves: [SK-09, SK-10]
---

# A cross-product session mutation is rejected and lands no fact

English | [中文](cross-product-mutation-rejected.zh.md)

## Given

> Without it, any caller holding a valid product credential could interrupt, withdraw, answer, roll back or archive someone else's session.

- The engine registers two products A and B, each with a legitimate key; A's session is created through real HTTP and owned by A.
- The targets are 9 `/v1/sessions/*` mutations: stop, stop_subagent, withdraw, resolve, approve, rewind, archive, unarchive, processes/abandon.

## When

1. Product B, holding its own legitimate JWT, calls the 9 endpoints above, targeting A's session.
2. Product B forges `caller=A` in the request body and calls again.
3. The same product A calls, as the control.

## Then

- Cross-product calls are all rejected (403 FORBIDDEN or the target invisible), producing no journal row and changing no persistent fact such as inbox, views, archive_block, background_process or cross_agent_delivery (SK-09).
- A forged `caller` cannot change the ownership judgement whose authoritative source is JWT authentication (SK-09).
- Same-product calls succeed by the original rules and land normal facts (SK-10).
- A rejected request lands no row and changes no state (SK-09, SK-10).

## Glossary

- product ownership: a session is declared by its authenticated product at creation, as the sole authoritative ownership.
- cross-product mutation: a mutation whose product id does not match the target session's authoritative ownership.
