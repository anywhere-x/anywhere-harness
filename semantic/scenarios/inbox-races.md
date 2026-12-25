---
id: inbox-races
title: Three inbox races - a message arriving during a wait, withdrawing an unread message, withdrawal colliding with intake
proves: [D-03, IB-07, IB-08]
edge: [地基：等待用户回答时用户发了新消息, 地基：用户撤回一条还没读入的消息, 地基：撤回和读入同时发生]
---

# Three inbox races - a message arriving during a wait, withdrawing an unread message, withdrawal colliding with intake

English | [中文](inbox-races.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. The main agent `m` hangs on a product question tool's wait; the user holds a message not yet intaken and is considering withdrawing it. In the facts layer only one transaction can win at a time.

## When

1. During the wait for the user's answer the user sends another new message: the message enters the inbox as usual, and the tool keeps waiting (D-03) — the question's completion recognises only the answer entry, and a message arriving in the inbox does not impersonate an answer.
2. The user withdraws a message not yet intaken: the inbox row is deleted, leaving no trace in the journal (IB-07).
3. Withdrawal and intake commit at the same time: the first to commit takes effect; if the intake commits first the withdrawal is rejected (IB-08).

## Then

- The wait is not interrupted by a new message (D-03).
- Withdrawal acts only on messages not yet intaken; a successful withdrawal leaves no trace; withdrawing again truthfully returns not found (IB-07).
- The concurrent winner is decided solely by transaction order, and both sides cannot succeed (IB-08).

## Glossary

- **Intake**: taking the inbox's messages into the context; after intake a message cannot be withdrawn.
