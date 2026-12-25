---
id: process-late-and-repeat
title: Neither a late outcome after abandonment nor a repeated settlement notifies twice
proves: [BP-03, BP-05, BP-08]
edge: [执行设备环境：放弃之后等待者才判定出结局, 执行设备环境：同一次结局被结算两次]
---

English | [中文](process-late-and-repeat.zh.md)

## Given

The background process is already registered, and the call fact that started it has been committed.

## When

1. The user first abandons the process through the product entry; the waiter then settles a late outcome carrying the original start identity.
2. On another registration, the waiter settles the same outcome twice carrying the same start identity.

## Then

- A late outcome after abandonment returns as already handled, sending no notification and restoring no registration row.
- The first settlement deletes the registration and produces one notification; a repeated settlement returns already handled, and the notifications are still exactly one.

## Glossary

- **Settle**: within the same transaction, check the registration identity, write the outcome notification and delete the registration.
