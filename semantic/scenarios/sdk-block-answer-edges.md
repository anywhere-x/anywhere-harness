---
id: sdk-block-answer-edges
title: Three boundaries of block answers: a repeated answer, a nonexistent id, a conclusion outside the closed set
proves: [SK-08, D-05, A-08]
edge: [服务接口：同一个阻塞重复答复, 服务接口：答复一个不存在的阻塞编号, 服务接口：答复时给的结论不在封闭集合里]
---


# Three boundaries of block answers: a repeated answer, a nonexistent id, a conclusion outside the closed set

English | [中文](sdk-block-answer-edges.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product answers a waiting
block through the service interface.

## When

1. A repeated answer to the same block: it returns `BLOCK_NOT_FOUND` and writes no second row (SK-08, D-05).
2. Answering a nonexistent block id: it returns `BLOCK_NOT_FOUND` and writes no row (SK-08).
3. Answering with a conclusion outside the closed set: rejected with error code `INVALID_ARGUMENT`,
   writing no row (SK-08, A-08).

4. After the main agent's tool suspends and a restart, the item is still open when the answer carries an invalid configuration. After answering with a valid configuration and submitting repeatedly, only the first configuration is intaken after the original tool ends and before the next step (SK-08).

## Then

- A closed item and a nonexistent one return the same error, and an illegal conclusion returns `INVALID_ARGUMENT` (SK-08).
- A block has at most one end row: the first to arrive takes effect (D-05).

## Glossary

- **Closed set**: the set of conclusion values a block answer allows; anything outside it is an illegal argument.
