---
id: product-callback-races
title: Two closures of product callbacks: the answer body is the tool result, and an answer collides with a stop
proves: [TL-10, A-08, SV-06, D-05]
edge: [工具与权限：产品答复时给的正文, 服务接口：审批答复和停止同时到]
---


# Two closures of product callbacks: the answer body is the tool result, and an answer collides with a stop

English | [中文](product-callback-races.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m`
hangs on the tool wait of a product question.

## When

1. The body given when the product answers: it is this step's tool result, and the model sees it directly — the answer generates no separate user message (TL-10, A-08).
2. An approval answer and a stop arrive at the same time: the end row committed first takes effect, the later one receives "already ended", and no second end row appears (SV-06, D-05).

## Then

- Answer and stop are both idempotent closures: replay and collision produce no second effect (D-05, SV-06).

## Glossary

- **Callback**: a one-way call by which a product-side entry notifies the engine in return, for example an approval answer.
