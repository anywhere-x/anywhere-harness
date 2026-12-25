---
id: input-receipt-read
title: Confirming a session input by the original id after a lost receipt
proves: [SK-03, V-26]
edge: []
---

# Confirming a session input by the original id after a lost receipt

English | [中文](input-receipt-read.zh.md)

## Given

A product session contains an earlier finished run. Its course contains a non-waking input. The product holds the id of the first submission.

## When

1. Discard the submission response, and verify by the original id after queuing, after intake and after rejection respectively.
2. Fold the run's course, and query the non-waking input within it and the standalone configuration change. Then submit another input with the same id.
3. Check withdrawal, rewind, archive restore and fork, then query with the same id as another product.

## Then

- The query returns the currently valid pending, read, rejected or unknown; a duplicated id matches preferentially the input still queued.
- Folding is independent of the display range. The read volume is bounded by the input id; the query reads committed views and the inbox, with zero journal reads.
- Rewind and withdrawal remove the corresponding valid result. Archive restore rebuilds the remaining results. Fork copying and cross-product reuse of an id are each isolated.
- The product automatically confirms the original input through the first screen and SSE; an explicit query reads only the original id, and the actual submission still happens only once.

## Glossary

| Term | Meaning |
|---|---|
| Result view | A queryable result written in the same transaction after an input is read in or rejected |
