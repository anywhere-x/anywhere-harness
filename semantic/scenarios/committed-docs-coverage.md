---
id: committed-docs-coverage
title: Several connections share consecutive-revision document batches while authorised
proves: [MB-01, MB-08, SV-03, V-20]
---

English | [中文](committed-docs-coverage.zh.md)

## Given

Two connections observe the same agent. The client has already read the opening-screen snapshot, and the safe revision it holds may differ.

## When

1. The agent intakes an inbox message, and later the same tool card is updated in a later commit. Document batches arrive separately, and merging consecutive ranges and overlapping ranges is also attempted.
2. For the same range, manufacture three arrival situations. First a duplicate arrival, then a missing revision, and finally the same revision of the same entry carrying different content.
3. One connection's product authorisation is revoked while the document revision stays unchanged. The other connection's acknowledged live progress is newer than the document batch.
4. After the last valid subscription leaves, advance a session normally once more.

## Then

- The affected document and timeline changes come from the same committed snapshot. While a valid subscription exists, the publisher fetches a bounded projection at most once, and the two connections share the batch after each re-verifying its own authorisation. Each connection is delivered the changes after its safe revision.
- The result of consuming merged and unmerged batches is the same. Inbox status and the intake card are delivered in the same frame, and the tool card keeps its coordinates and latest revision. A batch already covered can skip over its pipeline position. When there is a gap or a same-revision content conflict, SQL catch-up is used, and the watermark advances only after it is written out successfully.
- The connection whose authorisation was revoked stops being delivered to. The still-valid connection keeps its live progress, and later live events continue in pipeline-position order.
- With no valid subscription, a normal write produces neither an observation-projection read nor a docs publication.

## Glossary

- **Document batch**: a public change carrying a start and end revision, including the last revision of every changed document and entry in the range.
