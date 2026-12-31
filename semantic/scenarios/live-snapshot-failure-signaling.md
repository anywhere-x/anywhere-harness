---
id: live-snapshot-failure-signaling
title: A failed live snapshot read cannot pass itself off as a normal empty document
proves: [N-13, MB-08, SV-03, SV-13]
edge: [服务接口：集群里 Redis 断开]
---

# A failed live snapshot read cannot pass itself off as a normal empty document

English | [中文](live-snapshot-failure-signaling.zh.md)

## Given

The product is already displaying a non-empty live document. The event pipe is still available, but the request reading the live storage snapshot has a component fault.

## When

1. The product opens or resumes an event connection, and the server reads the whole live snapshot.
2. The live storage explicitly reports a read failure.
3. Contrast with the result when the read succeeds and the document really is empty.

## Then

- A failed read is reported explicitly by the component contract; an error is sent and the connection dropped per the event stream rules, allowing the client to reconnect normally.
- A normal empty document and a failed read cannot produce the same success result.
- A failure MUST NOT make the product replace the existing content with a forged empty snapshot.

## Glossary

- Empty snapshot: a document for which the component, after a successful read, explicitly declares that there are no live entries.
- Component fault: the component cannot give a read result and declares no document content.
