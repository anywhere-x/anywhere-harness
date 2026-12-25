---
id: read-zero-share-after-recovery
title: Read after a suspended recovery keeps the zero share of the original batch
proves: [TL-19, TL-20]
edge: [工具与权限：Read 批次份额为零并在持久恢复后继续调用]
---

English | [中文](read-zero-share-after-recovery.zh.md)

## Given

The tool calls the model declares at once are more than this batch's body token budget. On the device there is an original file containing multi-byte characters.

## When

1. Within the batch one Read completes first; then the run suspends waiting for an external answer, and the two later Reads are not yet dispatched.
2. Restart the engine, deliver the awaited answer, and let the original batch continue. The two Reads read from the start and the end of the file respectively.
3. The model continues reading in a new batch from the position the first Read returned.

## Then

- The original batch still allocates quota by the original declaration order. After recovery, the two Reads keep a zero share, return an empty body, and do not advance the byte position. The start of the file declares that the end is not reached, and the end of the file declares that the end is reached; both point out the budget exhaustion.
- The committed body and continuation position of the first Read are kept. The new batch reads the remaining original text from that position, losing no bytes.

## Glossary

- **Zero share** means this call is allotted no body quota.
