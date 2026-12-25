---
id: context-response-budget
title: The context response budget
proves: [SV-14, SK-10]
edge: []
---

English | [中文](context-response-budget.zh.md)

## Given

The product holds a current credential and owns a session whose configuration has taken effect and a new session with background only.

## When

1. Create a new session containing a large block of background through an ordinary product JSON request, then read its current context.
2. Read another session's current context. Its debug projection can be encoded separately, and exceeds 16 MiB once the complete background and source entries are added.
3. The SDK handles the read-surface rejection. The product then reads a context within the limit.

## Then

- The ordinary product JSON creation is accepted per SK-10. Both over-limit context reads return HTTP 400 `CONTEXT_TOO_LARGE`, with no partial background or entries.
- The SDK delivers the rejection as an `EngineError` with the original status code and error code. The read within the limit keeps the complete replayable background.

## Glossary

- **response cap**: the maximum number of bytes the complete successful response occupies once encoded as UTF-8 JSON.
