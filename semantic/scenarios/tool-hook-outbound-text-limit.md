---
id: tool-hook-outbound-text-limit
title: The body length limit of a tool hook changes only the outbound copy, and resumption still uses the complete approved action
proves: [HK-02, HK-04, D-06]
edge: [工具与权限：工具参数或审批理由超过 8000 字符]
---

# The body length limit of a tool hook changes only the outbound copy, and resumption still uses the complete approved action

English | [中文](tool-hook-outbound-text-limit.zh.md)

## Given

The tool call carries large text and nested arguments; the pre-call and approval hooks both receive the request through real HTTP.

## When

1. Send arguments of 7999, 8000, 8001 and 16000 characters respectively, the arguments also containing nested objects, arrays, numbers, booleans and null.
2. Suspend a human approval for a large argument and a large approval reason; after approval resume with a new storage connection, then replay the same call.
3. An already length-limited pending-list body and the last assistant message pass through the common outbound boundary once more.

## Then

- Only string values exceeding 8000 characters are truncated, and the request top level of the tool hook explicitly marks the truncation; objects, arrays, keys and non-string values are unchanged, and no marker is injected into the application arguments (HK-02).
- A small argument and an argument of exactly 8000 characters are not rewritten and gain no truncation marker; an existing partial truncation marker stays in place, and no second semantic change occurs (HK-02).
- The real call, the dispatch arguments and the approval basis stay complete; resumption after approval still executes the complete action, the tool executes only once, and resumption does not call the hook again; only an explicit rewrite by a handler can change the arguments (HK-04, D-06).

## Glossary

- **Outbound copy**: the payload copied separately for this one HTTP request; modifying it changes neither the original call nor the recorded facts.
