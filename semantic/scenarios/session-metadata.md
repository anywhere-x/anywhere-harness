---
id: session-metadata
title: Session creation metadata is echoed in View Agent and does not enter the model
proves: [V-25, SK-01, SV-09, V-03]
edge: [地基：创建会话元数据在恢复与回退后保持且不受消息元数据覆盖]
---

English | [中文](session-metadata.zh.md)

## Given

The product creates a main agent and may at the same time declare the background message array and freely defined session metadata. The session metadata contains nested objects, arrays, Chinese, booleans and nulls, independent of each message's metadata.

## When

1. The product creates the session and reads the agent snapshot, the agent list and the batch status; retries with the same request id and equivalent metadata in a different key order, then changes the value, the boolean and number types, the array order or the background and retries.
2. The product sends a task carrying independent message metadata, then reads the agent status, message cards and model context; creates a subagent that declares no session metadata, and checks its read surface.
3. Rebuild the views for the main agent, reopen the persistent storage, archive-restore, rewind by run boundary and rewind to row 0, then read the session metadata; fork the finished history, and also initialise another new session with the background messages only.
4. Create with omitted, explicit null, empty object and illegal metadata respectively; two concurrent requests submit different metadata with the same creation identity.

## Then

- Session metadata is saved only with the ordinary creation row, and View Agent and the public agent read surface return the object or null as it is; an empty object is kept, it can be read with no configuration, and it produces no extra input or run.
- When the normalised metadata, target agent and background of the same creation request all agree, existing is returned; changed metadata or background is rejected, creating nothing twice. Object key order does not affect equality, arrays are ordered, booleans and numbers differ; of concurrent different contents only one is accepted.
- Message metadata is on that message only and cannot override session metadata; session metadata does not enter the model context, the background array or history cards, and changes no permission, scheduling, wake or source authentication. A subagent does not implicitly inherit the main agent's session metadata.
- The creation metadata is still kept after rebuild, reopen, archive restore and rewind (including row 0); a fork keeps the creation metadata along with the complete prefix, and a new session copying only the background does not implicitly acquire the source session's metadata.
- Omitted and explicit null are equivalent, and the public return is null; an empty object differs from not declared. Non-objects, non-string object keys, non-standard JSON or non-finite nested values are rejected before any creation, producing no partial session or journal.

## Glossary

- **Session metadata**: the free JSON object `metadata` declared by the product when creating the main agent, saved only with the creation fact and projected to View Agent, independent of message metadata.
