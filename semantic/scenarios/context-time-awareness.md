---
id: context-time-awareness
title: A real model request keeps message event times and the approval-excluded tool-call elapsed time
proves: [M-10, V-03, V-18]
---

# A real model request keeps message event times and the approval-excluded tool-call elapsed time

English | [中文](context-time-awareness.zh.md)

## Given

A session has user input, tool results, standalone and appended reminders, and a compaction summary. A tool may need approval, and may also suspend after execution waiting for an answer.

## When

1. The four kinds of existing XML messages are sent to the three model protocols, checking the time attributes, media blocks and original bodies.
2. In a real multi-step run, new messages are intaken, tools completed and reminders appended, and the context the next model call actually receives is examined.
3. Tool approval time and execution time are separated; in another case, after a tool is dispatched it waits, the storage connection is restarted, and then it is answered and resumed.
4. The terminal is read repeatedly, views rebuilt and background inherited; in another case a commit is made to fail and then retried.

## Then

- All four kinds of XML display `YYYY-MM-DD HH:mm:ss` in the host machine's local timezone; for example the epoch seconds `1000.125` display as `1970-01-01 08:16:40` in UTC+8, with no `T`, milliseconds or timezone suffix; the original timestamps stay unchanged. Tools additionally carry the call elapsed time that excludes approval and includes their own waiting, and 0 and unknown are not conflated.
- The timezone used for formatting is taken from the host the engine process runs on, reading neither the device's declaration nor inferring one from the request; the business side guarantees that the host and device timezones agree, and the engine neither verifies nor compensates.
- The next model request in the same process already carries the times, consistent with the persistent context and with rebuilds, not taking effect only after a restart.
- Time attributes are generated only in the Provider's common projection; no new wrapper is added for system and assistant bodies, the XML adds no name or call_id, and native pairing, the body rule of M-09 and media are kept.
- Recovery, repeated reads and inheritance do not change a known original time, waiting uses the original dispatch baseline, unknown is not filled with the current time, and a receipt that did not commit successfully does not enter the context.

## Glossary

- **Call elapsed time**: the time difference from dispatch after approval to the tool's terminal, including the tool's own waiting and excluding approval.
