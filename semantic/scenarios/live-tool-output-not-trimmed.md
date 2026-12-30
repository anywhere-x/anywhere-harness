---
id: live-tool-output-not-trimmed
title: A foreground tool's live output is kept in full while it runs
proves: [SV-13]
---

English | [中文](live-tool-output-not-trimmed.zh.md)

## Given

A foreground tool keeps writing output while it executes, and the product is subscribed to this agent's event stream. The output will grow past 65,536 characters.

## When

1. The tool writes output past 65,536 characters; the product applies each `live` frame in order.
2. The product disconnects and reconnects while the tool is still running.
3. The tool ends and its result is committed.

## Then

- The `tool_output` entry's `text` holds every character received so far, from the first one on; nothing is trimmed from the head and `dropped` stays `0` (SV-13).
- Each append's `offset` equals the length of the text held, so the frames apply without an offset mismatch (SV-13).
- After the reconnect, the `live_snapshot` carries the `tool_output` entry with its complete text so far, and the following frames continue from there (SV-13, SV-03).
- When the tool ends, its card is replaced by the committed result and the `tool_output` entry is removed (SV-13).

## Glossary

- **live output**: the text a foreground tool hands over while executing, shown before the result is committed.
