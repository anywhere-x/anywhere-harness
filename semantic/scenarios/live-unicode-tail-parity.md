---
id: live-unicode-tail-parity
title: Multi-byte progress is produced and consumed by the same code-point rule, untrimmed
proves: [N-13, SV-13]
---

# Multi-byte progress is produced and consumed by the same code-point rule, untrimmed

English | [中文](live-unicode-tail-parity.zh.md)

## Given

The same progress is kept by the memory component and by the Redis component separately, and the SDK consumes the really produced events; the bodies contain Chinese, emoji, mixed multi-byte text and combining characters.

## When

1. Create model body, reasoning, tool-argument and tool-output entries, appending Chinese, emoji and mixed bodies one at a time.
2. Bring the tool output to just below 65,536 characters, exactly at that count and above it, then keep appending multi-byte or empty bodies.
3. Each time read the complete snapshot, compare the two producer components' bodies, discarded counts, positions of the next append and actual events, then hand the same event to the SDK for replay.
4. Replay a duplicated segment, and check that it is recognised, that nothing is discarded and that the absolute position of the subsequent appends is right.

## Then

- The tool output keeps every Unicode code point received; none is cut and no UTF-8 character or UTF-16 surrogate pair is ever split.
- Character length, discarded count, duplicated-segment comparison and absolute position are all counted in code points, and each code point of a combining character is counted separately; the discarded count stays `0` throughout.
- A legitimate continuous append of Chinese and emoji is not misjudged by the SDK as an offset mismatch, and triggers no needless reconnection.
- Memory, Redis and SDK arrive step by step at the same document; no byte count or JavaScript string storage unit is used to compensate for one producer.

## Glossary

- Code point: Unicode's single character encoding unit; a combining character may contain several code points.
