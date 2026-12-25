---
id: live-incremental-frames
title: Live preview is delivered in incremental frames; reconnect and gaps recover by complete snapshot
proves: [SV-03, SV-13]
---

# Live preview is delivered in incremental frames; reconnect and gaps recover by complete snapshot

English | [中文](live-incremental-frames.zh.md)

## Given

The product has subscribed to session observation through the SDK. The model's body and thinking keep outputting, the foreground tool's arguments and output grow as it executes, and the body contains Chinese, emoji and combining characters.

## When

1. The model begins a long output: the body entry first arrives as a complete entry, then each small increment arrives as the same `live` event, carrying the entry identity, the field, the Unicode code-point offset and the added body.
2. The tool output exceeds the retention cap: the frame in which the tail trim happens carries the dropped count, and the consumer validates the offset by the dropped count plus the tail length.
3. Deliberately inject an increment frame with a wrong offset, then inject a frame with a duplicate `rev`.
4. Disconnect and reconnect: the reconnect opens with a complete `live_snapshot`, and the subsequent increment frames continue to apply.
5. A formal entry commits, its `replaces` pointing at the streaming preview entry; a late increment frame then arrives.

## Then

- Each frame carries only the added body or field revisions, and the bytes on the wire no longer grow linearly with the cumulative length; multiple subscribers share the same increment-frame encoding.
- A frame with a wrong offset is rejected and requires reopening the preview, without folding out a torn body; a frame with a duplicate `rev` is harmlessly discarded.
- The complete snapshot after reconnect and the subsequent increment chain join seamlessly; preview events none of them advance the observation cursor.
- A preview already superseded by a formal entry is no longer displayed, and a late increment frame is rejected by the same rule.

## Glossary

- increment frame: a `live` event that appends a body to an existing live preview or modifies a designated field.
- dropped count: the number of head code points already dropped when the tool output is tail-trimmed, explicitly declared by the producer in that frame.
