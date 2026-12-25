---
id: live-tool-call-preparation
title: A tool call in preparation is visible while the model is still generating arguments
proves: [PV-03, R-09, SV-03, SV-13, S-05, TL-04]
---


# A tool call in preparation is visible while the model is still generating arguments

English | [中文](live-tool-call-preparation.zh.md)

## Given

The product has subscribed to the agent's event stream, and the model is generating a tool call.

## When

1. The model sends a segment of arguments first, then the call id and the tool name; the model response has not ended yet.
2. The model goes on sending arguments containing non-ASCII characters. One fragment exceeds 32 KiB, and the accumulated arguments pass 64 KiB. The product then opens a new observation connection.
3. While the arguments are still incomplete, the user stops the run.

## Then

- Once the call id and tool name are complete, the event stream sends a `tool_call` entry, carrying the argument prefix received so far and the `title` of this step's tool declaration. Built-in tools and MCP tools share this path. Later fragments continue on the original entry key and append position, and on re-subscribing the same entry still carries that title.
- The live preview keeps a complete UTF-8 argument prefix of no more than 64 KiB, and appends nothing more past the cap. The live snapshot of the new observation connection matches the argument prefix the existing connection receives, and at this point there is no committed tool-call card.
- After the stop the entry in preparation leaves the stage. The journal records that the model call was interrupted, and the half argument forms no persistent tool call.
