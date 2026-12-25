---
id: context-request-meter
title: The first round and the ring and detail after compaction share the current request estimate
proves: [SV-09, CP-02, V-19]
edge: []
---

English | [中文](context-request-meter.zh.md)

## Given

The agent has an effective model configuration; the current request contains the system prompt, tool definitions and the conversation; the provider may report only part of the usage.

## When

1. With no usage yet in the first round, read the agent document and the context detail; read them again after the compaction completes.
2. Provide usage that has input only, output only, and explicit zeros, respectively under the Chat, Responses and Anthropic protocols.
3. With no baseline, run the automatic compaction prediction, adding images of known size and of unknown size.
4. Keep a history containing a large segment of Responses encrypted-reasoning continuation, followed by complete usage, then a user image of unknown footprint, then the next message; run the prediction through the real Runtime, StepModelPort and ProviderModelPort, then provide complete usage that reaches the threshold.

## Then

- The first round and the document right after a successful compaction immediately have a request estimate, with basis estimate; the detail's total, the sum of its items and the document agree.
- A missing usage side stays unknown and cannot recalibrate the old baseline; an explicit input zero and output zero can calibrate to zero.
- Production automatic compaction uses the same request projection, counting the system prompt and tool definitions; the usage baseline still takes precedence.
- Metering reads no attachment from the device; an unknown image or encrypted reasoning counts only its known part, and complete is false.
- When the next message after an image makes the old usage baseline unusable, the encrypted continuation ciphertext does not count as text to push the estimate past the threshold, and predictive compaction is not triggered by mistake; new real usage that reaches the threshold still triggers compaction.

## Glossary

- **Request estimate**: the Provider's estimate of the occupancy of the current input, generated from the actual protocol.
