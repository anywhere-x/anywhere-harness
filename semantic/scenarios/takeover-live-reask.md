---
id: takeover-live-reask
title: A crash takeover clears the original attempt's live entries before asking the model again
proves: [SV-13, S-07, P-02]
edge: [服务接口：节点崩溃后接手、重新问模型]
---

# A crash takeover clears the original attempt's live entries before asking the model again

English | [中文](takeover-live-reask.zh.md)

## Given

The node crashes in the middle of a model call; the original agent's live view still has half-finished
text, and the run has not yet ended. Another agent has live entries of its own.

## When

1. After the original execution right expires, another node's patrol takes over the same run.
2. Read both agents' live views at the entry of the model call that is made again, then let the new call complete normally.

## Then

- The original agent's leftover live entries are all cleared before the model is asked again, and the other agent's live entries are kept (SV-13).
- The unfinished attempt is not made up into a completed answer; the taking-over side asks the model again and completes, it is still the same run, and the step-level pairing closes (S-07, P-02).

## Glossary

- **Live entries**: in-flight content that has not yet entered the committed timeline; a disposable derived view.
