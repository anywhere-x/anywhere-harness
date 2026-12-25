---
id: tool-result-limit-boundaries
title: The tool-result limit is interpreted by this step's effective configuration - a fixed token count and a window percentage
proves: [TL-19, CF-10]
edge: [工具与权限：产品用固定 token 数或窗口百分比下发限额]
---

English | [中文](tool-result-limit-boundaries.zh.md)

## Given

The main agent has intaken a long text record a subagent handed back, and the product declares the tool-result limit in the context section of the conversation configuration.
The main agent looks back at this record by character position through the subagent detail reading tool; that tool limits the body at the source by this call's body budget,
without relying on the general full-text retention mechanism.

## When

1. Deliver the limit as a fixed token count and as a window percentage respectively, reading back only one segment each time, and compare the body character count handed back with the budget converted per the configuration.
2. Change the window size and read back again keeping the same percentage.
3. Omit the limit and read back using the default percentage; then set the limit to exactly the size that holds one whole segment of body.

## Then

- A fixed token count is converted at four characters per token; a percentage is computed on this effective window and rounded down, not rounded off.
- After the window changes, the body character count corresponding to the same percentage changes accordingly; each body segment does not exceed this budget and is not more than the remaining content.
- When omitted it is computed as ten percent of the window; when the budget holds exactly one body segment, that segment is handed back complete and untrimmed, with no reminder attached.
- Every result declares that the body has been bounded at the source, and the outcome stays completed.

## Glossary

- **Body budget**: the number of result-body characters this tool call may hand back.
- **Effective configuration**: the product configuration this run actually adopts.
