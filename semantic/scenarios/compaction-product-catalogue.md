---
id: compaction-product-catalogue
title: A compaction-only run prepares the same product tool declarations as an ordinary request
proves: [CP-05, CP-12, TS-03, TS-05]
edge: [地基：仅压缩的执行配置了产品 MCP 工具源]
---

English | [中文](compaction-product-catalogue.zh.md)

## Given

The agent's effective configuration contains built-in tools and one product MCP tool source requiring authentication. The product tool source returns a fixed manifest.

## When

1. An ordinary message is sent, the tool declarations in the model request are recorded, and the run is awaited to end.
2. A compaction-only message is sent with the same configuration, and the summary request and the requests the product MCP receives are recorded.

## Then

- Each of the two runs obtains one committed tool-source resolution. The tool declarations in the ordinary request and in the summary request are identical item by item, in the same order.
- The product MCP receives only connection initialisation and manifest discovery. The summary protocol disables tool calls. When the compaction-only run ends there is no ordinary model call, tool dispatch or logical step.

## Glossary

| Term | Definition |
|---|---|
| Tool-source resolution | The complete tool manifest saved by source name within one run, or the discovery failure reason |
