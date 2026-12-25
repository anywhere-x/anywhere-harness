---
id: local-search-result-budget
title: While a local search has a large number of hits, other sessions can still use the device
proves: [DV-22, EW-04, EW-05]
---

English | [中文](local-search-result-budget.zh.md)

## Given

Two sessions use the same engine and the same local Runtime, and the workspace holds a large number of ordinary files and search hits.

## When

1. The first session runs a local content search whose hits have an encoded size over 128 KiB, and which is within the result bounds declared by the device.
2. After the search is settled, the second session reads a small file known to exist.

## Then

- The search result satisfies the bound declared jointly by the device and the engine. When only part of the content is delivered, the result explicitly declares the partiality.
- The other session successfully reads the file on the same local Runtime.

## Glossary

- **Local Runtime**: the device subprocess the engine starts and uses exclusively, and its private channel.
