---
id: journal-registry-shipped
title: The type registry ships with the Rust engine, and a missing or illegal one refuses to run
proves: [J-07, RT-09, C-10]
edge: [地基：引擎包里没有类型注册表，或注册表解析不合法, 服务接口：权威类型注册表缺失, 服务接口：引擎发布物中类型注册表缺失或不合法]
---

English | [中文](journal-registry-shipped.zh.md)

## Given

The only authority is `semantic/specs/01-foundation/contracts/journal-types.json`. Prepare the host-delivered Rust engine in an isolated directory, and keep one valid distribution as a control.

## When

1. Generate and validate the distribution per the authoritative type registry. Move to a directory that cannot reach the development repository, then start the engine.
2. Check the commit order and step numbers of a legitimate journal. Submit batches containing an unknown type, a missing required field, an illegal enum or a missing conditional field, respectively.
3. Remove the registry from the isolated input, or write illegal JSON, an empty type list, a duplicate type name, an illegal scope, commit mode or field declaration respectively, and try to deliver and run.

## Then

- The registry the distribution uses comes from the only authority and can be checked. In a legitimate journal the start row commits with the commit point, the step numbers of two consecutive steps increment correctly, and non-step-level rows have no step number. An illegal batch is rejected as a whole.
- When the authoritative file is missing or malformed, the delivery check reports an error and keeps the existing valid distribution.
- If a required contract is missing or illegal after delivery, the engine MUST refuse to run before accepting requests and state the reason. It cannot keep starting by way of a copy on the development path or an empty registry.

## Glossary

- **Type registry** is the machine contract defining the journal types, scopes and fields.
