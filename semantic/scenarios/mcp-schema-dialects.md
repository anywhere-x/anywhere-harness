---
id: mcp-schema-dialects
title: An MCP tool schema is validated by its declared dialect, and an unknown dialect is refused at preparation
proves: [TL-31, TL-07]
edge: [工具与权限：MCP 工具模式声明 Draft 07 方言, 工具与权限：MCP 工具模式声明其他方言或 `$schema` 非法, 工具与权限：模式内嵌套 `$schema` 与根部声明不一致]
---

# An MCP tool schema is validated by its declared dialect, and an unknown dialect is refused at preparation

English | [中文](mcp-schema-dialects.zh.md)

## Given

Both JSON Schema dialects have real output in the MCP ecosystem: some servers omit `$schema` or declare Draft 2020-12, and some (such as the TypeScript SDK's default output) declare Draft 07. The two dialects differ in semantics for array elements, reference sibling keywords and reference containers; the engine MUST execute by the declaration and must not guess.

## When

1. A tool schema published by the server declares Draft 07: array `items` is written as a positional array of schemas and `additionalItems` constrains the remaining elements, `$ref` carries sibling keywords, and local references are placed in the `definitions` container. The model first hands over arguments that violate the positional constraint, then hands over legal arguments.
2. A schema published by another server omits `$schema` and uses `prefixItems` and `$defs`; the model hands over legal arguments.
3. A schema published by the server declares a dialect the engine does not support (such as Draft 2019-09), or `$schema` is not a string, or a nested sub-schema's `$schema` is inconsistent with the root.

## Then

- The Draft 07 schema is validated by its own semantics: the positional constraint and `additionalItems` take effect, `$ref`'s sibling keywords take no part in validation, and the references in `definitions` resolve; the violating arguments end as `invalid_params` before dispatch carrying the argument path and keyword, the server receives only the legal call, and the arguments are delivered with the original values (TL-31).
- A schema omitting `$schema` is still validated as Draft 2020-12, and `prefixItems` and `$defs` work as usual (TL-31).
- A tool with an unsupported dialect, an illegal `$schema` or an inconsistent nested declaration is refused at preparation as `mcp_invalid_response` when the manifest is read; that tool does not enter the manifest, and is not executed by guessing the default dialect (TL-31, TL-07).

## Glossary

- **Dialect** means one version of the JSON Schema standard, declared by the URI of the schema root's `$schema`; different versions may give the same keyword different semantics.
- **Positional validation** means that in Draft 07, when array `items` is written as an array of schemas, the nth element is validated by the nth schema and the remaining elements by `additionalItems`.
