---
id: tool-schema-diagnostics
title: The model sees at once the several constraints the tool arguments violate
proves: [TL-31, HK-04]
edge: [工具与权限：工具参数同时违反多条模式约束]
---

# The model sees at once the several constraints the tool arguments violate

English | [中文](tool-schema-diagnostics.zh.md)

## Given

The agent's tool manifest contains built-in tools and MCP tools published by a server. The argument schema of both may contain objects and arrays.

## When

1. The file search arguments the model passes in violate the type, the enumeration and the numeric lower bound at once. Schema validation rejects the call, and the legal file tool of the same batch still completes.
2. The model gives an MCP tool's reference argument a wrong type and a value not conforming to a schema branch, and at the same time carries an undeclared field. The model then corrects the arguments and calls once more.
3. An originally legal call is rewritten by a product hook, and the rewritten result violates two constraints at once.
4. The tool arguments the model hands over are not a parseable JSON object.

## Then

- The schema error of the original call ends as `invalid_params` before dispatch, and the model receives at once the argument path, the schema keyword and the correction condition of every error. The body points out that it was not dispatched, and does not echo the whole argument set or the input body.
- The MCP service receives only the corrected call, and the legal arguments stay as is. The error of the product hook notes that it comes from a rewrite and ends as a rejection, with the same validation diagnostics attached.
- When argument decoding fails, the model receives a prompt that a legal JSON object needs to be provided, and that call MUST NOT be dispatched.

## Glossary

- **Argument schema** means the JSON Schema a tool declares, whose rules describe the structure and values the arguments allow.
- **Argument path** means the field where the error is and its position in the object and array, for example `todos[0].status`.
