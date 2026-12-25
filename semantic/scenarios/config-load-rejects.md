---
id: config-load-rejects
title: Invalid tool selections and service selections are rejected when the request configuration is loaded
proves: [CF-01, TL-37, TL-38]
edge: [地基：`tools` 白名单里写了不存在的内置工具名, 工具与权限：`tools` 数组混用正项与排除项, 工具与权限：`tools` 排除项写引擎不认识的内置工具名, 工具与权限：子代理定义的 `mcps` 引用会话里不存在的服务名, 工具与权限：子代理定义的 skills 是 "all" 之外的字符串]
---

English | [中文](config-load-rejects.zh.md)

## Given

The product has created the session and is ready to deliver the first message carrying configuration.

## When

1. Add `Read` and the misspelled `Reed` to the main agent's `tools` and to the subagent definition's `tools` respectively, submitting a message each time.
2. Submit respectively a `tools` mixing positive entries and exclusions, a `tools` whose exclusions name a built-in tool the engine does not know, a subagent `mcps` referring to a service name that does not exist in the session, and a subagent `skills` that is a string other than `"all"`.
3. Retry with the same request id, with both selections keeping only registered built-in tool names.

## Then

- Every invalid request returns `INVALID_CONFIG` when the configuration is loaded. The errors respectively point at `tools[1]` and `subagents[0].tools[1]` and the wrong name `Reed`; the mixed array, the unknown exclusion name, the unknown service name and the illegal string each report the corresponding field, and neither the inbox nor the session journal grows.
- After the fix the message is delivered successfully, and the model request still contains `Read`.

## Glossary

- **Built-in tool selection**: the `tools` field of the request configuration, specifying by registered full name or `!` exclusions the built-in tools available for assembly (TL-37).
