---
id: agent-tool-selection
title: The main agent and a subagent each select tools and services
proves: [TL-37, TL-38, CF-11, SA-05]
edge: [工具与权限：主代理和子代理选择不同的内置工具, 工具与权限：子代理定义未选择某个 MCP 服务, 工具与权限：`tools` 声明为空数组]
---

English | [中文](agent-tool-selection.zh.md)

## Given

The main agent and a subagent may use the same MCP tool source. The main agent leaves out one built-in tool with the exclusion syntax; the subagent selects only one of the services by service name.

## When

1. The main agent tries to call the excluded built-in tool, then dispatches a subagent; another session declares the main agent's `tools` as an empty array.
2. The subagent tries to call a tool of the service it did not select.
3. The product replaces the shared tool source and removes the subagent definition; the main agent sends a follow-up to the same subagent.
4. The product restores the subagent definition and changes the selection to two services; the main agent sends a follow-up again.

## Then

- Each of the two agents' model manifest contains only the tools inside its own selection, and can still use a tool the other excluded but it can use itself.
- A call to an excluded tool or to an unselected service is rejected before dispatch.
- The model request of the empty-array session contains no built-in tool; orchestration tools and MCP tools are judged separately by their own rules.
- The unselected service appears neither in the subagent's effective configuration nor in manifest discovery.
- After the definition is removed, the follow-up keeps the built-in tool selection and the service selection the subagent has already read, while using the updated shared source.
- After the service selection changes, the follow-up refreshes the subagent's service manifest by the new selection.

## Glossary

- **Service selection**: the array of MCP service names a subagent definition declares; it decides the set of services that definition can use.
