---
id: subagent-removed-definition-resources
title: After the definition is removed, a subagent follow-up still refreshes the current shared resources
proves: [SA-05, SA-08, CF-11, PM-25]
---

English | [中文](subagent-removed-definition-resources.zh.md)

## Given

The subagent has already intaken its configuration; the parent agent then removes its definition, and shared resources such as the browser MCP and devices change.

## When

1. The parent agent sends a follow-up task to the existing subagent.
2. Keep and remove the subagent's current workspace respectively; another time, clear the parent-side shared-resource declarations.
3. Change the parent-side resource declarations again after the dispatch.

## Then

- The follow-up update carries the current parent-side mcps, devices and hooks; a cleared resource does not keep the old value, and model and workspaces are not in the update declaration.
- The subagent keeps its own model, tools, context, prompt, budget and skills (including an explicit empty list). Permissions are re-merged per the last already-read original fragment and the current parent permissions, and the disposition switches follow the parent configuration at send time.
- A change to the parent agent's workspace declaration does not affect the spaces and directories of a subagent that still reference a valid device. When the device manifest is cleared, all subagent spaces are removed, and the location is explicitly stated as unavailable.
- The subagent's old configuration is not modified, and delivery updates already produced do not change with later parent configuration.

## Glossary

- **Shared resources**: the parent agent's MCP, devices and hooks refreshed at a follow-up; the workspace keeps the subagent's own declaration.
