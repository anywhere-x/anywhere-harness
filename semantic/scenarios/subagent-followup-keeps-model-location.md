---
id: subagent-followup-keeps-model-location
title: A follow-up keeps the subagent's model and existing working location, and updates permissions per the declaration
proves: [SA-05, CF-11, DV-08, PM-25, CF-19]
edge: [地基：续发读入时子代理已有自己的工作位置]
---

English | [中文](subagent-followup-keeps-model-location.zh.md)

## Given

The main agent has already created a subagent. The subagent uses the fixed model or inherited model determined at creation, and executes its task in its own workspace.

## When

1. The main agent modifies the model, the subagent template, the workspace and the permissions, and sends a follow-up task to the existing subagent. This subagent definition omits the model declaration; the message enters the subagent's inbox and is not yet intaken.
2. The subagent intakes the follow-up message and goes on accessing relative paths with its own already-effective working directory.
3. Send follow-ups when the first configuration is not yet intaken, when a configuration already exists, when the definition has been removed and when several consecutive follow-ups are queued; redeliver messages already delivered and already intaken, and rebuild the views.

## Then

- The first creation selects the fixed model or the main agent's model at the time per the definition; a follow-up that declares no model continues with the subagent's latest effective model, including the model identity and call parameters.
- A follow-up does not replace the subagent's workspace list, workspace paths, current workspace or each workspace's directory. Relative paths are still resolved against the subagent's current working directory.
- The next environment reminder reflects the subagent's newly effective location, and this reminder MUST NOT be lost because of an old follow-up configuration override.
- Inherited permissions are updated with the parent permissions at send time; explicit permissions are still bounded by the parent ceiling, and MCP, devices and hooks are refreshed per the declarations at send time. A cleared resource does not keep the old endpoint; when the current device is still in the configuration, the workspace does not change because the main agent moved or changed the workspace list.
- Sending and delivering do not change the already-read configuration early; delay, redelivery, a queued first configuration and view rebuild all keep the model and location, while permissions and the other updatable fields take effect in message order.

## Glossary

- **Follow-up send**: the main agent appends a task to an existing subagent; the subagent applies the configuration update the sender declared when it intakes.
- **Current directory**: the already-effective path origin of the subagent in its current workspace.
