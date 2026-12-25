---
id: subagent-send-current-permission
title: A subagent's first dispatch carries the complete configuration, and a follow-up refreshes the permission sources
proves: [CF-11, SA-05, SA-08, PM-25, PM-26, PM-28]
---

English | [中文](subagent-send-current-permission.zh.md)

## Given

The main agent creates a subagent through the real dispatch tool, and the subagent has intaken its first configuration.

## When

1. The parent permissions change from AI review to full access, then back to AI review and read-only, sending a follow-up to the same subagent each time.
2. The child definition changes from inherit to explicit read-only, then back to inherit; another time the definition is removed and sending continues.
3. Modify the parent configuration again after sending but before delivery and intake, and deliver the same message repeatedly; close the isolated database, reopen it and rebuild the views.
4. Send a follow-up when the explicit fragment exceeds the current parent scope; send a follow-up when an old fact lacks the original fragment and the definition has been deleted.
5. An ordinary public HTTP request tries to send a forged permission source to the subagent; another time a concurrent subagent intake is triggered in a controlled way between a follow-up reading the template and the fragment.

## Then

- The complete configuration of the first dispatch is derived from the parent configuration and the current definition at send time. The definitions of this group of follow-ups omit the model, and the subagent keeps the model and workspace it has read. The permission switches follow the parent configuration at send time, the explicit read-only scope MUST NOT be widened, preset/name are kept, and rules are not accumulated repeatedly.
- Sending and delivery do not rewrite the configuration the subagent has read; only intake switches it; a delay and a redelivery reuse the original snapshot, and after a rebuild the effective permissions and sources are the same.
- permission_policy switches between inherit/custom with the latest read fragment; the first parent_call_id and dispatch_run do not change with follow-ups.
- Removing the definition keeps the subagent's model, persona, tools, context, budget and skills, and the permissions are merged from the last read original fragment with the current parent permissions; an old fact that explicitly says inherit may inherit, and custom or an unknown source lacking the fragment MUST be clearly rejected and require restoring the definition.
- Exceeding the parent scope is rejected before the delivery is written; the original fragment is not inferred backwards from the old merged permissions, and the in-flight snapshot is not rewritten by reading the latest definition.
- The public entry refuses to send a user message to a subagent directly, and metadata of an ordinary or an erroneous source does not update the permission fragment; only an internal delivery that declares the parent identity as is may update it.
- During the concurrent intake, the follow-up obtains the original fragment and the template that may be updated from the same read transaction, and cannot mix an old inherited fragment with a new explicit restricted template. The SDK docs subscription sees the permissions and sources update with the read configuration, rev advances, and a source switch with an empty delta is likewise visible.

## Glossary

- **Original fragment**: the permission a child definition declares; null explicitly means inherit, and a missing key means unknown.
- **Send-time snapshot**: the configuration declaration and permission sources a committed delivery carries. The first dispatch carries the complete configuration, and a follow-up carries explicit updates.
