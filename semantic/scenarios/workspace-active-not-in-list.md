---
id: workspace-active-not-in-list
title: The request configuration rejects an active workspace outside the list
proves: [CF-01]
edge: [地基：`workspaces.active` 不在 `list` 里]
---

English | [中文](workspace-active-not-in-list.zh.md)

## Given

The product has created a session and is ready to deliver the first message with a complete configuration. The workspace list contains only `fixture`.

## When

1. In the same configuration, `workspaces.active` is declared as `absent`, and the message is submitted.
2. It is re-submitted under the same request id, changing the active workspace to `fixture`, which is already in the list.

## Then

- The first request returns `INVALID_CONFIG` at configuration load, the detail naming `workspaces.active`, and neither the inbox nor the session journal grows.
- The corrected request is delivered successfully, showing that the first rejection did not occupy that request id.

## Glossary

- **Active workspace**: the workspace referenced by `workspaces.active` in the request configuration.
