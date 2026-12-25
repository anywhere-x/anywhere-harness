---
id: project-workspace-permission-union
title: A project's workspaces are authorised together per target device
proves: [PM-22, PM-26, DV-08]
edge: []
---

English | [中文](project-workspace-permission-union.zh.md)

## Given

The product configures workspaces A and B on the same device and workspace C on another device, with the active workspace being A. Use the unattended workspace permission, and separately deny explicitly one sub-path in each root.

## When

1. Write a file with a relative path, then write into B with an absolute path, and write into C with a resource locator.
2. Try to write a file outside the declared scope, and the explicitly denied sub-path inside B.
3. Check the executing device, the actual file and the current working position.

## Then

- A relative path is still based on A's current directory, and the allowed paths inside B and C complete the write directly.
- Neither the out-of-scope path nor the explicitly denied path is written.
- The active workspace stays A. Path authorisation takes the target device's own configuration root, and a same-named path on another device does not gain authorisation because of this.

## Glossary

- **Workspace root**: the `path` a workspace declares in the effective configuration.
- **Active workspace**: the workspace that provides the default device and the relative-path base for ordinary file paths and commands.
