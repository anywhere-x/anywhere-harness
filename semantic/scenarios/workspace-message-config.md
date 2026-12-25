---
id: workspace-message-config
title: A product message selects the active workspace, echoed in live updates and on the history read surface
proves: [DV-01, DV-08, CF-03, SV-09]
edge: [执行设备环境：已有空间 A，用户消息配置选择 B, 执行设备环境：配置删掉了当前空间，但 `active` 指向的空间还在]
---

English | [中文](workspace-message-config.zh.md)

## Given

The product opens a session subscription. The request configuration declares two workspaces, each with its own
path.

## When

1. The product submits messages selecting different active workspaces one after another, waiting for each
   execution to end.
2. The product deletes the current workspace and at the same time selects the other still-valid workspace, and
   runs a command from a relative working directory.
3. Compare the live snapshot after each execution ends with the snapshot obtained by reopening the history.

## Then

- After each message is read in, the live snapshot's `config_request_id` indicates the corresponding product
  request.
- After the old workspace is deleted, the command executes in the newly declared active workspace, and the
  manifest keeps only the valid declaration.
- Both the live snapshot and the snapshot obtained by reopening the history show the selected workspace's `id`,
  the current working directory and the workspace manifest declared by the configuration.

## Glossary

- **Active workspace** is determined by the effective configuration and the committed historical position facts.
- **Configuration-source confirmation** is indicated by `config_request_id`, saying with which request the
  configuration was read in.
