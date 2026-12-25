---
id: locator-background-registration
title: A background process started through a locator is registered under the referenced device's workspace
proves: [DV-01, BP-01, BP-02, BP-03]
edge: [执行设备环境：命令用 `cwd` 定位符选择活跃空间之外的设备并转入后台]
---

# A background process started through a locator is registered under the referenced device's workspace

English | [中文](locator-background-registration.zh.md)

## Given

The request configuration declares two devices: `dev-a` (referenced by the active workspace `ws-a`) and `dev-b` (referenced by workspace
`ws-b`). The agent's active workspace is `ws-a`, and the model sends the command to `dev-b` with the `cwd` locator
`file://dev-b/<absolute path>`; the foreground budget expires and it moves to the background
(DV-01, DV-18).

## When

1. The command moves to the background on `dev-b`; check the workspace and device fields of `tool.ended.background_process` and of the registration row.
2. Afterwards, when several devices share the same reference, start again and check the choice of the registered workspace.
3. While the active workspace still points at `ws-a`, read the log, stop the process, and let the waiter settle.

## Then

- The start declaration's and the registration row's workspace point at a workspace referencing `dev-b` (such as `ws-b`),
  not the active workspace `ws-a`: the registration row's device is resolved from the workspace column (BP-01); recording the active workspace
  would make later output reading, stopping and the waiter resolve to `dev-a` by `ws-a`, be refused as `DEVICE_NOT_FOUND`
  because the device id disagrees with the registration, and the outcome would never be waited out (BP-02).
- When several workspaces reference the same device, the registered workspace is one determined among them (the smallest id),
  independent of which workspace is active.
- While the active workspace is unchanged, log reading, stopping and waiter settlement all resolve back to `dev-b` by the registered workspace
  and work normally; after the stop it settles idempotently per BP-03 and writes one inbox notification.

## Glossary

- **Registered workspace**: the workspace id a background-process registration row saves; output reading, stopping and the waiter
  all resolve the device and embedded definition by it in that agent's currently effective configuration.
