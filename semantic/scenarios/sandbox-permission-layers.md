---
id: sandbox-permission-layers
title: The decision for a command — whether this call has a sandbox policy to execute
proves: [PM-23]
edge: [工具与权限：有边界、有沙箱的设备上跑普通命令, 工具与权限：有边界、没有沙箱的设备上跑命令, 工具与权限：完全访问且没写 `deny`，设备没有沙箱, 工具与权限：有边界的设备上 `Bash` 申请脱箱，设备有沙箱, 工具与权限：有边界的设备上 `Bash` 申请脱箱，设备没有沙箱, 工具与权限：脱箱申请获批后的执行]
---

# The decision for a command — whether this call has a sandbox policy to execute

English | [中文](sandbox-permission-layers.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. One device has a sandbox, and the other reports none. The same ordinary command; the decision does not infer which paths it will touch from the command text.

## When

1. The permissions are bounded and the device has a sandbox: the decision is trusted, and the command runs strictly under the original policy in the sandbox. The sandbox generates its boundary from this permission's paths, and going out of bounds is refused by the system.
2. The same bounded permissions, and the device has no sandbox: the device explicitly refuses, and the engine relays the device's refusal result. Not changed into asking a person, and not re-dispatched.
3. Full access with no denial list written at all, and the device has no sandbox: the decision is trusted, no sandbox policy is carried, and the command executes as usual.
4. Bounded, the device has a sandbox, and the command requests an escape (the escape reason non-empty): the decision is unsure, and the escape reason is shown with the approval.
5. The same bounded permissions, the device has no sandbox, and an escape is requested: the decision is likewise unsure, entering the same approval. Whether the device has a sandbox takes no part in the approval precondition.
6. The escapes of step 4 and step 5 are both approved: both executions carry no sandbox policy and no sandbox path, and the two devices receive the same kind of policy.
7. An escape is requested when there is no boundary: the escape is meaningless, handled as an ordinary command, and does not enter approval.

## Then

- A command tool looks only at whether this call has a sandbox policy to execute; whether the device has a sandbox takes part only when a sandbox policy is to be executed.
- No sandbox policy executes as usual, and the result is returned per the Shell, the existing authorisations and the actual command result; a sandbox policy with a device that has no sandbox is a deterministic device refusal; a sandbox policy with a device that has a sandbox executes strictly under the original policy.
- The decision for a sandbox escape request is unsure, unrelated to whether the device has a sandbox. Once approved, this call carries no sandbox restriction.

## Glossary

- **Bounded** means the write scope is not the whole disk, or any denial list is not empty. There is no allow list for reads.
- **Sandbox escape** means the command arguments carry a non-empty escape reason, requesting this call without sandbox restriction.
- **No sandbox policy** means this call has no sandbox policy to execute: no boundary, or the escape for this call has been approved.
