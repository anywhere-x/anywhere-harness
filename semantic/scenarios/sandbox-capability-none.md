---
id: sandbox-capability-none
title: When the device has no sandbox — no sandbox policy executes as usual, a sandbox policy is refused by the device, and an escape request still goes to approval
proves: [PM-21, PM-23]
edge: [工具与权限：有边界、没有沙箱的设备上跑命令, 工具与权限：有边界、没有沙箱，命令命中规则 `allow`, 工具与权限：完全访问且没写 `deny`，设备没有沙箱, 工具与权限：有边界、有沙箱的设备上跑普通命令, 工具与权限：有边界的设备上 `Bash` 申请脱箱，设备有沙箱, 工具与权限：有边界的设备上 `Bash` 申请脱箱，设备没有沙箱, 工具与权限：脱箱申请获批后的执行]
---

# When the device has no sandbox — no sandbox policy executes as usual, a sandbox policy is refused by the device, and an escape request still goes to approval

English | [中文](sandbox-capability-none.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. This device reports that it has no sandbox, with a reason. Another device reports that it has a sandbox. The same ordinary command and the same bounded permissions are put on the two devices for comparison.

## When

1. The permissions are bounded, the device has no sandbox, and no escape is requested: the engine sends down a restricted policy, and the device explicitly refuses to execute and returns the reason. This call is not turned into an approval; the engine relays the device's refusal as is, and does not re-dispatch.
2. The same command also hits an `allow` rule: still refused. `allow` overrides unsure, but does not override deny.
3. Full access with no denial list written at all, and the device has no sandbox: the decision is trusted, no sandbox policy is carried, and the command executes as usual. Whether the device has a sandbox takes no part.
4. Switch to the device that has a sandbox, and run an ordinary command under the same bounded permissions: the decision is trusted, and the command runs strictly under the original policy in the sandbox.
5. The permissions are bounded, the device has no sandbox, and the model requests a sandbox escape (the escape reason non-empty): the decision is unsure, and the escape reason is shown with the approval. Whether the device has a sandbox takes no part in the approval precondition, and this request enters the same approval as on a device with a sandbox.
6. The person approves the escape of step 5: at execution no sandbox policy is carried, nor any sandbox path, and the command executes as usual. The result is returned per the Shell, the existing authorisations and the actual command result.
7. The same scenario switches to the device that has a sandbox, requests an escape and is approved: at execution likewise no sandbox policy is carried. The approved command receives exactly the same policy on both devices.
8. The device has no sandbox and the host's `allow_unsandboxed` is false: after the escape is approved the device still refuses, because host authorisation is an independent authorisation boundary, and approval does not bypass it.

## Then

- A command has only three outcomes: no sandbox policy executes as usual, without looking at whether the device has a sandbox; a sandbox policy with a device that has no sandbox is explicitly refused by the device, a trusted device result, turned into neither approval nor a fallback re-dispatch; a sandbox policy with a device that has a sandbox runs strictly under the original policy in the sandbox.
- A rule `allow` cannot rescue the cell "a sandbox policy with a device that has no sandbox".
- The approval of a sandbox escape request does not look at whether the device has a sandbox. After approval both devices receive the same kind of policy: no sandbox, and no sandbox paths.
- Host authorisation, a rule `deny` and red-line approval are independent boundaries, and an approved escape does not bypass them.

## Glossary

- **Bounded** means the write scope is not the whole disk, or any denial list is not empty. There is no allow list for reads.
- **Sandbox escape** means the command arguments carry a non-empty escape reason, requesting this call without sandbox restriction.
- **No sandbox policy** means this call has no sandbox policy to execute: no boundary, or the escape for this call has been approved.
