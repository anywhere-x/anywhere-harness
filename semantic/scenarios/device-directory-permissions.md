---
id: device-directory-permissions
title: Device directory authorisation takes effect on its own, and a subagent cannot widen it again
proves: [PM-21, PM-23, PM-25, PM-26, DV-02]
edge: []
---

# Device directory authorisation takes effect on its own, and a subagent cannot widen it again

English | [中文](device-directory-permissions.zh.md)

## Given

The session is bound to two devices, both with a download directory; the product adds a download-directory write permission for the first device only, and the second keeps the workspace scope.

## When

1. The devices declare the download directory from their own native directory settings, and the path may be redirected and differ from the engine host's directory.
2. The two devices write to the download directory respectively, and the decision reads each device's own device-scoped permission. The command's sandbox boundary uses the directory facts of the same call.
3. The main agent dispatches a subagent allowed only the workspace source directory, and the subagent writes to the download directory; the parent agent's download-directory permission MUST NOT be restored through a device increment.
4. A cross-device copy checks the source read and the target write respectively. A missing directory produces no extra permission, and when a directory an explicit deny rule needs cannot be resolved, the call is denied.
5. The device directory declaration is changed while a call waits for approval, and after resumption the directory and permission facts of the original dispatch are still used.

## Then

- Device selection is never mixed up, and the second device MUST NOT borrow the first device's directory permission.
- After a subagent is explicitly narrowed it keeps its boundary, and the directory configuration MUST NOT widen it again; the parent's deny list is not lost.
- The file tools, copy, command sandbox and approval resumption use consistent device directory facts; a sandbox policy with a device that has no sandbox is still refused.

## Glossary

- **Directory facts**: the directory purpose, status and real location declared by the executing device.
- **Device-scoped permission**: a full-path permission that targets only one stable device id.
