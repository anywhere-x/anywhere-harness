---
id: engine-local-runtime
title: EngineHost Local uses the trusted private Runtime and real capabilities to enter the unified device gate
proves: [CF-13, DV-20, DV-26, DV-28, DV-30, DV-32]
---

English | [中文](engine-local-runtime.zh.md)

## Given

The isolated Engine has initialised the deployment identity and verified the product JWT. Production mode has no
legacy switch. A trusted launch declares only one private profile absolute directory and the complete scope, and
a device request declares only the data root; the published profile provider comes from the npm platform package `@anywhere-x/device-<os>-<cpu>`.

## When

1. Start with no trusted Runtime configured, with the provider unavailable, and with a private profile normally
   configured; try a Local file operation.
2. Through a complete Local request execute a file write and a read, resend the same write request, try to access
   a file outside the scope, then revoke the Local capability and resend.
3. Close the Runtime the Engine owns and restart with the same profile; replace the borrowed Runtime instance and
   obtain the adapter for the same device definition again.
4. Use a borrowed binding to start an isolated background job, close a borrowed adapter and the Engine, then
   observe the job from the still-valid Runtime, and finally stop it explicitly.
5. After turning the Local deployment switch off, try to call; after turning it on, forbid IP network connections
   and execute local commands and STDIO MCP messages.

## Then

- When the trusted binding is missing, Local reports unsupported explicitly; when the provider is unavailable and
  there is a launch configuration, a clear ConfigError, with no Native or checkout fallback.
- The real Local goes through the DeviceDispatcher, the device scope and the non-serialisable capability; the
  device does not create profile directories, identity files, lock files or databases, and does not keep request
  history. A duplicate delivery may execute again, and operations out of scope and after revocation are both
  refused.
- The stable device identity is kept, and the instance identity changes after a restart; the cache distinguishes
  Runtime instances and real capabilities, and MUST NOT borrow an old adapter by the same device definition or
  host_binding_id.
- The Engine closes only the owner it built itself, and a borrowed binding is not destroyed. Closing a borrowed
  observation adapter or the Engine does not end the shared Runtime's job; only an explicit termination ends it.
- The Engine is a native binary and declares no interpreter or Node extension of its own: a terminal on the
  local machine is a capability of the device executor (a POSIX PTY or a Windows pseudoconsole), reached
  through the Device like every other local operation, not through any extension the Engine declares.
- Local means only the host the Engine is on and is not an alias for a remote deployment to access a desktop
  device; it contains no real user data, processes or credentials.
- When the Local switch is off it refuses even if a trusted Runtime exists; when it is on, commands and MCP go
  only through the local unified gate, initiate no IP network connections, and do not depend on a product
  listener.

## Glossary

- Private profile: the reference to the Runtime control object in the host configuration, not a space the device
  actively writes files to.
- Borrowed binding: a dispatcher and capability control object whose lifecycle is owned by an external host and
  only consumed by the Engine.
