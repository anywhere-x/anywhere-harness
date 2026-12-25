---
id: sandbox-execution
title: A sandbox policy executes as the original policy, and no sandbox policy runs as usual; a device without a sandbox refuses explicitly; an approved sandbox escape carries no sandbox, and a host refusal still refuses
proves: [DV-09, DV-10, DV-11, DV-12, DV-13, PM-23]
edge: [执行设备环境：沙箱内 `cd /` 后写文件, 执行设备环境：沙箱内 `echo hi >/dev/null`, 执行设备环境：`sandbox-exec` / `bwrap` 不存在, 执行设备环境：请求不带沙箱策略（没有边界，或脱箱已获批）, 执行设备环境：请求带沙箱策略，设备没有沙箱, 执行设备环境：模型申请脱箱（`sandbox_escape_reason` 非空），设备有沙箱, 执行设备环境：模型申请脱箱（`sandbox_escape_reason` 非空），设备没有沙箱, 执行设备环境：脱箱获批后的命令写凭据目录, 执行设备环境：脱箱获批，但宿主 `allow_unsandboxed=false`, 执行设备环境：`paths.read.deny` 写了一个目录，沙箱里的命令去读它]
---

# A sandbox policy executes as the original policy, and no sandbox policy runs as usual; a device without a sandbox refuses explicitly; an approved sandbox escape carries no sandbox, and a host refusal still refuses

English | [中文](sandbox-execution.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The Linux x64 release verification MUST set
`ANYWHERE_TEST_REQUIRE_BUBBLEWRAP=1`, to prevent verifying only the failure report when the wrapper is missing or
namespaces are unavailable.

Machine A has a sandbox that supports read and write denials. Machine B cannot find the sandbox executor, or the
platform itself has no sandbox mechanism. The agent's current device can be switched. The permissions are bounded;
`paths.write.allow` sets the writable scope, and the product explicitly names one test directory each in
`paths.write.deny` and `paths.read.deny`. There is also a device C whose host explicitly refuses execution without
a sandbox at launch.

## When

1. The engine queries machine A's capabilities: it self-reports the sandbox mechanism and a one-sentence reason.
2. The model runs an ordinary command: the permissions are bounded, there is no sandbox escape request, so this
   carries a sandbox policy. The decision is trusted, and the command enters the sandbox through the wrapper entry
   and executes strictly under the original policy. First switch to the root directory and then write a file; it
   is refused by the system. The writable scope is the directories after `paths.write.allow` is expanded, plus the
   safe device nodes `/dev/null` and `/dev/tty`. `echo hi >/dev/null` runs to completion; an ordinary file outside
   the writable scope cannot be written.
3. A directory within the write-allowed scope is also named by `paths.write.deny`. When the command writes into it
   it is refused by the system, because the explicit write denial takes precedence over the write allowance.
4. A directory is written into the read-deny list, and the command reads it: it cannot be read, refused by the
   system. Another unnamed directory next to it can be read. `echo` runs to completion.
5. The command reads and writes a directory within the writable scope: normal.
6. The model starts a background process, and the process tries to write outside the writable scope: refused the
   same way. The background process and the foreground command go through the same wrapper entry; a child process
   started within the command cannot escape either.
7. Change the permissions to full access with no write-deny list: there are no boundaries, and the engine hands
   down a request carrying no sandbox policy and no sandbox paths. The decision is trusted, and the command
   executes as usual without a sandbox. Run the same command on machine B with the same permissions: the request
   the engine hands down is identical, and machine B executes as usual without looking at whether it has a
   sandbox.
8. After restoring the bounded permissions, the model requests a sandbox escape with a non-empty reason. The
   decision is unsure, and the reason is shown with the approval. Switch to machine B and make a new sandbox
   escape request with the same permissions; it likewise enters approval.
9. A person approves the sandbox escape requests on machine A and machine B separately. Both devices receive the
   same no-sandbox policy, the requests carry no sandbox paths, and the original session's `paths.read.deny` and
   `paths.write.deny` are no longer the sandbox input for this call. When the operating-system permissions allow
   it, the command can write the test file outside the original writable scope. Writing a sensitive path still
   MUST obey the PM-13 red-line approval, the explicit rule `deny` and the host authorisation.
10. On machine C request a sandbox escape for the same command separately and get it approved. Machine C returns a
    permission refusal, and the command is not executed.
11. Switch to machine B without requesting a sandbox escape: the capability report says there is no sandbox, with
    the reason. A command carrying a sandbox policy is explicitly refused by the device; this is a trustworthy
    device result with the certainty not executed; the engine relays it as is, does not turn it into asking a
    person, and does not re-dispatch.

## Then

- The capability report is truthful: where there is a mechanism it reports the mechanism and the reason; where
  probing fails or the platform has no mechanism it reports no sandbox with the reason.
- A command ends up in exactly three kinds by the policy finally handed down. No sandbox policy: the device
  executes as usual whether or not it has a sandbox, and the result is handed back by the Shell and the actual
  command result. A sandbox policy and the device has a sandbox: it runs strictly under the original policy in the
  sandbox. A sandbox policy and the device has no sandbox: the device refuses explicitly, does not turn it into an
  approval, and does not fall back and re-dispatch.
- Machine A's sandbox allows writing the directories after `paths.write.allow` is expanded and the safe device
  nodes `/dev/null` and `/dev/tty`. Ordinary files outside the scope cannot be written. A path named by
  `paths.write.deny` cannot be written even when it falls within the write-allowed scope.
- The sandbox's read-denied paths come only from `paths.read.deny`. Unnamed paths are read as usual by
  operating-system permissions, and there is no read-allow list.
- Background processes and child processes are under the same constraints.
- A sandbox escape approval does not look at whether the device has a sandbox; once approved, this call carries
  no sandbox policy, and the sandbox is not put back onto this call.
- An approval does not bypass the host authorisation: when the host explicitly refuses execution without a
  sandbox, the approved command is still refused.
- Paths are escaped before entering the sandbox configuration, and a device root with quotes or backslashes
  produces no new syntax.

## Glossary

- **Wrapper entry**: the only entry on the device that wraps a command into the sandbox, shared by foreground
  commands and background processes.
- **No sandbox policy**: a request carrying no path sandbox: there are no boundaries, or the sandbox escape for
  this call has been approved. Whether the device has a sandbox takes no part.
- **Sandbox policy**: a request carrying a path sandbox: there are boundaries and no approved sandbox escape.
  A device that has a sandbox executes under the original policy; one that has not refuses explicitly.
- **Host authorisation**: the authorisation the host declares at device launch, for example whether execution
  without a sandbox is allowed. It is independent of engine approval, and an approved sandbox escape does not
  bypass it.
- **Sandbox escape**: a non-empty escape reason requests executing this call without the sandbox restriction.
  When there are boundaries the decision is unsure, and whether the device has a sandbox takes no part.
