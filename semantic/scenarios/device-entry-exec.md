---
id: device-entry-exec
title: Product commands: timeout and truncation are truthful, a missing capability sends no request, the sandbox is explicitly decided by the product
proves: [DO-09, DO-10, DO-11]
edge: [服务接口：调用方再次明确发送相同编号的 `exec`, 服务接口：命令跑过 `timeout_ms`, 服务接口：命令输出 5 MiB, 服务接口：产品用 `exec` 写数据根外的文件、读 `~/.ssh`, 服务接口：设备没有 shell 能力]
---

# Product commands: timeout and truncation are truthful, a missing capability sends no request, the sandbox is explicitly decided by the product

English | [中文](device-entry-exec.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product key identifies the caller `admin`. The device HTTP transport takes no part in these command-semantics tests.

## When

1. `exec` (`echo hi`): hands back `exit_code: 0`, `output: "hi\n"`,
   `truncated: false`, `timed_out: false`.
2. `exec` (`sleep 10`, `timeout_ms: 500`): the device ends the command, handing back
   `timed_out: true` — HTTP 200, a truthful result, not a rejection.
3. `exec` (a command outputting 5 MiB): hands back the first 1 MiB and `truncated: true`.
4. `exec` (`timeout_ms: 700000`): exceeding the cap of 600000, rejected as
   `INVALID_ARGUMENT`; a missing `request_id` or `command` is likewise rejected.
5. `exec` against a `no-shell` device: rejected as `DEVICE_UNSUPPORTED`, the request not sent
   — the error code says "the device lacks this capability", not an error on the device.
6. `exec "echo x > /outside.txt"` (outside the device root) and `exec "cat ~/.ssh/id_ed25519"`:
   both run as usual — the product executes commands on the person's own machine on the person's behalf, this request delivers no sandbox
   policy, and not applying a sandbox is the product's explicit choice (DO-10). Whether it can write and whether it can read is answered by the operating
   system's own file permissions.
7. `exec "pwd"` with `cwd`: the command runs in that directory, the same when the directory is outside the device root — the path is only
   resolved, not bounded; when the directory does not exist the command does not execute, and the failure comes from the process-start step.
8. The same `exec` explicitly delivered again (same `request_id`): the call id is deterministically derived from the caller and the `request_id`, and the device may still execute again. The entry stores no request result and does not automatically retry a side effect of unknown result.
9. A request explicitly carrying `apply_sandbox: true` and `sandbox_paths`: the command executes in the declared sandbox,
   an out-of-bounds write is rejected by the sandbox; a sandbox mechanism requested that the device capability report does not support fails explicitly,
   not pretending to have executed in isolation (DO-10). A request without `apply_sandbox` runs bare as in step 6.

## Then

- Timeout and truncation are part of the result: seeing `timed_out` / `truncated` the product knows
  what happened, with no need to guess from an error code (DO-09).
- The capability gate comes before the request: with no shell reported, no request is sent (DO-09, DV-02).
- The product's commands carry no agent permissions; whether to sandbox is a policy result the product explicitly delivers per request,
   and without it execution is by a person's native permissions in a terminal (DO-10).
- The deterministic derivation of the call id is used only to pair this request with its response; when the caller explicitly sends the same `request_id` again it is still a brand-new operation, taking a device sample again and preparing a new ticket and a new deadline, with no execution deduplication or cross-request content-conflict judgement (DO-11, EX-02).
