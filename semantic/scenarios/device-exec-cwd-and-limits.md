---
id: device-exec-cwd-and-limits
title: exec_shell's working directory and output cap: no boundary decision, truncation reported truthfully
proves: [DV-17]
edge: [执行设备环境：`exec_shell` 的 `cwd` 是一个不存在的目录]
---

# exec_shell's working directory and output cap: no boundary decision, truncation reported truthfully

English | [中文](device-exec-cwd-and-limits.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service.
The device root is a temporary directory; it already contains a subdirectory `sub/`.

## When

1. `exec_shell("pwd", cwd="sub")`: the command runs inside `sub`, and the output is its absolute path.
2. `exec_shell("pwd")` without `cwd`: the default is the device root, and the output is the device root.
3. `exec_shell("pwd", cwd="../elsewhere")`: `cwd` is resolved as usual into that absolute path,
   and the command runs there — the path is only resolved, not boundary-checked. When the directory does not exist the command is not executed, and the failure comes from
   the process-start step.
4. `exec_shell("head -c 5242880 /dev/zero | tr '\\0' 'x'")`: the output is 5 MiB;
   when the caller passes `max_output_bytes` as 1 MiB, the first 1 MiB and
   `truncated: true` are handed back — the cap is passed in by the caller, and beyond it the beginning is kept.
5. `read_process_log(process_id, offset, max_bytes)`: hands back `data`,
   `next_offset` (byte position) and `exited` (the process has exited and the output has been read to the end);
   continuing the read with `next_offset` yields the subsequent content, neither repeated nor missing.

## Then

- `cwd` and the file primitives go through the same path resolution (DV-17, DV-16): only the landing spot is computed, no boundary is decided.
- Output-cap truncation is a truthful result: `truncated: true` tells the caller there is more;
  it is not an error (DV-17).
- The return shape of `read_process_log` carries byte positions: continuing a read relies on `next_offset`,
  not on the caller counting itself (DV-17).
