---
id: sandbox-writable-scope
title: The sandbox's writable scope and forbidden zones: the writable scope comes from permissions, read and write bans come only from an explicit deny, child processes inherit, an approved sandbox escape means no sandbox policy
proves: [DV-10, DV-11, DV-12]
edge: [执行设备环境：命令里 `sh -c "… &"` 再起子进程, 执行设备环境：脱箱获批后的命令写凭据目录, 执行设备环境：文件原语的边界, 执行设备环境：路径里带引号或反斜杠的数据根]
---

# The sandbox's writable scope and forbidden zones: the writable scope comes from permissions, read and write bans come only from an explicit deny, child processes inherit, an approved sandbox escape means no sandbox policy

English | [中文](sandbox-writable-scope.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. Commands run on a sandbox device supporting read and write denials.
The product lists the test data root and the temporary directory in `paths.write.allow`, lists a test subdirectory under the data root in `paths.write.deny`, and lists `~/.ssh` under the isolated test home directory in `paths.read.deny`. `~/.ssh/id_rsa` is an ordinary test file readable by the system account.

## When

1. Read `~/.ssh/id_rsa` inside the sandbox. When the explicit read denial is in effect, the system refuses the read. Remove only this rule from `paths.read.deny`, then execute with the same device a command still carrying a sandbox policy; the test file is readable by the operating-system permissions (DV-10).
2. Read and write the test data root and write the temporary directory inside the sandbox. Writes at positions within the write-allow scope and not hitting an explicit denial succeed. Positions outside the write-allow scope, or the subdirectory named by `paths.write.deny` at the same time, are refused by the system (DV-10).
3. `sh -c "… &"` in the command starts another child process, and the child process inherits the same sandbox constraints (DV-11).
4. The model applies for a sandbox escape and it is approved. The command executes without a sandbox policy or sandbox paths and can write the test file outside the original scope by the operating-system permissions. Writing a sensitive path under the test home directory still MUST obey the PM-13 red-line approval, the explicit rule `deny` and the host authorisation (DV-12).
5. A data root with quotes or backslashes enters the sandbox configuration as a literal path, and the special characters are not interpreted as configuration syntax (DV-13).
6. The file primitives execute outside the command sandbox, and the file tool keeps deciding by its own path policy and the device's current authorisation (DV-11).

## Then

- The writable scope comes from this call's `paths.write.allow`, not a hard-coded device root plus temporary directory (DV-10).
- The explicit read denial comes from `paths.read.deny`. The explicit write denial comes from `paths.write.deny` and takes priority over a write allow (DV-10).
- An approved sandbox escape means no sandbox policy this time: no sandbox paths are carried, and the sandbox is not put back onto this call. The sandbox is kept only for
  an execution that has not been approved for a sandbox escape (DV-12).
- Inheritance makes "starting one more process" unable to escape the sandbox (DV-11); escaping keeps special characters out of the configuration
  (DV-13).

## Glossary

- **Sandbox escape**: a non-empty reason applies for no sandbox restrictions this time; once approved it executes without a sandbox policy.
