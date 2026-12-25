---
id: windows-sandbox-policy
title: Windows commands explicitly allow reads, support several write roots and refuse write exclusions
proves: [DV-09, DV-10, DV-12, DV-41, PM-23]
edge: [执行设备环境：Windows 设备, 执行设备环境：Windows 多个可写目录及后续收窄, 执行设备环境：Windows 配置写拒绝子目录]
---

English | [中文](windows-sandbox-policy.zh.md)

## Given

The caller explicitly chooses the Windows write-restriction sandbox: commands get no extra read isolation, may
write only the several writable directories configured this time, and excluding a subdirectory inside a writable
directory is not supported. The file tools still apply the original read and sensitive-write decisions.

## When

1. The device reports the write-restriction mechanism and the complete downgrade capabilities; the agent
   configures two device directories as writable, and at the same time configures a read-deny directory.
2. The agent executes an ordinary command, then requests lifting the write-scope restriction.
3. Change the write allowance to the whole disk, keeping only the read denial, then execute the command.
4. Add a write-denied subdirectory, and execute a request carrying a sandbox policy and another request that
   explicitly requests a sandbox escape respectively. The permission rules allow the command.
5. The device declares `windows-acl-write`, omitting the capability field or reporting contradictory capabilities
   respectively.
6. Save the approval snapshot, switch the device's current capabilities, and resume the original call.

## Then

- The several write roots enter the same call plan, and the ordinary command runs in the write-restriction
  sandbox; the call basis keeps the read behaviour and the partial write restriction the device declares.
- The read denial forms no extra restriction for Windows commands and triggers no meaningless filling-in of
  directory facts; the file tools are not affected by this downgrade.
- An explicit sandbox escape is disposed of by the original approval rules. Once approved, the command executes
  with the host account's permissions, and the request carries a no-sandbox policy.
- With whole-disk writes and only a read denial, a Windows command does not put on the write-restriction sandbox.
- A restricted request with a write exclusion explicitly returns `DEVICE_UNSUPPORTED` before the target command
  starts. This limit still holds when the rules allow the command. Another request explicitly approved for no
  sandbox carries only the no-sandbox policy.
- A missing or self-contradictory Windows capability field MUST be refused; capabilities MUST NOT be filled in
  from the operating system or the description text.
- Approval recovery keeps the original device capability declaration and the approved sandbox policy. The device
  executes that policy by its current capabilities and returns the result.

## Glossary

- Write roots: the directories a command is explicitly approved to write this time; not the same as the current
  working directory or the device data root.
- Downgrade capabilities: the device explicitly declares that certain command restrictions do not hold; they MUST
  NOT be used to cancel the file tools' permissions.
