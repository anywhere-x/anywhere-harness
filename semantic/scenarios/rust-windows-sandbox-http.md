---
id: rust-windows-sandbox-http
title: Direct HTTP on Windows starts a restricted command per the host authorisation
proves: [DV-09, DV-10, DV-11, DV-16, DV-28, DV-32, DV-34, DV-41]
---

English | [中文](rust-windows-sandbox-http.zh.md)

## Given

In a Windows NTFS temporary directory, start the loopback HTTP listener of a real Rust Device. The host enables the run device and forbids bare execution. Separate directories are used for this write authorisation and for the control.

## When

1. Passively read capabilities using valid device credentials. Write the same-named file with a create-new request and with an ordinary `file.write` respectively, checking the content and ACL. After reading capabilities, send a command with no sandbox policy.
2. Read the Windows sandbox declaration with an explicit probe. Authorise only this write root and the device's private temporary directory, and send a command writing in turn to the approved directory and the control directory.
3. Using the same write scope, open a restricted PowerShell interactive terminal and send input. The terminal tries an out-of-bounds write, leaves the PIDs of itself and its child process in the approved directory, then waits for the next input. After confirming both processes are alive, close the terminal over HTTP.
4. Open another restricted terminal, output more data than the retained window, write an end marker and exit normally. Request snapshots from offset 0 and from an evicted offset respectively.

## Then

- The passive capability query returns Windows and PowerShell syntax, and the unverified sandbox is still `none`. The create-new request returns `FILE_CONFLICT`, keeping the original file. The ordinary `file.write` updates the content and keeps the target ACL. The passive query after the file operations still shows the sandbox as `none`.
- The unsandboxed command returns `PERMISSION_DENIED` and `not_executed`, and the marker file is not created.
- The explicit probe returns `windows-acl-write` and the partial-write-restriction capability. The command can write to the approved root, and the write to the control directory fails with a non-zero exit code.
- The interactive terminal still obeys the write scope after receiving input. The close receipt confirms the terminal has closed, and in the Windows process table both PowerShell and its child process have exited.
- The snapshot returns `gap`, a continuous 1 MiB of tail bytes and a normal exit status. The two snapshots keep the same tail data, the byte offsets correspond to the actual length, and the tail contains the end marker.
