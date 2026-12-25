---
id: sandbox-explicit-deny-and-writable-roots
title: Inside the command sandbox: a synthetic .ssh is unreadable only under an explicit read denial, the writable scope comes only from the explicitly allowed data root and temporary directory, and an explicit write denial takes priority
proves: [DV-10]
edge: [执行设备环境：沙箱内读 `~/.ssh/id_rsa`, 执行设备环境：沙箱内读写数据根、写临时目录]
---

English | [中文](sandbox-explicit-deny-and-writable-roots.zh.md)

## Given

The local Rust device has verified Seatbelt. The test directory, the temporary directory and an isolated directory serving as the home directory are all inside the test fixture,
where `~/.ssh/id_rsa` is an ordinary test file readable by the system account, not a real credential. The data root and the temporary directory each have one
control directory outside them, likewise part of the fixture. Under the data root there is another test subdirectory that `paths.write.deny` will name.

## When

1. Start a command carrying a sandbox policy with the data root as the writable root, listing `~/.ssh` under the isolated home directory in `paths.read.deny`.
   The command reads `~/.ssh/id_rsa` and at the same time reads another unnamed test file under the home directory.
2. Remove only this rule from `paths.read.deny`, and execute the same command once more with the same device and the same data root.
3. With the data root as the writable root, the command writes inside the data root; then it tries to write to the control directory outside the data root.
4. Switch to the temporary directory as the writable root; the command writes inside the temporary directory, then tries to write to the data root.
5. List both the data root and the temporary directory as writable roots; the command writes once in each.
6. In steps 3 to 5, at the same time list that subdirectory under the data root in `paths.write.deny`, and the command tries to write inside that subdirectory.

## Then

- When the explicit read denial is in effect, reading `~/.ssh/id_rsa` inside the sandbox is refused by the system; the unnamed file under the same home directory is readable as usual,
  showing that what stops it is this explicit denial, not a path-resolution failure.
- After the explicit read denial is removed, the same test file is readable by the system-account permissions. The sandbox forbids the caller no extra reading of the credential directory.
- The writable scope is exactly the directories this `paths.write.allow` lists: with only the data root listed the temporary directory is not writable, with only the temporary directory listed the
  data root is not writable, and with both listed both are writable. The control directory not in the list is never writable.
- The subdirectory named by `paths.write.deny` is never writable, even though it lies inside this call's writable data root while the rest of the data root
  is writable as usual: an explicit write denial takes priority over a write allow.

## Glossary

- **Seatbelt**: the operating-system sandbox by which the device imposes path restrictions on commands on macOS.
- **Explicit read denial**: a path this call's permissions name in `paths.read.deny`.
- **Explicit write denial**: a path this call's permissions name in `paths.write.deny`.
