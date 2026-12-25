---
id: asset-write-interruption-preserves-copies
title: After an asset write fails or a process is interrupted, the original copy is intact and a retry works
proves: [DV-14]
edge: [执行设备环境：资产落地时写文件失败或进程中断]
---

English | [中文](asset-write-interruption-preserves-copies.zh.md)

## Given

A real Rust device has published one complete skill copy (version `v1`) in a temporary data root through local private IPC. The next lawful asset package declares the new version `v2` and contains a body and a larger attached file.

## When

1. Set a single-file write cap on the standalone device process. Submit the larger `v2` asset package so that the file system returns an error while writing the attached file, and check the publishing directory and the original copy.
2. Set the same cap on another standalone device process so that the operating system terminates that process when the attached-file write exceeds the limit. Confirm that the process returned no receipt, then check the original copy and the unfinished staging directory.
3. Start a device process without that cap, resubmit the same `v2` package, and check the returned copy.

## Then

- After receiving the write error, the device returns a failure, cleans up this staging directory, and the publishing directory still holds only the original copy.
- When the device process exits midway, the publishing directory still holds only the original copy. If the device had no time to clean up, the remaining content is confined to this operation's private staging directory. The body, attached-file and manifest bytes of the original copy stay unchanged.
- The retry publishes a complete copy at the `v2` path, with body, attached files and manifest all agreeing with the lawful package, and the original copy is still complete.

## Glossary

- **Staging directory**: the private directory the device writes content into before an asset is published.
