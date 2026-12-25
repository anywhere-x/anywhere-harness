---
id: asset-atomic-publication
title: Multi-node asset sync allows repeated transfers; a same-named same-version asset has exactly one complete copy
proves: [DV-04, DV-14, SW-04, SW-05, SW-08]
edge: [执行设备环境：多节点或多进程并发落地同名资产, 执行设备环境：资产落地时写文件失败或进程中断, 执行设备环境：资产包截断或条目路径冲突]
---

English | [中文](asset-atomic-publication.zh.md)

## Given

Several independent adapter processes share one temporary data root and call the local device primitives directly.
An agent is using the complete skill copy returned by a successful sync.

## When

1. Several independent processes sync a same-named skill to the same version path at the same time, with byte-identical content.
2. After success, keep reading the directory each sync returned, and read the original copy again.
3. A new sync is made to hit a disk write failure midway, then retried; another sync has the device process killed midway, then the process is restarted and the sync is redone.
4. Submit a truncated asset package, an out-of-bounds path, duplicate entries and a file/directory conflict respectively, and finally submit a legal package.
5. Try to sync with a device that supports only the old protocol version.

## Then

- Every successful response points only to a complete directory; the body, the attached files and the manifest belong to the same input, and there is no mixed copy.
- When the same version path is landed concurrently, exactly one complete copy is published successfully, the other requests reuse that copy and return the same path; a copy in use does not change because of other syncs; repeated transfer and repeated landing are allowed.
- A write failure cleans up this temporary directory and does not modify an existing copy; a temporary directory left behind by a dead process is not reused as a successful copy, and the retry yields a complete copy.
- An illegal package fails with INVALID_ARGUMENT, publishes no copy and affects no existing copy; a legal package still syncs normally.
- An old-protocol device is refused with DEVICE_PROTOCOL_TOO_OLD; the atomic-publication guarantee is verified directly by the device primitive and is not implemented again per transport.

## Glossary

- **Atomic publication**: once the files and the manifest in the private directory are all complete, one rename makes the copy usable; when the target already exists, the existing directory is reused.
- **Version path**: the asset's last-segment directory declared by the caller; the same name and version MUST mean the same content, guaranteed by the producer.
