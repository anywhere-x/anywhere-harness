---
id: asset-concurrent-independent-copies
title: Two independent device processes publish same-named assets concurrently; the same version is reused, different versions are each complete
proves: [DV-14]
edge: [执行设备环境：多节点或多进程并发落地同名资产]
---

English | [中文](asset-concurrent-independent-copies.zh.md)

## Given

Two independent Rust device processes receive landing requests through their own local private IPC and use the same isolated temporary data root. That data root already holds one complete skill copy (version `v1`).

## When

1. The two processes' requests start at the same time, publishing byte-identical asset packages for the same skill to the version path `v2`.
2. Start again at the same time, publishing for the same skill asset packages whose body, attached-file names and content all differ, to the version paths `v3` and `v4` respectively.
3. On receiving each successful receipt, read the directory it points at. After each round, read the original copy and all copies obtained earlier once more.

## Then

- In the first round both requests succeed and hand back the same `v2` path; that directory's body, attached files and manifest agree with the submitted package, and there is exactly one `v2` copy under the data root.
- In the second round `v3` and `v4` each publish a complete copy, their content agreeing with their own request.
- After the later publications, the body, attached files and manifest bytes of the original copy and the previously published copies stay as they were. The final publishing directory holds exactly four copies: `v1`, `v2`, `v3` and `v4`.

## Glossary

- **Copy**: the complete directory the device returns after one asset landing succeeds.
- **Version path**: the asset's last-segment directory declared by the caller; the same name and version MUST mean the same content, guaranteed by the producer.
