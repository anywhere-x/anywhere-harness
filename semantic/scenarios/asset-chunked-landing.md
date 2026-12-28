---
id: asset-chunked-landing
title: A skill directory larger than one request syncs by chunked append with visible progress, and nothing is published on failure
proves: [DV-14, DV-52, SW-05, SW-08, SV-13]
edge: [执行设备环境：资产包大于单次请求的帧上限]
---

English | [中文](asset-chunked-landing.zh.md)

## Given

The device holding the skill and the executing device are different, and both support chunked append. The skill directory holds a script with the execute bit, an empty directory and several resource files, together larger than one device request can carry. The skill's version path does not yet exist under the executing device's data root.

## When

1. The model calls the skill's `Skill` tool for the first time, and the tool card is watched during the sync.
2. Sync once more under a new version number, making the source device disconnect during one chunk read.
3. After a sync has completed, call the same skill again from a new session on another device.

## Then

- The skill directory is packed into one package and sent to the executing device in chunks by chunked append; the version manifest is counted into the package length and SHA-256, the device checks it, unpacks and publishes to the version path with one rename. The script keeps its execute bit, the empty directory exists and the resources are byte-for-byte equal (DV-14, SW-05, SW-08, DV-52).
- While the sync runs the live document has a `tool_progress` entry for this `Skill` call whose `percent` advances with each chunk by the transferred share, and the tool card shows that percentage; once the sync ends the engine removes the entry and the tool card is replaced by the committed result, showing no percentage (SV-13).
- A disconnect midway fails the call explicitly and releases both ends: the target's append is aborted and the source's snapshot is released through the source's own `asset.pack` abort, so neither device keeps an entry for the failed sync. The version path is not created and no half-finished directory exists; syncing again afterwards under the same version succeeds and publishes a complete copy (DV-14, DV-52).
- A sync that succeeds leaves nothing behind either: the target's entry is gone with its commit, and the source's snapshot is released once the commit has been answered, so every cross-device skill sync costs the source neither a private file nor a table entry (DV-52).
- The published copy is read directly from its version path by later sessions, without being transferred again (SW-04, DV-14).

## Glossary

- version path: `assets/skills/<name>/<version>/`, the one location of a same-name same-version copy; follows SW-04
- chunked append: the segmented mode that appends a byte sequence in chunks to a private temporary file on the device and publishes once after checking; follows DV-52
