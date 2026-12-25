---
id: skill-loading-boundaries
title: Skill descriptions, directories and caches always correspond to the actual executing device
proves: [SW-01, SW-02, SW-03, SW-04, SW-05, SW-06, EX-04]
edge: [工具与权限：已同步技能后切换执行设备, 工具与权限：副本读取返回 PATH_NOT_FOUND]
---

English | [中文](skill-loading-boundaries.zh.md)

## Given

The product declares each skill's name, purpose description, source device, directory and version. The main agent and the subagent each have their own skill list; the skill body carries script paths that need a relative directory to be usable. The executing device and the source device are independent of each other.

## When

1. Load the configuration, and read the system prompts the main agent and the subagent receive respectively.
2. Read the skill on the source device, then read the same skill on another executing device.
3. Switch to a third executing device, and read the same version of the skill again.
4. Delete the version-copy directory on the current executing device, with the device explicitly returning `PATH_NOT_FOUND`, and read again.
5. Make the original directory missing, a cache read return another device error, and the copy still missing after a re-sync respectively, then read the skill.

## Then

- The system prompt keeps the skill purpose descriptions the product declared, and the subagent receives only the descriptions of its own list; there is no skill body or runtime backfill.
- Every successful model result contains at the same time the complete skill body, the actual directory and the device, from which relative scripts can be located.
- After switching devices, read or sync on the new device by version path, without reading the old device's directory; when the same version path already exists on the same device, it is not transferred again.
- Only when the version copy is explicitly missing is it re-synced once; on success the landing directory and the body are returned.
- A missing original directory, another device error and still missing after a re-sync keep the device error identity and do not keep retrying.

## Glossary

- Skill purpose description: the description the product declares with the skill list for the model to choose a skill by.
- Synced copy: the skill directory moved from the source device into the executing device's data directory.
