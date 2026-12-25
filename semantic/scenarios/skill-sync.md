---
id: skill-sync
title: Skill sync - manifest loading, transfer by version path, offline fails only that one skill
proves: [SW-01, SW-02, SW-03, SW-04, SW-05, SW-06, SW-07, SW-08, DV-14, PM-21, PM-22, PM-23, PM-24]
edge: [工具与权限：`skills` 里缺 name / device / path, 工具与权限：device 不在生效配置的设备清单里, 工具与权限：清单里两个同名技能, 工具与权限：path 在设备上不存在 / SKILL.md 缺失, 工具与权限：技能所在空间就是当前空间, 工具与权限：同版本第二次调用, 工具与权限：version 换了值, 工具与权限：没写 version 的技能, 工具与权限：version 为空串或含路径分隔符等非法字符, 工具与权限：技能所在设备离线, 工具与权限：子代理定义省略 skills 或声明 "all", 工具与权限：模型想执行技能里的脚本, 工具与权限：技能路径命中代理文件读写拒绝或执行设备没有命令沙箱, 工具与权限：Skill 命中显式工具权限规则, 工具与权限：技能所需的设备操作被拒绝, 工具与权限：另一代理或会话已发布同版本副本]
---

# Skill sync - manifest loading, transfer by version path, offline fails only that one skill

English | [中文](skill-sync.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

Session `s-skill` has two devices: `dev-cur` (the current executing device) and `dev-src` (the device
where the skill is). The product's configuration delivers the skill list: `publish-ppt` at
`/skills/publish-ppt` on `dev-src` (version `v3`); `local-doc` is local on `dev-cur`.

## When

1. Configuration loading: try once each an entry missing `device`, an entry whose device is not in the effective configuration's device list,
   two same-named entries, and an entry whose version is an empty string or contains `/` — all are rejected at loading time,
   reporting the field position (SW-01).
2. The system prompt contains only the skill index (`<available-skills>` XML: one
   `<skill name="…">` element per skill, with the escaped description inside the element); the body does not enter the system prompt;
   with an empty list there is no skill section (SW-02).
3. The model calls `Skill(publish-ppt)` for the first time: the version path
   `assets/skills/publish-ppt/v3/` does not exist → `dev-src` packages the asset and
   `dev-cur` lands the asset at that path (the package carries the engine-generated version manifest, the SW-08 primitive, DV-14),
   and returns the `SKILL.md` body and the landing path (SW-03). Put the target device's data root inside the session workspace, and verify direct loading, loading after approval and reading again respectively (SW-05).
4. A second call of the same version: the version path already exists, nothing is re-transferred, and the body is read directly from that path
   (SW-04). Separately dispatch a subagent and a new session to read the same skill: they likewise hit the
   same path directly, without transferring again (SW-04 reuse across agents and sessions).
5. The product changes the version to `v4` and delivers it: the `v4` path does not exist, and the whole directory syncs to the new path;
   the `v3` directory is kept as is (SW-04). A skill with no version written syncs once to the `v-default` path
   and is reused from then on (SW-01 default version).
6. `Skill(local-doc)`: the skill's workspace is the current workspace, so nothing is copied and the original directory is read directly
   (SW-03).
7. With `dev-src` offline, call `Skill(publish-ppt)` again (the version has been changed to a path that does not exist):
   this call fails with `DEVICE_UNREACHABLE` carrying the reason, and the other skills and other tools are not
   affected (SW-07).
8. Dispatch a subagent whose definition does not declare `skills`: its configuration has no skill section, and the main agent's
   list is not visible to it (SW-06).
9. The model runs the script inside the skill through an ordinary tool such as `Bash`; observe each tool's permissions and sandbox policy.
10. Restore the source device connection, and redo the loading while the executing device provides no command sandbox. Point the default `paths.read.deny` at the cross-device skill source. Point the `read.deny` of the executing device's `permission.device_paths` at the same-device skill's original directory and the asset directory, `write.deny` at the asset directory, and let `write.allow` cover only the workspace. Keep the product's device authorisation and the device account's actual read-write permissions, and call in turn a same-device Skill, a cross-device Skill (using a new version) and a Skill whose same version already exists. Try to read and write that copy through the ordinary file tools, then request a `Bash` carrying a sandbox policy.
11. Keeping the above path policies, configure an `allow`, a `deny` and an `ask` matching `Skill` respectively while the person is present and the attitude is cautious. Approve and deny the `ask` respectively, and observe the adjudication and the device actions.
12. Make the product's device authorisation refuse the source packaging, and separately make the device account unable to write the target asset directory, then initiate a cross-device Skill with a new version.

## Then

- Loading rejection happens at the configuration validation stage, stating which field is missing, which entry is a duplicate name and which version is illegal (SW-01).
- Copies are located by version path: if the path exists it is read directly, and it is synced once only when explicitly missing; a same-named landing reuses the existing copy. No sync record is kept, and any agent, session and node reuses the same path (SW-04, DV-14).
- The synced copy is in the product-managed data directory, and it can be published and reused even when the data root overlaps the workspace. A version change publishes a new path, and the old version's directory is kept. Ordinary file tools still resolve relative paths against the current working directory (SW-04, SW-05).
- Offline fails only that one call and that one skill, with the error code `DEVICE_UNREACHABLE` (SW-07).
- A subagent's skill list looks only at its own agent definition (SW-06).
- When the agent's path policy hits, or the executing device lacks a command sandbox, Skill can still read the same-device original directory, package across devices and publish a complete copy, and read the copy body when the version path already exists. When an ordinary file tool later accesses the same copy it is bound by the explicit path denials. Bash is adjudicated as usual and executes the required sandbox policy. When the device lacks the required sandbox it returns a deterministic refusal (SW-03, PM-22, PM-23).
- An explicit `allow` goes through the ordinary tool adjudication and is released, `deny` denies, and `ask` suspends for approval. Skill content is read, packaged or landed only after the adjudication releases. On a denial no copy is published (SW-03, PM-21, PM-24).
- When the product's device authorisation refuses the source packaging or the device account cannot write the target asset directory, Skill fails and keeps the failure reason, published copies are unaffected, and no half-finished path is returned (SW-03, DV-14).

## Glossary

- **Skill sync**: moving the skill directory as a whole from the device it is on to the version path in the executing device's data directory;
  whether to transfer is judged by whether that path exists (SW-04).
- **Version path**: `assets/skills/<name>/<version>/`, the only location of a same-name same-version copy (SW-04).
- **Data directory**: `assets/` under the data root (DV-20), the landing location
  outside the session workspace (DV-14).
