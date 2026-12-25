---
id: file-tool-real-paths
title: The six file tools share the real device path for the permission decision and restore the originally approved object
proves: [PM-02, PM-13, PM-21, PM-22, HK-04, D-06, T-23, DV-01, DV-02, DV-08, DV-16, EX-01, EX-02, EX-04, L-06, TL-13, TL-16]
edge: [工具与权限：Write 或 Edit 的普通参数经链接指向敏感目录, 工具与权限：Read 的普通参数经链接指向读拒绝目录, 工具与权限：List、Glob 或 Grep 的起点经链接指向读拒绝目录, 工具与权限：目标文件或父目录不存在, 工具与权限：目录工具没有填写可选 path, 工具与权限：工作目录本身是设备侧链接且规则使用工作目录边界, 工具与权限：宿主存在同名链接，远端路径并非该链接, 工具与权限：Windows 盘符、UNC、大小写或分隔符变化, 工具与权限：调用前钩子改写 path 或规则按相对参数匹配, 工具与权限：审批挂起后重建存储或更换当前空间与最新同名设备定义, 工具与权限：声明缺失、生产者或模式不匹配、历史设备缺失, 工具与权限：路径查询期间停止、失权或设备不可达]
---

English | [中文](file-tool-real-paths.zh.md)

## Given

Read, Write, Edit, List, Glob and Grep directly use the local device referenced by the current workspace; remote and Windows path interpretation is verified with a device port stand-in that declares real paths, and the device HTTP service is not started. The working directory and the deny directory are both temporary material, containing links with ordinary names that point to the deny directory or to a synthesised sensitive directory. The current configuration explicitly declares the device and the workspace; there is no real credential, business database or model.

## When

1. Execute a write and an edit on a link path, then execute a read, a listing, a glob search and a content search on the read-denied file or directory the link points to; separately execute a legal path, a default directory starting point and a target that does not exist.
2. For a permission that uses the working directory boundary, use respectively the working-directory link on the device, an ordinary remote directory and a same-named link on the host, and a Windows drive letter and UNC path; then use a permission that does not need the working directory boundary and record the device queries.
3. Rewrite the path with the pre-call hook, and check that the rule still matches the effective arguments and that the object of execution agrees with the device declaration; check the body, the attachment device and the file-change reference.
4. Release directly, approve by a person and review by AI respectively; after the approval suspends, rebuild the temporary store and the executor, change the latest workspace and the same-numbered device definition, then resume the approved call.
5. Remove or corrupt respectively the producer, the mode, the arguments, the needed working directory and the historical device definition of the single-path fact; separately cancel during the query, take away the execution right, or make the device fail.

## Then

- The argument object and the real object of the six tools always correspond to the same device declaration. A write to a sensitive real target hits the red line, and the read-denial check looks at the real file or the search starting point; a read-only annotation and an allow rule cannot override a stricter restriction.
- A single-path fact explicitly states the producer, the original read-write mode, the path argument, the device, the real path and the working-directory field. The same device is queried only when the working directory boundary is genuinely needed; when it is not needed the field is explicitly null, producing no extra query and no unrelated device dependency.
- A legal file, a target that does not exist and the default directory behaviour are kept; device links and Windows paths are interpreted by the device, and a same-named link on the host does not change the remote. The effective arguments are not rewritten backwards from the real path, Edit adds no read axis, and aligning a directory starting point does not pass itself off as recursive filtering.
- Human and AI approval both save and restore the original facts, using the historical device definition from before the dispatch row; the hook, the decision, the path query and the dispatch are not re-run. The attachment and the diff reference the same frozen device and real object, and CopyFile's two-end contract and the stable sub-request identity are kept.
- A missing or illegal fact, a missing historical device, cancellation and loss of the execution right all stop explicitly, do not fall back to the current directory or the latest device, and neither operate on the target nor fill in a late outcome. A device error keeps the original identity.

## Glossary

- **Single-path fact**: the arguments, mode, device and real path that FileTool explicitly produces and saves; for the definition see the file tool path design chapter.
- **Effective arguments**: the arguments after the pre-call hook has processed them and they have been validated, per HK-04.
