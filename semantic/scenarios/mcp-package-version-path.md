---
id: mcp-package-version-path
title: An STDIO MCP package lands once at the version path, is used if present, and is moved only when missing
proves: [TL-34, DV-14]
edge: [工具与权限：程序包版本路径已存在, 工具与权限：程序包版本路径明确缺失, 工具与权限：package 的 version 为空串或非法路径段, 工具与权限：产品换程序包 version]
---

# An STDIO MCP package lands once at the version path, is used if present, and is moved only when missing

English | [中文](mcp-package-version-path.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

Session `s-mcp-pkg` has two devices: `dev-run` (the current executing device, data root `/data/run`) and
`dev-src` (the device the package is on). The product declares a STDIO source `pkg-tool` in the MCP
configuration: command `./server`, package
`package: {name: "fixture", device: "dev-src", path: "/packages/fixture", version: "rev-1"}`. `/packages/fixture`
contains an executable file `server` and an empty directory `empty`. The executing device's `assets/mcp/` is empty
at first.

The executing device promises STDIO MCP per DV-02 and accepts the launch directory the caller declares.

## When

1. The model calls a `pkg-tool` tool for the first time. The engine first asks the executing device about
   `/data/run/assets/mcp/fixture/rev-1`: it does not exist.
2. The engine has `dev-src` pack `/packages/fixture` and has `dev-run` land the package at the complete relative
   path `assets/mcp/fixture/rev-1` (the layout is declared by the engine, and the device recognises only relative
   paths); after obtaining the landing path it starts `./server` with it as the working directory and completes
   initialisation and the tool manifest.
3. Open a new session and call the same tool again with the same configuration. The engine asks about
   `assets/mcp/fixture/rev-1` again: this time it exists and is a directory.
4. The product hands the configuration down again with version changed to `rev-2`, and it is called again.
   `assets/mcp/fixture/rev-2` does not exist; after synchronisation the old directory `rev-1` is still there.
5. The product hands down configurations with version the empty string `""`, containing a path separator `rev/2`,
   and a lone dot `.` respectively, trying each once.
6. Inject a fault into the executing device's reply chain: the asset landing actually succeeds, but the returned
   path points at another directory. Call again (with a version not yet synchronised).
7. Put an ordinary file (not a directory) at the version path in advance, and call again.

## Then

- The first time: one asset packing on `dev-src`, one asset landing on `dev-run`, the landed asset's name is the
  complete relative path `assets/mcp/fixture/rev-1`, and the returned path is exactly
  `/data/run/assets/mcp/fixture/rev-1`; the program starts in this directory and the tool returns normally. The
  `package` in the launch arguments is `{name: "fixture", version: "rev-1"}`, without a hash of the package
  contents (TL-34).
- The second time (new session): no asset packing and no asset landing; the engine asks about the version path
  only once, then starts with the existing directory as the working directory. Every session and every node takes
  the same path, and the engine keeps no synchronisation record (TL-34).
- Changing the version: `fixture/rev-2` is synchronised once and used for launching; the `rev-1` directory is kept
  as is, and its contents are unchanged (TL-34, DV-14).
- An invalid version: refused while loading the configuration, this MCP source is recorded as
  `mcp_bad_declaration`, no query, move or launch request is sent to any device, and the other tools in the
  session are unaffected (TL-34).
- A landing receipt pointing at another path: the engine does not accept this receipt, and this call fails with
  `DEVICE_PROTOCOL_VIOLATION` without starting the program at that path (TL-34).
- The version path occupied by an ordinary file: this call fails with `NOT_A_DIRECTORY`, does not start with the
  file as the working directory, and does not overwrite it (TL-34).
- The landing receipt brings back the SHA-256 of the package bytes, and the engine uses it only to check whether
  this move is complete; it does not enter the launch authorisation or take part in instance matching (TL-34,
  TL-23).

## Glossary

- **Package**: the source device's program directory declared by `package` in the STDIO MCP configuration,
  moved to the running device by version path and then started (TL-34).
- **Version path**: the fixed location of the package copy under the running device's data root,
  `assets/mcp/<package-name>/<version>/`; used if present, synchronised only when it is explicitly missing
  (TL-34, DV-14).
- **Running device**: the device that actually starts the STDIO MCP program; its data root holds the package
  copy.
- **Synchronisation**: one process of packing the source device's program directory, transferring it to the
  running device and landing it at the version path.
