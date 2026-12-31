import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync,
  realpathSync, rmSync, statSync, symlinkSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { stageNativeArtifacts } from "./stage-native-artifacts.mjs";
import { cargoVersionReply, isCargoVersionProbe } from "./with-cargo.mjs";

const protocol = JSON.parse(readFileSync(new URL("../packages/device-protocol/contracts/manifest.json", import.meta.url)));
// Pairing is decided by the three versions alone (DV-26): they are all a manifest states for the protocol.
const pairing = { protocol_version: protocol.protocol_version, local_ipc_version: protocol.local_ipc_version,
  reverse_ipc_version: protocol.reverse_ipc_version };
const versionFields = ["protocol_version", "local_ipc_version", "reverse_ipc_version"];
// The digest fields a contract manifest used to carry: a manifest that states either is refused.
const digestFields = ["contract_digest", "local_frame_digest"];
const engineVersion = "4.2.1";
const deviceVersion = "5.0.0-beta.1";
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

// Cargo is named with its `.exe` on Windows, exactly as the staging script resolves it.
const CARGO = process.platform === "win32" ? "cargo.exe" : "cargo";

function mockCargo(t, beforeReturn = () => {}) {
  const packages = [
    { id: "device", version: deviceVersion, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
    { id: "engine", version: engineVersion, targets: [{ kind: ["bin"], name: "anywhere-engine" }] },
  ];
  t.mock.method(childProcess, "spawnSync", (command, args) => {
    if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
    assert.equal(command, CARGO);
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    beforeReturn();
    return { status: 0, stdout: JSON.stringify({ packages, workspace_members: ["device", "engine"] }) };
  });
}

function paths(t) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "native stage test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const engine = join(root, "engine");
  const device = join(root, "device");
  const stage = join(root, "stage");
  for (const directory of [engine, device, stage]) mkdirSync(directory);
  return { root, engine, device, stage };
}

function args({ engine, device, stage }, ...extra) {
  return ["--engine-dir", engine, "--device-dir", device, "--staging-dir", stage, ...extra];
}

function fixture(platform, arch, variant = {}) {
  if (platform === "darwin") {
    const bytes = Buffer.alloc(128);
    bytes.writeUInt32LE(0xfeedfacf, 0);
    bytes.writeUInt32LE(arch === "arm64" ? 0x0100000c : 0x01000007, 4);
    bytes.writeUInt32LE(variant.fileType ?? 2, 12);
    bytes.writeUInt32LE(2, 16);
    bytes.writeUInt32LE(48, 20);
    bytes.writeUInt32LE(0x32, 32); // LC_BUILD_VERSION
    bytes.writeUInt32LE(24, 36);
    bytes.writeUInt32LE(variant.applePlatform ?? 1, 40);
    bytes.writeUInt32LE(0x80000028, 56); // LC_MAIN
    bytes.writeUInt32LE(24, 60);
    bytes.writeBigUInt64LE(80n, 64);
    return bytes;
  }
  if (platform === "linux") {
    const bytes = Buffer.alloc(128);
    bytes.set([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1, variant.osAbi ?? 0]);
    bytes.writeUInt16LE(variant.fileType ?? 3, 16); // ET_DYN for PIE
    bytes.writeUInt16LE(arch === "arm64" ? 183 : 62, 18);
    bytes.writeUInt32LE(1, 20);
    bytes.writeBigUInt64LE(variant.entry ?? 0x400078n, 24);
    bytes.writeBigUInt64LE(64n, 32);
    bytes.writeUInt16LE(64, 52);
    bytes.writeUInt16LE(56, 54);
    bytes.writeUInt16LE(1, 56);
    bytes.writeUInt32LE(1, 64); // PT_LOAD
    bytes.writeUInt32LE(5, 68); // PF_R | PF_X
    bytes.writeBigUInt64LE(0x400000n, 80);
    bytes.writeBigUInt64LE(0x400000n, 88);
    bytes.writeBigUInt64LE(128n, 96);
    bytes.writeBigUInt64LE(128n, 104);
    bytes.writeBigUInt64LE(4096n, 112);
    return bytes;
  }
  const offset = 4096;
  const section = offset + 24 + 112;
  const data = section + 40;
  const bytes = Buffer.alloc(data + 1);
  bytes.write("MZ", 0);
  bytes.writeUInt32LE(variant.peOffset ?? offset, 0x3c);
  bytes.write("PE\0\0", offset);
  bytes.writeUInt16LE(arch === "arm64" ? 0xaa64 : 0x8664, offset + 4);
  bytes.writeUInt16LE(1, offset + 6);
  bytes.writeUInt16LE(112, offset + 20);
  bytes.writeUInt16LE(variant.characteristics ?? 2, offset + 22);
  bytes.writeUInt16LE(0x20b, offset + 24); // PE32+
  bytes.writeUInt32LE(variant.peEntry ?? 0x1000, offset + 24 + 16);
  bytes.writeUInt16LE(3, offset + 24 + 68);
  bytes.write(".text", section);
  bytes.writeUInt32LE(2, section + 8); // VirtualSize includes a zero-filled byte.
  bytes.writeUInt32LE(0x1000, section + 12);
  bytes.writeUInt32LE(1, section + 16);
  bytes.writeUInt32LE(data, section + 20);
  bytes.writeUInt32LE(variant.sectionFlags ?? 0x60000020, section + 36); // readable executable code
  return bytes;
}

function putArtifacts(dirs, platform, engine, device = engine, mode = 0o751) {
  const extension = platform === "win32" ? ".exe" : "";
  const engineName = `anywhere-engine${extension}`;
  const deviceName = `anywhere-device${extension}`;
  writeFileSync(join(dirs.engine, engineName), engine);
  writeFileSync(join(dirs.device, deviceName), device);
  chmodSync(join(dirs.engine, engineName), mode);
  chmodSync(join(dirs.device, deviceName), mode);
  return { engineName, deviceName };
}

for (const [platform, arch, target] of [
  ["darwin", "arm64", "aarch64-apple-darwin"],
  ["darwin", "x64", "x86_64-apple-darwin"],
  ["linux", "arm64", "aarch64-unknown-linux-gnu"],
  ["linux", "x64", "x86_64-unknown-linux-musl"],
  ["win32", "arm64", "aarch64-pc-windows-msvc"],
  ["win32", "x64", "x86_64-pc-windows-gnu"],
]) {
  test(`stages ${platform}/${arch} using binary bytes and workspace metadata`, (t) => {
    mockCargo(t);
    const dirs = paths(t);
    const engine = fixture(platform, arch, { fileType: platform === "linux" ? 2 : undefined });
    const device = fixture(platform, arch);
    device[device.length - 1] = 1;
    const mode = platform === "win32" ? 0o640 : 0o751;
    const { engineName, deviceName } = putArtifacts(dirs, platform, engine, device, mode);
    // Exercise both explicit triple checking and platform inference independent of process.platform/arch.
    stageNativeArtifacts(args(dirs, ...(arch === "x64" ? ["--target", target] : [])));

    assert.deepEqual(readdirSync(dirs.stage).sort(), ["bin", "manifest.json"]);
    assert.deepEqual(readdirSync(join(dirs.stage, "bin")).sort(), [deviceName, engineName]);
    assert.deepEqual(JSON.parse(readFileSync(join(dirs.stage, "manifest.json"))), {
      schema_version: 1, platform, arch,
      engine: { path: `bin/${engineName}`, version: engineVersion, sha256: digest(engine) },
      device: { path: `bin/${deviceName}`, version: deviceVersion, sha256: digest(device) },
      device_protocol: pairing,
    });
    for (const [name, bytes] of [[engineName, engine], [deviceName, device]]) {
      const output = join(dirs.stage, "bin", name);
      assert.deepEqual(readFileSync(output), bytes);
      if (process.platform !== "win32") assert.equal(statSync(output).mode & 0o777, mode);
    }
    assert.throws(() => stageNativeArtifacts(args(dirs)), /empty/);
    assert.deepEqual(readFileSync(join(dirs.stage, "bin", engineName)), engine);
  });
}

for (const [name, platform, device, expected] of [
  ["shell script", "darwin", Buffer.from("#!/bin/sh\nexit 0\n"), /native executable/],
  ["fat Mach-O", "darwin", Buffer.from("cafebabe00000001", "hex"), /native executable/],
  ["truncated Mach-O", "darwin", fixture("darwin", "arm64").subarray(0, 24), /truncated/],
  ["Mach-O dylib", "darwin", fixture("darwin", "arm64", { fileType: 6 }), /Mach-O/],
  ["iOS Mach-O", "darwin", fixture("darwin", "arm64", { applePlatform: 2 }), /macOS/],
  ["ELF without entry point", "linux", fixture("linux", "arm64", { entry: 0n }), /ELF/],
  ["ELF with foreign OS ABI", "linux", fixture("linux", "arm64", { osAbi: 9 }), /ELF/],
  ["PE with invalid header offset", "win32", fixture("win32", "arm64", { peOffset: 0xffffffff }), /truncated/],
  ["PE DLL", "win32", fixture("win32", "arm64", { characteristics: 0x2002 }), /PE/],
  ["PE entry point in zero-filled section data", "win32", fixture("win32", "arm64", { peEntry: 0x1001 }), /PE entry point.*executable file data/],
  ["PE entry point in a non-executable section", "win32", fixture("win32", "arm64", { sectionFlags: 0x40000040 }), /PE entry point.*executable file data/],
  ["PE without .exe suffix", "darwin", fixture("win32", "arm64"), /suffix/],
  ["different architecture", "darwin", fixture("darwin", "x64"), /same platform and architecture/],
  ["different platform", "darwin", fixture("linux", "arm64"), /same platform and architecture/],
]) {
  test(`rejects ${name} before writing`, (t) => {
    mockCargo(t);
    const dirs = paths(t);
    putArtifacts(dirs, platform, fixture(platform, "arm64"), device);
    assert.throws(() => stageNativeArtifacts(args(dirs)), expected);
    assert.deepEqual(readdirSync(dirs.stage), []);
  });
}

test("checks the Cargo target against the header and rejects unsupported triples", (t) => {
  mockCargo(t);
  const dirs = paths(t);
  putArtifacts(dirs, "linux", fixture("linux", "arm64"));
  assert.throws(() => stageNativeArtifacts(args(dirs, "--target", "x86_64-unknown-linux-gnu")), /target.*linux\/x64/);
  assert.throws(() => stageNativeArtifacts(args(dirs, "--target", "aarch64-linux-android")), /unsupported Cargo target/i);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("fails closed on missing, ambiguous, or non-executable inputs", (t) => {
  mockCargo(t);
  const dirs = paths(t);
  const bytes = fixture("darwin", "arm64");
  assert.throws(() => stageNativeArtifacts(args(dirs)), /missing.*anywhere-engine/i);
  putArtifacts(dirs, "darwin", bytes, bytes, 0o644);
  if (process.platform !== "win32") {
    assert.throws(() => stageNativeArtifacts(args(dirs)), /execute permission/);
    putArtifacts(dirs, "darwin", bytes);
  }
  writeFileSync(join(dirs.engine, "anywhere-engine.exe"), fixture("win32", "arm64"));
  assert.throws(() => stageNativeArtifacts(args(dirs)), /ambiguous.*anywhere-engine/i);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("refuses symlinked artifacts, directories, and ancestors", (t) => {
  mockCargo(t);
  const dirs = paths(t);
  const bytes = fixture("darwin", "arm64");
  putArtifacts(dirs, "darwin", bytes);
  const alias = join(dirs.root, "alias");
  symlinkSync(dirs.root, alias, "junction");
  assert.throws(() => stageNativeArtifacts(args({ ...dirs, engine: join(alias, "engine") })), /symlink/);
  assert.throws(() => stageNativeArtifacts(args({ ...dirs, stage: join(alias, "stage") })), /symlink/);

  const linkDir = join(dirs.root, "link-source");
  mkdirSync(linkDir);
  const linkedBin = join(linkDir, "anywhere-device");
  if (process.platform === "win32") symlinkSync(dirs.device, linkedBin, "junction");
  else symlinkSync(join(dirs.device, "anywhere-device"), linkedBin);
  assert.throws(() => stageNativeArtifacts(args({ ...dirs, device: linkDir })), /symlink/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("requires unique explicit directories and never creates the staging root", (t) => {
  const dirs = paths(t);
  assert.throws(() => stageNativeArtifacts(args(dirs, "--staging-dir", dirs.stage)), /duplicate/);
  assert.throws(() => stageNativeArtifacts(args({ ...dirs, engine: "" })), /--engine-dir/);
  const missing = join(dirs.root, "absent");
  assert.throws(() => stageNativeArtifacts(args({ ...dirs, stage: missing })), /ENOENT/);
  assert.equal(existsSync(missing), false);
});

test("leaves an existing manifest and its directory unchanged", (t) => {
  const dirs = paths(t);
  const manifest = join(dirs.stage, "manifest.json");
  writeFileSync(manifest, "existing manifest\n");
  assert.throws(() => stageNativeArtifacts(args(dirs)), /empty/);
  assert.deepEqual(readdirSync(dirs.stage), ["manifest.json"]);
  assert.equal(readFileSync(manifest, "utf8"), "existing manifest\n");
});

test("preserves a competing entry created during validation", (t) => {
  const dirs = paths(t);
  const existing = join(dirs.stage, "bin");
  mockCargo(t, () => writeFileSync(existing, "other writer\n"));
  putArtifacts(dirs, "darwin", fixture("darwin", "arm64"));
  assert.throws(() => stageNativeArtifacts(args(dirs)), /empty|EEXIST/);
  assert.deepEqual(readdirSync(dirs.stage), ["bin"]);
  assert.equal(readFileSync(existing, "utf8"), "other writer\n");
});

test("rolls back the staging files if a source changes during the copy", (t) => {
  const dirs = paths(t);
  putArtifacts(dirs, "darwin", fixture("darwin", "arm64"));
  mockCargo(t, () => writeFileSync(join(dirs.device, "anywhere-device"), Buffer.alloc(0)));
  assert.throws(() => stageNativeArtifacts(args(dirs)), /source changed during staging/);
  assert.deepEqual(readdirSync(dirs.stage), []);
  assert.deepEqual(readFileSync(join(dirs.engine, "anywhere-engine")), fixture("darwin", "arm64"));
});

test("uses a failing CLI exit status for invalid arguments", () => {
  const script = new URL("./stage-native-artifacts.mjs", import.meta.url);
  const result = childProcess.spawnSync(process.execPath, ["--", fileURLToPath(script)], { encoding: "utf8" });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /Usage: .*stage-native-artifacts/);
});

// ---- explicit single-Device mode ------------------------------------------------------------
// The Device is the only artifact. Everything that guarded the two-artifact path still applies
// (header, suffix, execute bit, symlink, atomic write); the target must be stated because no
// second executable remains to cross-check it, and version + protocol come from one source root.

function putDevice(dirs, platform, arch, bytes, mode = 0o751) {
  const name = `anywhere-device${platform === "win32" ? ".exe" : ""}`;
  writeFileSync(join(dirs.device, name), bytes);
  chmodSync(join(dirs.device, name), mode);
  return name;
}

/** A second source root whose version and protocol are independent of the live tree's. */
function otherRoot(t, { protocol: contract = protocol, version = deviceVersion } = {}) {
  const source = mkdtempSync(join(realpathSync(tmpdir()), "native stage source-"));
  t.after(() => rmSync(source, { recursive: true, force: true }));
  mkdirSync(join(source, "packages", "device-protocol", "contracts"), { recursive: true });
  writeFileSync(join(source, "packages", "device-protocol", "contracts", "manifest.json"), JSON.stringify(contract));
  mkdirSync(join(source, "packages", "engine"), { recursive: true });
  return { source, version };
}

/** cargo metadata is answered from the workspace the script asked about (options.cwd). */
function mockCargoPerRoot(t, versions) {
  t.mock.method(childProcess, "spawnSync", (command, args, options) => {
    if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
    assert.equal(command, CARGO);
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    const version = versions.get(realpathSync(options.cwd)) ?? versions.get(options.cwd);
    assert.ok(version, `cargo metadata was asked about an unexpected workspace: ${options.cwd}`);
    return { status: 0, stdout: JSON.stringify({
      packages: [
        { id: "device", version, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
        // Deliberately no engine package: a Device-only workspace is enough for this mode.
      ],
      workspace_members: ["device"],
    }) };
  });
}

const liveWorkspace = fileURLToPath(new URL("../packages/engine", import.meta.url));
const repoRoot = fileURLToPath(new URL("..", import.meta.url));

for (const [platform, arch, target, name] of [
  ["darwin", "arm64", "aarch64-apple-darwin", "anywhere-device"],
  ["linux", "x64", "x86_64-unknown-linux-gnu", "anywhere-device"],
  ["win32", "arm64", "aarch64-pc-windows-msvc", "anywhere-device.exe"],
]) {
  test(`--device-only stages ${platform}/${arch} as a Device-only v1 manifest from a named source root`, (t) => {
    const other = otherRoot(t, { version: "9.8.7-hotfix.1" });
    const dirs = paths(t);
    mockCargoPerRoot(t, new Map([[join(other.source, "packages", "engine"), "9.8.7-hotfix.1"], [liveWorkspace, deviceVersion]]));
    const bytes = fixture(platform, arch, platform === "linux" ? { fileType: 3 } : {});
    const deviceName = putDevice(dirs, platform, arch, bytes);

    stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage, "--target", target,
      "--engine-root", other.source]);

    // No engine was required, none is listed, and no engine file exists in the staging directory.
    assert.deepEqual(readdirSync(dirs.stage).sort(), ["bin", "manifest.json"]);
    assert.deepEqual(readdirSync(join(dirs.stage, "bin")), [deviceName]);
    const manifest = JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8"));
    assert.deepEqual(manifest, {
      schema_version: 1, platform, arch,
      device: { path: `bin/${deviceName}`, version: "9.8.7-hotfix.1", sha256: digest(bytes) },
      device_protocol: pairing,
    });
    assert.equal("engine" in manifest, false);
    assert.deepEqual(readFileSync(join(dirs.stage, "bin", deviceName)), bytes);
    if (process.platform !== "win32") assert.equal(statSync(join(dirs.stage, "bin", deviceName)).mode & 0o777, 0o751);
  });
}

test("--device-only reads version and protocol from the live tree when no source root is named", (t) => {
  const dirs = paths(t);
  const asked = [];
  mockCargoPerRoot(t, new Map([[liveWorkspace, deviceVersion]]));
  t.mock.method(childProcess, "spawnSync", (command, args, options) => {
    if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
    asked.push(options.cwd);
    assert.equal(realpathSync(options.cwd), realpathSync(liveWorkspace));
    return { status: 0, stdout: JSON.stringify({ packages: [
      { id: "device", version: deviceVersion, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
    ], workspace_members: ["device"] }) };
  });
  putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage, "--target", "aarch64-apple-darwin"]);
  assert.deepEqual(asked, [liveWorkspace]);
  const manifest = JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8"));
  assert.deepEqual(manifest.device_protocol, pairing);
  assert.equal(manifest.device.version, deviceVersion);
});

for (const field of versionFields) {
  test(`--device-only refuses a source root whose ${field} differs from the script's own tree, and writes nothing`, (t) => {
    // Only this one version differs, so the test isolates the comparison against the live tree's contract.
    const other = otherRoot(t, { protocol: { ...protocol, [field]: protocol[field] + 1 } });
    const dirs = paths(t);
    let metadataAsked = 0;
    mockCargoPerRoot(t, new Map([]));
    // The probe is not a metadata read; only metadata is counted.
    t.mock.method(childProcess, "spawnSync", (_command, args) => {
      if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
      metadataAsked += 1;
      return { status: 1, stdout: "" };
    });
    putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));

    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", other.source]),
    /--engine-root's device-protocol contract differs from this script's tree/);
    // Refused before the executable was even opened: no verified manifest, no bytes, no metadata read.
    assert.deepEqual(readdirSync(dirs.stage), []);
    assert.equal(metadataAsked, 0);
  });
}

test("--device-only refuses a source root without a well-formed contract, and a missing workspace", (t) => {
  const dirs = paths(t);
  putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  // A version that is not a positive integer is no version: the selected root's contract is not a contract.
  for (const [field, value] of [["protocol_version", "11"], ["local_ipc_version", 0]]) {
    const malformed = otherRoot(t, { protocol: { ...protocol, [field]: value } });
    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", malformed.source]),
    new RegExp(`Invalid device-protocol contract manifest: ${field}`), `${field} = ${JSON.stringify(value)}`);
    assert.deepEqual(readdirSync(dirs.stage), []);
  }
  // A root without the contract file at all.
  const empty = mkdtempSync(join(realpathSync(tmpdir()), "native stage source-"));
  t.after(() => rmSync(empty, { recursive: true, force: true }));
  assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin", "--engine-root", empty]), /ENOENT/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("--device-only requires an explicit target and rejects one the executable's header contradicts", (t) => {
  const dirs = paths(t);
  mockCargoPerRoot(t, new Map([[liveWorkspace, deviceVersion]]));
  putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage]),
    /--device-only requires --target/);
  assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
    "--target", "x86_64-unknown-linux-gnu"]), /Cargo target requires linux\/x64, found darwin\/arm64/);
  assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
    "--target", "aarch64-linux-android"]), /Unsupported Cargo target/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("--device-only and --engine-dir are mutually exclusive; the two-artifact default still requires the engine", (t) => {
  mockCargo(t);
  const dirs = paths(t);
  putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  putArtifacts(dirs, "darwin", fixture("darwin", "arm64"), fixture("darwin", "arm64"));
  assert.throws(() => stageNativeArtifacts(["--device-only", "--engine-dir", dirs.engine, "--device-dir", dirs.device,
    "--staging-dir", dirs.stage, "--target", "aarch64-apple-darwin"]), /--device-only cannot be combined with --engine-dir/);
  assert.deepEqual(readdirSync(dirs.stage), []);
  // Without the flag nothing changed: a missing engine is still the failure it always was.
  const only = paths(t);
  putDevice(only, "darwin", "arm64", fixture("darwin", "arm64"));
  // Without the flag nothing changed: the engine directory is still required, and naming an
  // empty one still fails on the missing engine exactly as before.
  assert.throws(() => stageNativeArtifacts(["--device-dir", only.device, "--staging-dir", only.stage]), /--engine-dir is required/);
  // paths() created an empty engine directory; an empty one is exactly the "missing engine" case.
  assert.throws(() => stageNativeArtifacts(["--engine-dir", only.engine, "--device-dir", only.device, "--staging-dir", only.stage,
    "--target", "aarch64-apple-darwin"]), /missing.*anywhere-engine/i);
  assert.deepEqual(readdirSync(only.stage), []);
});

test("the two-artifact mode refuses an engine source override instead of silently reading the live tree", (t) => {
  mockCargo(t);
  const dirs = paths(t);
  const other = otherRoot(t);
  const bytes = fixture("darwin", "arm64");
  putArtifacts(dirs, "darwin", bytes, bytes);
  assert.throws(() => stageNativeArtifacts(["--engine-dir", dirs.engine, "--device-dir", dirs.device,
    "--staging-dir", dirs.stage, "--engine-root", other.source]), /--engine-root requires --device-only/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("--device-only keeps the shared guards: no execute bit, a symlinked executable, a non-empty staging directory", (t) => {
  mockCargoPerRoot(t, new Map([[liveWorkspace, deviceVersion]]));
  const dirs = paths(t);
  const bytes = fixture("darwin", "arm64");
  // The execute bit and the symlink refusal are POSIX guards; on Windows the same test still
  // exercises the platform-independent refusal of a non-empty staging directory below.
  if (process.platform !== "win32") {
    putDevice(dirs, "darwin", "arm64", bytes, 0o644);
    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin"]), /execute permission/);
    assert.deepEqual(readdirSync(dirs.stage), []);
    rmSync(join(dirs.device, "anywhere-device"));
    const elsewhere = join(dirs.root, "real-device");
    writeFileSync(elsewhere, bytes, { mode: 0o755 });
    symlinkSync(elsewhere, join(dirs.device, "anywhere-device"));
    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin"]), /must not be a symlink/);
    assert.deepEqual(readdirSync(dirs.stage), []);
  } else {
    putDevice(dirs, "darwin", "arm64", bytes);
  }
  writeFileSync(join(dirs.stage, "occupied"), "");
  assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin"]), /--staging-dir must be empty/);
  assert.deepEqual(readdirSync(dirs.stage), ["occupied"]);
});

// ---- pairing is decided by the three versions alone (DV-26) ---------------------------------
// A contract manifest states the three versions and an operation count, nothing else: a digest in
// it would be a second authority for one decision. A source root that states another version, or
// any digest, is refused before anything is written, and so is one that cannot state both
// versions. No Mach-O/ELF/PE header carries a protocol version (there is nothing in one that
// names it), so the manifest a package ships with is the only witness of it.

/** A staging source root whose contract states the given fields (defaults: the live three). */
function contractRoot(t, overrides = {}, { drop = [] } = {}) {
  const source = mkdtempSync(join(realpathSync(tmpdir()), "native stage contract-"));
  t.after(() => rmSync(source, { recursive: true, force: true }));
  mkdirSync(join(source, "packages", "device-protocol", "contracts"), { recursive: true });
  mkdirSync(join(source, "packages", "engine"), { recursive: true });
  const document = {
    protocol_version: protocol.protocol_version, operation_count: protocol.operation_count,
    local_ipc_version: protocol.local_ipc_version,
    reverse_ipc_version: protocol.reverse_ipc_version,
    ...overrides,
  };
  for (const key of drop) delete document[key];
  writeFileSync(join(source, "packages", "device-protocol", "contracts", "manifest.json"), JSON.stringify(document));
  return source;
}

for (const key of digestFields) {
  test(`--device-only refuses a source root whose contract states ${key}, and writes nothing`, (t) => {
    const dirs = paths(t);
    mockCargoPerRoot(t, new Map([]));
    // The probe succeeds so that the failure under test is cargo metadata's, not a missing cargo.
    t.mock.method(childProcess, "spawnSync", (_command, args) => (isCargoVersionProbe(args) ? { status: 0, stdout: cargoVersionReply(repoRoot) } : { status: 1, stdout: "" }));
    putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
    // Both versions are the live ones: the digest's presence alone is what the manifest may not state.
    const source = contractRoot(t, { [key]: "a".repeat(64) });
    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", source]),
    /states more than its versions and operation count: pairing is by version/);
    assert.deepEqual(readdirSync(dirs.stage), []);
  });
}

for (const missing of versionFields) {
  test(`refuses a contract that omits ${missing} instead of staging a manifest without it`, (t) => {
    const dirs = paths(t);
    putDevice(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
    const source = contractRoot(t, {}, { drop: [missing] });
    assert.throws(() => stageNativeArtifacts(["--device-only", "--device-dir", dirs.device, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", source]),
    new RegExp(`Invalid device-protocol contract manifest: ${missing}`));
    assert.deepEqual(readdirSync(dirs.stage), []);
  });
}

// ---- --engine-only: the exact mirror of --device-only, for the Engine platform package ----

/** cargo metadata for an Engine-only workspace: deliberately no device package. */
function mockEngineOnlyCargo(t, version = engineVersion) {
  t.mock.method(childProcess, "spawnSync", (command, args) => {
    if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
    assert.equal(command, CARGO);
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    return { status: 0, stdout: JSON.stringify({
      packages: [{ id: "engine", version, targets: [{ kind: ["bin"], name: "anywhere-engine" }] }],
      workspace_members: ["engine"],
    }) };
  });
}

function putEngine(dirs, platform, arch, bytes, mode = 0o751) {
  const name = `anywhere-engine${platform === "win32" ? ".exe" : ""}`;
  writeFileSync(join(dirs.engine, name), bytes);
  chmodSync(join(dirs.engine, name), mode);
  return name;
}

for (const [platform, arch, target] of [
  ["darwin", "arm64", "aarch64-apple-darwin"], ["darwin", "x64", "x86_64-apple-darwin"],
  ["linux", "x64", "x86_64-unknown-linux-gnu"], ["win32", "arm64", "aarch64-pc-windows-msvc"],
]) {
  test(`--engine-only stages ${platform}/${arch} as an Engine-only v1 manifest and asks for no Device`, (t) => {
    mockEngineOnlyCargo(t);
    const dirs = paths(t);
    // The Device directory is left empty on purpose: this mode must never look at it.
    const bytes = fixture(platform, arch, platform === "linux" ? { fileType: 3 } : {});
    const engineName = putEngine(dirs, platform, arch, bytes);

    stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage, "--target", target]);

    assert.deepEqual(readdirSync(dirs.stage).sort(), ["bin", "manifest.json"]);
    assert.deepEqual(readdirSync(join(dirs.stage, "bin")), [engineName]);
    const manifest = JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8"));
    assert.deepEqual(manifest, {
      schema_version: 1, platform, arch,
      engine: { path: `bin/${engineName}`, version: engineVersion, sha256: digest(bytes) },
      device_protocol: pairing,
    });
    // The manifest carries the Engine entry only: no Device is staged, claimed or looked for.
    assert.equal("device" in manifest, false);
    assert.deepEqual(readdirSync(dirs.device), []);
    assert.deepEqual(readFileSync(join(dirs.stage, "bin", engineName)), bytes);
  });
}

test("--engine-only refuses to run without --target or without --engine-dir, and writes nothing", (t) => {
  mockEngineOnlyCargo(t);
  const dirs = paths(t);
  putEngine(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage]),
    /--engine-only requires --target <Cargo triple>/);
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--staging-dir", dirs.stage, "--target", "aarch64-apple-darwin"]),
    /--engine-dir is required/);
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin", "--device-dir", dirs.device]), /--engine-only cannot be combined with --device-dir/);
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--device-only", "--engine-dir", dirs.engine, "--device-dir", dirs.device,
    "--staging-dir", dirs.stage, "--target", "aarch64-apple-darwin"]), /--device-only and --engine-only cannot be combined/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("--engine-only refuses an Engine whose header declares another target than --target", (t) => {
  mockEngineOnlyCargo(t);
  const dirs = paths(t);
  // A genuine darwin/arm64 executable, asked for as darwin/x64.
  putEngine(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
    "--target", "x86_64-apple-darwin"]),
  /anywhere-engine: Cargo target requires darwin\/x64, found darwin\/arm64/);
  assert.deepEqual(readdirSync(dirs.stage), []);
});

test("--engine-only keeps the shared guards: no execute bit, a non-native file, a non-empty staging directory", (t) => {
  if (process.platform === "win32") return;
  mockEngineOnlyCargo(t);
  const dirs = paths(t);
  putEngine(dirs, "darwin", "arm64", fixture("darwin", "arm64"), 0o644);
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin"]), /source must have execute permission/);
  assert.deepEqual(readdirSync(dirs.stage), []);
  putEngine(dirs, "darwin", "arm64", Buffer.from("not an executable"));
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin"]), /expected a native executable/);
  putEngine(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
  writeFileSync(join(dirs.stage, "occupied"), "");
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
    "--target", "aarch64-apple-darwin"]), /--staging-dir must be empty/);
  assert.deepEqual(readdirSync(dirs.stage), ["occupied"]);
});

for (const field of versionFields) {
  test(`--engine-only reads version and protocol from --engine-root, and refuses a root whose ${field} differs`, (t) => {
    const dirs = paths(t);
    putEngine(dirs, "darwin", "arm64", fixture("darwin", "arm64"));
    // A root with the same contract but another Engine version: that version is what the manifest states.
    const same = otherRoot(t);
    t.mock.method(childProcess, "spawnSync", (command, args, options) => {
      if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
      assert.equal(command, CARGO);
      const version = realpathSync(options.cwd) === realpathSync(join(same.source, "packages", "engine")) ? "9.8.7-hotfix.1" : engineVersion;
      return { status: 0, stdout: JSON.stringify({
        packages: [{ id: "engine", version, targets: [{ kind: ["bin"], name: "anywhere-engine" }] }], workspace_members: ["engine"] }) };
    });
    stageNativeArtifacts(["--engine-only", "--engine-dir", dirs.engine, "--staging-dir", dirs.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", same.source]);
    assert.equal(JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8")).engine.version, "9.8.7-hotfix.1");
    // A root carrying a contract with this other version is refused before anything is written.
    const other = otherRoot(t, { protocol: { ...protocol, [field]: protocol[field] + 1 } });
    const second = paths(t);
    putEngine(second, "darwin", "arm64", fixture("darwin", "arm64"));
    assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", second.engine, "--staging-dir", second.stage,
      "--target", "aarch64-apple-darwin", "--engine-root", other.source]),
    /--engine-root's device-protocol contract differs from this script's tree/);
    assert.deepEqual(readdirSync(second.stage), []);
  });
}

// ---- the glibc floor is read from the executable (RT-11) ------------------------------
// @scenario linux-glibc-floor@395a2cf38cea17f3
//
// The product's install script promises a Linux host has glibc 2.28 or newer. A Linux executable
// names the glibc it needs as `GLIBC_<version>` symbol versions in its `.gnu.version_r` section, and
// the staging script — the one every packaging path goes through — refuses one whose highest is
// above the floor, before writing anything. The floor is a refusal and not a package fact, so a
// staged manifest says nothing about glibc.

/** An ELF with a real section header table whose `.gnu.version_r` names the given versions on
 * `libc.so.6`. Built from the linux fixture: after its one program header come `.dynstr`, the
 * Verneed record with one Verdaux per version, `.shstrtab`, and the section header table itself. */
function linuxWithGlibc(arch, versions) {
  const base = fixture("linux", arch, { fileType: 3 });
  const dynstr = ["libc.so.6", ...versions].map((name) => `${name}\0`).join("");
  // Verneed: vn_version, vn_cnt, vn_file -> "libc.so.6", vn_aux, vn_next; then one Verdaux each.
  const verneed = Buffer.alloc(16 + versions.length * 16);
  verneed.writeUInt16LE(1, 0);
  verneed.writeUInt16LE(versions.length, 2);
  verneed.writeUInt32LE(0, 4);
  verneed.writeUInt32LE(16, 8);
  verneed.writeUInt32LE(0, 12);
  let nameOffset = "libc.so.6\0".length;
  versions.forEach((version, i) => {
    const at = 16 + i * 16;
    verneed.writeUInt16LE(2 + i, at + 6); // vna_other
    verneed.writeUInt32LE(nameOffset, at + 8); // vna_name
    verneed.writeUInt32LE(i === versions.length - 1 ? 0 : 16, at + 12); // vna_next
    nameOffset += version.length + 1;
  });
  const names = "\0.dynstr\0.gnu.version_r\0.shstrtab\0";
  const at = (name) => names.indexOf(name);
  const offDynstr = base.length, offVerneed = offDynstr + dynstr.length, offNames = offVerneed + verneed.length;
  const sectionOffset = offNames + names.length;
  const count = 4;
  const bytes = Buffer.alloc(sectionOffset + count * 64);
  base.copy(bytes, 0);
  bytes.write(dynstr, offDynstr, "latin1");
  verneed.copy(bytes, offVerneed);
  bytes.write(names, offNames, "latin1");
  bytes.writeBigUInt64LE(BigInt(sectionOffset), 40); // e_shoff
  bytes.writeUInt16LE(64, 58); // e_shentsize: the fixture leaves it 0, which is "no section table"
  bytes.writeUInt16LE(count, 60); // e_shnum
  bytes.writeUInt16LE(3, 62); // e_shstrndx
  const section = (index, name, type, offset, size, link, info) => {
    const b = sectionOffset + index * 64;
    bytes.writeUInt32LE(name, b);
    bytes.writeUInt32LE(type, b + 4);
    bytes.writeBigUInt64LE(BigInt(offset), b + 24);
    bytes.writeBigUInt64LE(BigInt(size), b + 32);
    bytes.writeUInt32LE(link, b + 40);
    bytes.writeUInt32LE(info, b + 44);
  };
  section(1, at(".dynstr"), 3 /* SHT_STRTAB */, offDynstr, dynstr.length, 0, 0);
  section(2, at(".gnu.version_r"), 0x6ffffffe /* SHT_GNU_verneed */, offVerneed, verneed.length, 1, 1);
  section(3, at(".shstrtab"), 3 /* SHT_STRTAB */, offNames, names.length, 0, 0);
  return bytes;
}

test("the glibc floor: a Linux executable needing more than 2.28 is refused before anything is written, naming it and the version", (t) => {
  mockCargo(t);
  // 1. At or below the floor: staged, and the manifest records digests and nothing about glibc.
  const ok = paths(t);
  const engineOk = linuxWithGlibc("x64", ["GLIBC_2.2.5", "GLIBC_2.28"]);
  const deviceOk = linuxWithGlibc("x64", ["GLIBC_2.17"]);
  putArtifacts(ok, "linux", engineOk, deviceOk);
  stageNativeArtifacts(args(ok, "--target", "x86_64-unknown-linux-gnu"));
  const manifest = readFileSync(join(ok.stage, "manifest.json"), "utf8");
  const staged = JSON.parse(manifest);
  assert.match(staged.engine.sha256, /^[0-9a-f]{64}$/u);
  assert.equal(staged.engine.sha256, digest(engineOk));
  assert.doesNotMatch(manifest, /glibc|GLIBC/i);
  // 2. The device needs 2.34: nothing written, refusal names the device and the version.
  const high = paths(t);
  putArtifacts(high, "linux", engineOk, linuxWithGlibc("x64", ["GLIBC_2.2.5", "GLIBC_2.34"]));
  assert.throws(() => stageNativeArtifacts(args(high, "--target", "x86_64-unknown-linux-gnu")),
    /anywhere-device.*GLIBC_2\.34/);
  assert.deepEqual(readdirSync(high.stage), []);
  // 3. --engine-only, the engine needs 2.30.
  const engineOnly = paths(t);
  putEngine(engineOnly, "linux", "x64", linuxWithGlibc("x64", ["GLIBC_2.30"]));
  assert.throws(() => stageNativeArtifacts(["--engine-only", "--engine-dir", engineOnly.engine, "--staging-dir", engineOnly.stage,
    "--target", "x86_64-unknown-linux-gnu"]), /anywhere-engine.*GLIBC_2\.30/);
  assert.deepEqual(readdirSync(engineOnly.stage), []);
  // 4. --device-only, no GLIBC_ version at all: not a glibc consumer, staged.
  const bare = paths(t);
  putDevice(bare, "linux", "x64", fixture("linux", "x64", { fileType: 3 }));
  stageNativeArtifacts(["--device-only", "--device-dir", bare.device, "--staging-dir", bare.stage, "--target", "x86_64-unknown-linux-gnu"]);
  assert.deepEqual(readdirSync(bare.stage).sort(), ["bin", "manifest.json"]);
  // 5. A darwin pair with `GLIBC_2.34` bytes in it is staged: the floor is read only for Linux.
  const darwin = paths(t);
  const machO = fixture("darwin", "arm64");
  machO.write("GLIBC_2.34", 96);
  putArtifacts(darwin, "darwin", machO);
  stageNativeArtifacts(args(darwin));
  assert.equal(JSON.parse(readFileSync(join(darwin.stage, "manifest.json"), "utf8")).platform, "darwin");
});

test("the glibc floor: arm64 is held to the same 2.28, and a non-GLIBC versioned need does not count", (t) => {
  mockCargo(t);
  // arm64 needing 2.30: refused, same floor.
  const high = paths(t);
  putArtifacts(high, "linux", linuxWithGlibc("arm64", ["GLIBC_2.17"]), linuxWithGlibc("arm64", ["GLIBC_2.30"]));
  assert.throws(() => stageNativeArtifacts(args(high, "--target", "aarch64-unknown-linux-gnu")), /anywhere-device.*GLIBC_2\.30/);
  assert.deepEqual(readdirSync(high.stage), []);
  // A version name that is not GLIBC_ (e.g. GLIBCXX or GCC_) is not a glibc requirement, however high.
  const other = paths(t);
  const engine = linuxWithGlibc("x64", ["GCC_7.0.0", "GLIBC_2.2.5"]);
  putArtifacts(other, "linux", engine, linuxWithGlibc("x64", ["GLIBCXX_3.4.29", "GLIBC_2.28"]));
  stageNativeArtifacts(args(other, "--target", "x86_64-unknown-linux-gnu"));
  assert.deepEqual(readdirSync(other.stage).sort(), ["bin", "manifest.json"]);
});
